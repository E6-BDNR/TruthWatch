"""Job 2: curated -> tablas de hechos (curated) y métricas (Cassandra).

    spark-submit /jobs/transform.py

1. topic_windows    Eventos y autores por tema, fuente y ventana de 15 min. Un tema es un
                    hashtag (#tag) o una entidad del diccionario (Ukraine, NATO, ...).
2. metrics_by_topic z-score de cada ventana contra las 24 h anteriores del mismo tema (Cassandra).
3. article_hours    Ediciones, editores, anónimos, bots y reversiones por artículo y hora
                    (curated y Cassandra: edits_by_article).
4. clusters         Grupos de posts casi idénticos de cuentas distintas, publicados en la misma
                    hora (MinHash + LSH) (curated y Cassandra: clusters_by_day).

Trabaja por tiempo del evento (`ts`), no de llegada: si llegan eventos atrasados (por ejemplo,
al recuperar un apagado), recalcula las ventanas que les tocan. Toda escritura es por llave, así
que recalcular una ventana la reemplaza.
"""
import time
from datetime import timedelta

from pyspark.ml import Pipeline
from pyspark.ml.feature import HashingTF, MinHashLSH, NGram
from pyspark.sql import DataFrame, Window, functions as F, types as T

from common import UTC, default_start, fold, get_state, now, read_mongo, read_window, set_state, sfw, spark_session, static, write_cassandra, write_mongo

WINDOW = 15 * 60                       # segundos por ventana
BASELINE = 24 * 3600 // WINDOW         # 96 ventanas de 15 min = 24 h
MIN_EVENTS = 2                         # un tema con una sola mención en 15 min no se guarda
SIMILARITY = 0.7                       # Jaccard mínimo entre posts del mismo grupo
MIN_TEXT = 40                          # caracteres: "gm" o "buenos días" no son señal de nada
MAX_EXACT = 500                        # copias exactas por encima de esto se agrupan sin LSH
STEP = timedelta(hours=1)
LATE = timedelta(hours=48)             # un evento atrasado solo recalcula hasta 48 h antes de lo ya procesado

POSTS = T.StructType([T.StructField(n, t) for n, t in [
    ("_id", T.StringType()), ("source", T.StringType()), ("author", T.StringType()), ("ts", T.TimestampType()),
    ("text", T.StringType()), ("text_len", T.IntegerType()), ("deleted", T.BooleanType()), ("lang", T.StringType()),
    ("hashtags", T.ArrayType(T.StringType())), ("entities", T.ArrayType(T.StringType())), ("labels", T.ArrayType(T.StringType())),
]])
EDITS = T.StructType([T.StructField(n, t) for n, t in [
    ("_id", T.StringType()), ("wiki", T.StringType()), ("lang", T.StringType()), ("title", T.StringType()),
    ("namespace", T.IntegerType()), ("type", T.StringType()), ("ts", T.TimestampType()), ("editor", T.StringType()),
    ("anon", T.BooleanType()), ("bot", T.BooleanType()), ("delta", T.LongType()), ("is_revert", T.BooleanType()),
    ("entities", T.ArrayType(T.StringType())),
]])
NEWS = T.StructType([T.StructField(n, t) for n, t in [
    ("_id", T.StringType()), ("ts", T.TimestampType()), ("domain", T.StringType()), ("avg_tone", T.DoubleType()),
    ("entities", T.ArrayType(T.StringType())),
]])
TS_ONLY = T.StructType([T.StructField("ts", T.TimestampType())])
TOPIC_WINDOWS = T.StructType([T.StructField(n, t) for n, t in [
    ("_id", T.StringType()), ("topic", T.StringType()), ("source", T.StringType()), ("window_start", T.TimestampType()),
    ("events", T.LongType()), ("authors", T.LongType()), ("kind", T.StringType()), ("qid", T.StringType()),
]])


def window_start(ts):
    return F.timestamp_seconds(F.floor(F.unix_timestamp(ts) / WINDOW) * WINDOW)


# ------------------------------------------------------------------ 1. Temas por ventana

def topic_windows(posts: DataFrame, edits: DataFrame, news: DataFrame, labels: DataFrame) -> DataFrame:
    """(topic, source, window_start) -> events, authors."""
    entity = lambda df, who: df.select("source", "ts", F.col(who).alias("who"), F.explode("entities").alias("qid"))
    mentions = (
        entity(posts, "author")
        .unionByName(entity(edits.where("namespace = 0 AND NOT bot").withColumn("source", F.lit("wikimedia")), "editor"))
        .unionByName(entity(news.withColumn("source", F.lit("gdelt")), "domain"))
        .join(F.broadcast(labels), "qid")
        .select("source", "ts", "who", F.col("label").alias("topic"), F.lit("entity").alias("kind"), "qid")
    )
    tags = posts.select("source", "ts", F.col("author").alias("who"), F.explode("hashtags").alias("tag")).select(
        "source", "ts", "who", F.concat(F.lit("#"), "tag").alias("topic"),
        F.lit("hashtag").alias("kind"), F.lit(None).cast("string").alias("qid"),
    )
    return (
        mentions.unionByName(tags)
        .withColumn("window_start", window_start(F.col("ts")))
        .groupBy("topic", "source", "window_start")
        .agg(F.count("*").alias("events"), F.countDistinct("who").alias("authors"), F.first("kind").alias("kind"), F.first("qid").alias("qid"))
        .where(F.col("events") >= MIN_EVENTS)
        .withColumn("_id", F.concat_ws("|", "topic", "source", F.date_format("window_start", "yyyyMMddHHmm")))
    )


def zscores(windows_df: DataFrame) -> DataFrame:
    """z-score de cada ventana contra las 96 anteriores (24 h) del mismo tema y fuente.

    Las ventanas sin eventos no están guardadas pero cuentan como cero: por eso la media y la
    varianza se sacan de sumas divididas entre 96 y no con avg()."""
    t = F.unix_timestamp("window_start")
    prev = Window.partitionBy("topic", "source").orderBy(t).rangeBetween(-BASELINE * WINDOW, -1)
    with_sources = windows_df.unionByName(
        windows_df.groupBy("topic", "window_start").agg(
            F.sum("events").alias("events"), F.sum("authors").alias("authors"),
            F.first("kind").alias("kind"), F.first("qid").alias("qid"),
        ).withColumn("source", F.lit("all")).withColumn("_id", F.lit(None).cast("string"))
    )
    s = F.coalesce(F.sum("events").over(prev), F.lit(0))
    ss = F.coalesce(F.sum(F.col("events") * F.col("events")).over(prev), F.lit(0))
    out = with_sources.withColumn("baseline", s / BASELINE).withColumn("var", ss / BASELINE - F.col("baseline") ** 2)
    # Piso de la desviación: sqrt(media) como en un proceso de Poisson, y nunca menos de 1,
    # para que un tema nuevo con 3 menciones no dé un z-score infinito.
    std = F.greatest(F.sqrt(F.greatest("var", F.lit(0.0))), F.sqrt("baseline"), F.lit(1.0))
    return out.withColumn("zscore", (F.col("events") - F.col("baseline")) / std)


# ------------------------------------------------------------------ 3. Artículos por hora

def article_hours(edits: DataFrame) -> DataFrame:
    e = edits.where("namespace = 0 AND type IN ('edit', 'new')").withColumn("hour", F.date_trunc("hour", "ts"))
    human = ~F.col("bot")
    return (
        e.groupBy("wiki", "title", "hour")
        .agg(
            F.sum(human.cast("int")).alias("edits"),
            F.sum(F.col("bot").cast("int")).alias("bot_edits"),
            F.countDistinct(F.when(human, F.col("editor"))).alias("editors"),
            F.sum((human & F.col("anon")).cast("int")).alias("anon_edits"),
            F.sum((human & F.col("is_revert")).cast("int")).alias("reverts"),
            F.sum(F.abs("delta")).alias("bytes_changed"),
            F.first("lang", ignorenulls=True).alias("lang"),
            F.array_sort(F.array_distinct(F.flatten(F.collect_list("entities")))).alias("entities"),
        )
        .where("edits > 0")
        .withColumn("_id", F.concat_ws("|", "wiki", "title", F.date_format("hour", "yyyyMMddHH")))
    )


# ------------------------------------------------------------------ 4. Casi-duplicados

def normalize_text(text):
    """Sin URLs, menciones ni signos, en minúsculas y sin acentos."""
    t = F.regexp_replace(text, r"https?://\S+|@[\w.\-:]+", " ")
    return F.trim(F.regexp_replace(fold(t), r"[^\p{L}\p{N}#]+", " "))


def components(edges: DataFrame, max_iter=15) -> DataFrame:
    """Componentes conexas por propagación de la etiqueta mínima. (a, b) -> (node, label)."""
    both = edges.select("a", "b").unionByName(edges.select(F.col("b").alias("a"), F.col("a").alias("b"))).cache()
    labels = both.select(F.col("a").alias("node")).distinct().withColumn("label", F.col("node"))
    for _ in range(max_iter):
        new = (
            both.join(labels.withColumnRenamed("node", "b").withColumnRenamed("label", "lb"), "b")
            .groupBy(F.col("a").alias("node")).agg(F.min("lb").alias("lb"))
            .join(labels, "node")
            .select("node", F.least("label", "lb").alias("label"))
            .localCheckpoint()
        )
        changed = new.join(labels.withColumnRenamed("label", "old"), "node").where("label != old").limit(1).count()
        labels = new
        if not changed:
            break
    both.unpersist()
    return labels


def clusters(posts: DataFrame):
    """Grupos de posts casi idénticos (Jaccard >= 0.7 sobre trigramas de palabras) de 2 o más cuentas.

    Primero se agrupan las copias exactas (mismo texto normalizado) y LSH solo compara un
    representante por texto: así una cadena copiada 10,000 veces no genera 10^8 pares."""
    docs = (
        posts.where(f"NOT deleted AND text_len >= {MIN_TEXT}")
        .withColumn("norm", normalize_text(F.col("text")))
        .withColumn("h", F.sha2("norm", 256))
        .select("_id", "source", "author", "ts", "lang", "hashtags", "norm", "h")
        .cache()
    )
    reps = (
        docs.groupBy("h").agg(F.first("norm").alias("norm"), F.min("ts").alias("ts"), F.count("*").alias("copies"))
        .withColumn("words", F.split("norm", " "))
        .where(F.size("words") >= 5)
    )
    model = Pipeline(stages=[
        NGram(n=3, inputCol="words", outputCol="shingles"),
        HashingTF(inputCol="shingles", outputCol="features", numFeatures=1 << 18, binary=True),
        MinHashLSH(inputCol="features", outputCol="hashes", numHashTables=5, seed=42),
    ]).fit(reps)
    feat = model.transform(reps.where(F.col("copies") <= MAX_EXACT)).where(F.size("shingles") > 0).cache()
    lsh = model.stages[-1]
    pairs = (
        lsh.approxSimilarityJoin(feat, feat, 1 - SIMILARITY, distCol="dist")
        .where("datasetA.h < datasetB.h")
        .where(F.abs(F.unix_timestamp("datasetA.ts") - F.unix_timestamp("datasetB.ts")) <= 600)
        .select(F.col("datasetA.h").alias("a"), F.col("datasetB.h").alias("b"), (1 - F.col("dist")).alias("similarity"))
    )
    # Cada texto exacto repetido es su propio grupo aunque no tenga vecinos en LSH
    self_edges = docs.groupBy("h").count().where("count >= 2").select(F.col("h").alias("a"), F.col("h").alias("b"))
    comp = components(pairs.select("a", "b").unionByName(self_edges))

    members = docs.join(comp.withColumnRenamed("node", "h"), "h")
    by_cluster = Window.partitionBy("label")
    out = (
        members.withColumn("cluster_id", F.substring(F.sha2(F.min("_id").over(by_cluster), 256), 1, 16))
        .groupBy("cluster_id")
        .agg(
            F.count("*").alias("size"),
            F.countDistinct("author").alias("authors"),
            F.countDistinct("h").alias("variants"),
            F.min("ts").alias("first_seen"),
            F.max("ts").alias("last_seen"),
            F.array_sort(F.collect_set("source")).alias("sources"),
            F.array_sort(F.collect_set("lang")).alias("langs"),
            F.slice(F.array_sort(F.array_distinct(F.flatten(F.collect_list("hashtags")))), 1, 20).alias("hashtags"),
            F.slice(F.array_sort(F.collect_set("author")), 1, 200).alias("members"),
            F.slice(F.array_sort(F.collect_list("_id")), 1, 200).alias("posts"),
            F.min("_id").alias("example_post"),
        )
        .where("authors >= 2 AND size >= 3")
        .withColumn("span_s", F.unix_timestamp("last_seen") - F.unix_timestamp("first_seen"))
        .withColumn("_id", F.col("cluster_id"))
    )
    return out, pairs


# ------------------------------------------------------------------ Corrida

def affected_hours(spark, start, end):
    """Horas (por fecha del evento) de lo que llegó en [start, end): solo esas se recalculan.
    Un evento con fecha de más de LATE antes de lo ya procesado se guarda, pero no recalcula nada."""
    floor = max(start - LATE, default_start())
    hours = set()
    for coll in ("posts", "edits", "news"):
        df = read_window(spark, "curated", coll, "received_at", start, end, TS_ONLY)
        df = df.where((F.col("ts") >= F.lit(floor)) & (F.col("ts") < F.lit(end)))
        hours |= {r[0].astimezone(UTC) for r in df.select(F.date_trunc("hour", "ts")).distinct().collect()}
    return sorted(hours)


def run(spark):
    start = get_state(spark, "transform", default_start())
    end = min(get_state(spark, f"curate.{s}", start) for s in ("bluesky", "wikimedia", "mastodon", "gdelt"))
    if end <= start:
        print("[transform] nada nuevo")
        return
    hours = affected_hours(spark, start, end)
    if not hours:
        set_state(spark, "transform", end)
        return
    first = hours[0]
    labels = static(spark, "entities.csv").groupBy("qid").agg(F.first("label").alias("label")).cache()

    for a in hours:
        b = min(a + STEP, end)
        t = time.time()
        posts = sfw(spark, read_window(spark, "curated", "posts", "ts", a, b, POSTS)).cache()
        edits = read_window(spark, "curated", "edits", "ts", a, b, EDITS).cache()
        news = read_window(spark, "curated", "news", "ts", a, b, NEWS)

        tw = topic_windows(posts, edits, news, labels).cache()
        write_mongo(tw, "topic_windows")
        ah = article_hours(edits).cache()
        write_mongo(ah, "article_hours")
        write_cassandra(ah.select("wiki", "title", "hour", *[F.col(c).cast("int") for c in ("edits", "bot_edits", "editors", "anon_edits", "reverts")],
                                  "bytes_changed"), "edits_by_article")
        cl, _ = clusters(posts)
        cl = cl.cache()
        write_mongo(cl, "clusters")
        write_cassandra(
            cl.select(F.to_date("first_seen").alias("day"), "first_seen", "cluster_id",
                      *[F.col(c).cast("int") for c in ("size", "authors", "variants")],
                      "span_s", "sources", "hashtags", "example_post"),
            "clusters_by_day",
        )
        print(f"[transform] {a:%m-%d %H:%M}: {tw.count()} temas-ventana, {ah.count()} artículos-hora, "
              f"{cl.count()} grupos ({time.time() - t:.0f} s)", flush=True)
        for df in (posts, edits, tw, ah, cl):
            df.unpersist()

    # z-score de las ventanas recalculadas, con 24 h de historia antes
    hist = read_window(spark, "curated", "topic_windows", "window_start", first - timedelta(days=1), end, TOPIC_WINDOWS)
    z = zscores(hist).where(F.col("window_start") >= F.lit(first))
    write_cassandra(
        z.select("topic", F.to_date("window_start").alias("day"), "window_start", "source", F.col("events").cast("int"),
                 F.col("authors").cast("int"), "baseline", "zscore", "kind"),
        "metrics_by_topic",
    )
    set_state(spark, "transform", end)
    print(f"[transform] {len(hours)} horas recalculadas; z-scores desde {first:%m-%d %H:%M} hasta {end:%m-%d %H:%M}", flush=True)


if __name__ == "__main__":
    run(spark_session("transform"))
