"""Job 4: consultas analíticas sobre curated -> insights (MongoDB) y alertas (Cassandra).

    spark-submit /jobs/analysis.py

Cada consulta responde una de las preguntas de análisis del proyecto y deja su resultado en
curated.insight_<nombre>, que leen el dashboard y el reporte con el usuario de solo lectura.

| # | Consulta              | Pregunta                                                         |
| 1 | insight_spikes        | ¿Qué narrativas registran aumentos extraordinarios?              |
| 2 | insight_clusters      | ¿Hay grupos de publicaciones casi idénticas en poco tiempo?       |
|   | insight_accounts      | ¿Qué cuentas (seudónimos) aparecen en varios de esos grupos?     |
| 3 | insight_edit_wars     | ¿Qué artículos tienen picos de ediciones y reversiones?          |
| 4 | insight_cross         | ¿Coinciden en el tiempo redes sociales, Wikipedia y noticias?     |
| 5 | insight_news_tone     | ¿Cómo evoluciona el tono de la cobertura por país?               |
| 6 | alerts                | ¿Qué temas merecen revisión humana y con qué evidencia?          |

Además arma las cadenas de trazabilidad (curated.lineage): un evento real seguido desde raw
hasta la alerta en la que terminó.
"""
import json
from datetime import datetime, time, timedelta

from pyspark.sql import DataFrame, Window, functions as F, types as T

from common import UTC, key, mongo_uri, now, pseudonym, read_mongo, read_window, sfw, spark_session, static, write_cassandra
from transform import TOPIC_WINDOWS, zscores

HORIZON = timedelta(days=7)

# Umbrales de las consultas, en un solo lugar para documentarlos y ajustarlos
SPIKE_Z = 4.0           # una ventana es pico si su z-score supera esto...
SPIKE_MIN_EVENTS = 20   # ...y tiene al menos estos eventos
WAR_MIN_EDITS = 10      # artículos con menos ediciones humanas en 7 días no se evalúan
WAR_MIN_REVERTS = 2
LAGS = range(-6, 7)     # desfases en horas para la correlación cruzada
CROSS_MIN_HOURS = 12    # horas con actividad social necesarias para correlacionar
ALERT_MIN_SCORE = 0.35

ARTICLE_HOURS = T.StructType([T.StructField(n, t) for n, t in [
    ("wiki", T.StringType()), ("title", T.StringType()), ("hour", T.TimestampType()), ("lang", T.StringType()),
    ("edits", T.LongType()), ("bot_edits", T.LongType()), ("editors", T.LongType()), ("anon_edits", T.LongType()),
    ("reverts", T.LongType()), ("bytes_changed", T.LongType()), ("entities", T.ArrayType(T.StringType())),
]])
CLUSTERS = T.StructType([T.StructField(n, t) for n, t in [
    ("_id", T.StringType()), ("size", T.LongType()), ("authors", T.LongType()), ("variants", T.LongType()),
    ("first_seen", T.TimestampType()), ("last_seen", T.TimestampType()), ("span_s", T.LongType()),
    ("sources", T.ArrayType(T.StringType())), ("langs", T.ArrayType(T.StringType())),
    ("hashtags", T.ArrayType(T.StringType())), ("members", T.ArrayType(T.StringType())),
    ("posts", T.ArrayType(T.StringType())), ("example_post", T.StringType()),
]])
NEWS = T.StructType([T.StructField(n, t) for n, t in [
    ("_id", T.StringType()), ("ts", T.TimestampType()), ("event_date", T.DateType()), ("root_code", T.StringType()),
    ("root_desc", T.StringType()), ("quad_class", T.IntegerType()), ("goldstein", T.DoubleType()), ("avg_tone", T.DoubleType()),
    ("mentions", T.IntegerType()), ("place_country", T.StringType()), ("place_iso2", T.StringType()),
    ("continent", T.StringType()), ("domain", T.StringType()), ("entities", T.ArrayType(T.StringType())),
]])


# ------------------------------------------------------------------ 1. Picos

def spikes(z: DataFrame) -> DataFrame:
    """Episodios de pico: ventanas consecutivas de un tema con z-score alto.

    Agrupa con la técnica de "islas": dentro de un tema, las ventanas pico consecutivas tienen la
    misma diferencia entre su número de ventana y su posición en la lista."""
    n = (F.unix_timestamp("window_start") / 900).cast("long")
    hot = z.where((F.col("zscore") >= SPIKE_Z) & (F.col("events") >= SPIKE_MIN_EVENTS)).withColumn("n", n)
    order = Window.partitionBy("topic", "source").orderBy("n")
    episodes = (
        hot.withColumn("island", F.col("n") - F.row_number().over(order))
        .groupBy("topic", "source", "island")
        .agg(
            F.first("kind").alias("kind"), F.first("qid").alias("qid"),
            F.min("window_start").alias("start"),
            (F.max("window_start") + F.expr("INTERVAL 15 MINUTES")).alias("end"),
            F.count("*").alias("windows"),
            F.max("zscore").alias("peak_z"),
            F.max_by("window_start", "zscore").alias("peak_at"),
            F.max("events").alias("peak_events"),
            F.max_by("baseline", "zscore").alias("baseline_at_peak"),
            F.sum("events").alias("events"),
            F.max("authors").alias("peak_authors"),
        )
        .drop("island")
    )
    # Fuentes que también subieron (z >= 3) mientras duró el episodio
    per_source = z.where("source != 'all' AND zscore >= 3").select("topic", F.col("source").alias("s"), F.col("window_start").alias("w"))
    sources = (
        episodes.where("source = 'all'").alias("e")
        .join(per_source.alias("p"), (F.col("e.topic") == F.col("p.topic")) & F.col("p.w").between(F.col("e.start"), F.col("e.end")))
        .groupBy("e.topic", "e.start").agg(F.array_sort(F.collect_set("p.s")).alias("sources_up"))
    )
    return (
        episodes.join(sources, ["topic", "start"], "left")
        .withColumn("sources_up", F.coalesce("sources_up", F.array("source")))
        .withColumn("_id", F.concat_ws("|", "topic", "source", F.date_format("start", "yyyyMMddHHmm")))
    )


# ------------------------------------------------------------------ 2. Coordinación

def cluster_ranking(clusters: DataFrame) -> DataFrame:
    """Ordena los grupos por una puntuación de coordinación: más cuentas, más posts y menos tiempo.

    score = log2(1 + cuentas) · log2(1 + posts) / log2(2 + minutos que duró)"""
    minutes = F.col("span_s") / 60
    return clusters.withColumn(
        "score", F.log2(1 + F.col("authors")) * F.log2(1 + F.col("size")) / F.log2(2 + minutes)
    ).withColumn("exact_copy", F.col("variants") == 1).withColumn("day", F.to_date("first_seen"))


def recurrent_accounts(clusters: DataFrame) -> DataFrame:
    """Cuentas (seudónimos) que participan en varios grupos de casi-duplicados."""
    return (
        clusters.select("_id", "first_seen", "hashtags", F.explode("members").alias("account"))
        .groupBy("account")
        .agg(
            F.countDistinct("_id").alias("clusters"),
            F.countDistinct(F.to_date("first_seen")).alias("days"),
            F.min("first_seen").alias("first_seen"),
            F.max("first_seen").alias("last_seen"),
            F.slice(F.array_sort(F.array_distinct(F.flatten(F.collect_list("hashtags")))), 1, 15).alias("hashtags"),
        )
        .where("clusters >= 2")
        .withColumn("_id", F.col("account"))
    )


# ------------------------------------------------------------------ 3. Guerras de edición

def edit_wars(hours: DataFrame) -> DataFrame:
    """Artículos con muchas reversiones respecto a sus ediciones, sostenidas por varios editores.

    score = reversiones · tasa de reversión · log2(1 + editores-hora)
    Los editores se cuentan por hora (el mismo editor en dos horas cuenta dos veces)."""
    per_hour = Window.partitionBy("wiki", "title")
    return (
        hours.withColumn("peak", F.max("edits").over(per_hour))
        .groupBy("wiki", "title")
        .agg(
            F.first("lang", ignorenulls=True).alias("lang"),
            F.sum("edits").alias("edits"), F.sum("bot_edits").alias("bot_edits"),
            F.sum("reverts").alias("reverts"), F.sum("anon_edits").alias("anon_edits"),
            F.sum("editors").alias("editor_hours"), F.count("*").alias("hours_active"),
            F.max("edits").alias("peak_edits"), F.max_by("hour", "edits").alias("peak_hour"),
            F.sum("bytes_changed").alias("bytes_changed"),
            F.array_sort(F.array_distinct(F.flatten(F.collect_list("entities")))).alias("entities"),
            F.min("hour").alias("first_hour"), F.max("hour").alias("last_hour"),
        )
        .where((F.col("edits") >= WAR_MIN_EDITS) & (F.col("reverts") >= WAR_MIN_REVERTS))
        .withColumn("revert_rate", F.col("reverts") / F.col("edits"))
        .withColumn("anon_rate", F.col("anon_edits") / F.col("edits"))
        # Pico contra el promedio de 168 horas: cuánto se concentró la actividad
        .withColumn("concentration", F.col("peak_edits") / (F.col("edits") / 168))
        .withColumn("score", F.col("reverts") * F.col("revert_rate") * F.log2(1 + F.col("editor_hours")))
        .withColumn("_id", F.concat_ws("|", "wiki", "title"))
    )


# ------------------------------------------------------------------ 4. Coincidencia entre plataformas

def hourly_by_group(tw: DataFrame) -> DataFrame:
    """Serie horaria por entidad y grupo de fuentes (social, wiki, news), con ceros donde no hubo nada."""
    group = F.when(F.col("source").isin("bluesky", "mastodon"), "social").when(F.col("source") == "wikimedia", "wiki").otherwise("news")
    counts = (
        tw.where("kind = 'entity' AND source != 'all'")
        .withColumn("g", group).withColumn("hour", F.date_trunc("hour", "window_start"))
        .groupBy("qid", "topic", "g", "hour").agg(F.sum("events").alias("events"))
    )
    hours = counts.agg(F.min("hour").alias("a"), F.max("hour").alias("b")).select(
        F.explode(F.sequence("a", "b", F.expr("INTERVAL 1 HOUR"))).alias("hour")
    )
    keys = counts.select("qid", "topic", "g").distinct()
    return keys.crossJoin(hours).join(counts, ["qid", "topic", "g", "hour"], "left").fillna(0, ["events"])


def cross_platform(tw: DataFrame) -> DataFrame:
    """Para cada entidad, la correlación entre la serie social y la de Wikipedia, y entre las
    noticias y la serie social, con desfases de -6 a +6 horas.

    Un desfase positivo en social→wiki quiere decir que Wikipedia reacciona después de las redes;
    en news→social, que las redes reaccionan después de las noticias."""
    h = hourly_by_group(tw)
    series = h.groupBy("qid", "topic", "hour").pivot("g", ["social", "wiki", "news"]).agg(F.first("events")).fillna(0)
    lags = series.sparkSession.createDataFrame([(l,) for l in LAGS], "lag int")

    def best(x, y, name):
        a = series.select("qid", F.unix_timestamp("hour").alias("t"), F.col(x).alias("x")).crossJoin(lags)
        b = series.select(F.col("qid").alias("qb"), F.unix_timestamp("hour").alias("tb"), F.col(y).alias("y"))
        pairs = a.join(b, (F.col("qid") == F.col("qb")) & (F.col("tb") == F.col("t") + F.col("lag") * 3600))
        c = pairs.groupBy("qid", "lag").agg(F.corr("x", "y").alias("r")).where("r IS NOT NULL")
        top = Window.partitionBy("qid").orderBy(F.desc("r"), F.abs("lag"))
        return c.withColumn("_n", F.row_number().over(top)).where("_n = 1").select(
            "qid", F.col("r").alias(f"r_{name}"), F.col("lag").alias(f"lag_{name}")
        )

    totals = series.groupBy("qid", "topic").agg(
        F.sum("social").alias("social_events"), F.sum("wiki").alias("wiki_events"), F.sum("news").alias("news_events"),
        F.sum((F.col("social") > 0).cast("int")).alias("social_hours"),
    )
    r0 = series.groupBy("qid").agg(F.corr("social", "wiki").alias("r_social_wiki_0"))
    out = (
        totals.where(F.col("social_hours") >= CROSS_MIN_HOURS)
        .join(best("social", "wiki", "social_wiki"), "qid", "left")
        .join(best("news", "social", "news_social"), "qid", "left")
        .join(r0, "qid", "left")
    )
    # Lectura de cada entidad para el dashboard
    pattern = (
        F.when((F.col("r_news_social") >= 0.5) & (F.col("lag_news_social") >= 0), "Noticia → redes")
        .when((F.col("r_social_wiki") >= 0.5) & (F.col("lag_social_wiki") > 0), "Redes → Wikipedia")
        .when((F.col("r_social_wiki") >= 0.5) & (F.col("lag_social_wiki") < 0), "Wikipedia → redes")
        .when(F.col("r_social_wiki") >= 0.5, "Simultáneo")
        .otherwise("Sin relación clara")
    )
    return out.withColumn("pattern", pattern).withColumn("_id", F.col("qid"))


# ------------------------------------------------------------------ 5. Tono de las noticias

def news_tone(news: DataFrame) -> (DataFrame, DataFrame):
    """Por país y día: eventos, tono promedio ponderado por menciones, % de conflicto material y
    escala de Goldstein; y la tendencia del tono en la semana (pendiente de una regresión lineal)."""
    w = F.coalesce("mentions", F.lit(1))
    daily = (
        news.where("place_country IS NOT NULL")
        .withColumn("day", F.to_date("ts"))
        .groupBy("place_country", "place_iso2", "continent", "day")
        .agg(
            F.count("*").alias("events"),
            (F.sum(F.col("avg_tone") * w) / F.sum(w)).alias("tone"),
            F.avg((F.col("quad_class") == 4).cast("double")).alias("material_conflict"),
            F.avg("goldstein").alias("goldstein"),
            F.max_by("root_desc", "mentions").alias("top_event"),
        )
        .withColumn("_id", F.concat_ws("|", "place_country", F.col("day").cast("string")))
    )
    first = daily.agg(F.min("day")).first()[0]
    if first is None:
        return daily, daily.limit(0)
    trend = (
        daily.withColumn("d", F.datediff("day", F.lit(first)))
        .groupBy("place_country", "place_iso2", "continent")
        .agg(
            F.sum("events").alias("events"),
            F.count("*").alias("days"),
            F.expr("regr_slope(tone, d)").alias("tone_slope"),
            F.avg("tone").alias("tone"),
            F.avg("material_conflict").alias("material_conflict"),
        )
        .where("days >= 3 AND events >= 200")
        .withColumn("_id", F.col("place_country"))
    )
    return daily, trend


# ------------------------------------------------------------------ 6. Alertas

def alerts(spk: DataFrame, cl: DataFrame, wars: DataFrame, cross: DataFrame, aliases: DataFrame) -> DataFrame:
    """Combina las señales por tema y día en una puntuación de 0 a 1 para revisión humana.

    | Señal         | Peso | Valor                                                              |
    | pico          | 0.40 | z-score máximo del día, saturado en 20                             |
    | coordinación  | 0.30 | mejor grupo de casi-duplicados con el hashtag del tema, saturado   |
    | wikipedia     | 0.20 | hay una guerra de ediciones en un artículo sobre la entidad        |
    | sin noticias  | 0.10 | el tema sube en redes sin que las noticias lo expliquen            |

    Nunca señala personas: el sujeto de una alerta es un tema, y la evidencia se guarda con ella."""
    peak = (
        spk.where("source = 'all'").withColumn("day", F.to_date("peak_at"))
        .groupBy("topic", "day").agg(
            F.max("peak_z").alias("peak_z"), F.max_by("peak_at", "peak_z").alias("peak_at"),
            F.first("qid", ignorenulls=True).alias("qid"), F.first("kind").alias("kind_topic"),
            F.max_by("sources_up", "peak_z").alias("sources_up"), F.sum("events").alias("spike_events"),
        )
    )
    # Un grupo cuenta para un tema si usa su hashtag o un hashtag que nombra a su entidad
    tags = cl.select("_id", "score", "authors", "size", "first_seen", F.explode("hashtags").alias("tag"))
    by_tag = tags.select("_id", "score", "authors", "size", "first_seen", F.concat(F.lit("#"), "tag").alias("topic"), F.lit(None).cast("string").alias("qid"))
    by_qid = tags.join(F.broadcast(aliases), F.col("tag") == F.col("key")).select("_id", "score", "authors", "size", "first_seen", F.lit(None).cast("string").alias("topic"), "qid")
    coord = by_tag.unionByName(by_qid).withColumn("day", F.to_date("first_seen"))
    coord_topic = coord.where("topic IS NOT NULL").groupBy("topic", "day").agg(
        F.max("score").alias("cl_score"), F.max_by("_id", "score").alias("cl_id"), F.max("authors").alias("cl_authors"))
    coord_qid = coord.where("qid IS NOT NULL").groupBy("qid", "day").agg(
        F.max("score").alias("clq_score"), F.max_by("_id", "score").alias("clq_id"), F.max("authors").alias("clq_authors"))

    war = wars.select(F.explode("entities").alias("qid"), "title", "wiki", "score").groupBy("qid").agg(
        F.max("score").alias("war_score"), F.max_by(F.concat_ws(":", "wiki", "title"), "score").alias("war_article"))
    organic = cross.select("qid", "r_news_social", "news_events")

    a = (
        peak.join(coord_topic, ["topic", "day"], "left")
        .join(coord_qid, ["qid", "day"], "left")
        .join(war, "qid", "left")
        .join(organic, "qid", "left")
        .withColumn("cl_score", F.greatest(F.coalesce("cl_score", F.lit(0.0)), F.coalesce("clq_score", F.lit(0.0))))
        .withColumn("cl_id", F.coalesce("cl_id", "clq_id"))
        .withColumn("cl_authors", F.greatest(F.coalesce("cl_authors", F.lit(0)), F.coalesce("clq_authors", F.lit(0))))
    )
    s_peak = F.least(F.col("peak_z") / 20, F.lit(1.0))
    s_coord = F.least(F.col("cl_score") / 8, F.lit(1.0))
    s_wiki = F.when(F.col("war_score").isNotNull(), F.least(F.col("war_score") / 10, F.lit(1.0))).otherwise(0.0)
    s_organic = F.when(F.col("qid").isNotNull() & (F.coalesce("r_news_social", F.lit(0.0)) < 0.3), 1.0).otherwise(0.0)
    a = (
        a.withColumn("s_peak", s_peak).withColumn("s_coord", s_coord).withColumn("s_wiki", s_wiki).withColumn("s_organic", s_organic)
        .withColumn("score", 0.4 * F.col("s_peak") + 0.3 * F.col("s_coord") + 0.2 * F.col("s_wiki") + 0.1 * F.col("s_organic"))
        .withColumn("signals", (F.col("s_peak") > 0).cast("int") + (F.col("s_coord") > 0).cast("int")
                    + (F.col("s_wiki") > 0).cast("int") + (F.col("s_organic") > 0).cast("int"))
    )
    kind = (
        F.when(F.col("s_coord") >= 0.5, "coordinacion")
        .when(F.col("s_wiki") >= 0.5, "wikipedia")
        .when(F.col("s_organic") > 0, "pico_sin_noticias")
        .otherwise("pico")
    )
    evidence = F.to_json(F.struct(
        F.round("peak_z", 1).alias("peak_z"), F.date_format("peak_at", "yyyy-MM-dd HH:mm").alias("peak_at"),
        "spike_events", "sources_up", "cl_id", "cl_authors", F.round("cl_score", 2).alias("cl_score"),
        "war_article", F.round("war_score", 2).alias("war_score"), F.round("r_news_social", 2).alias("r_news_social"),
        F.round("s_peak", 2).alias("s_peak"), F.round("s_coord", 2).alias("s_coord"),
        F.round("s_wiki", 2).alias("s_wiki"), F.round("s_organic", 2).alias("s_organic"),
    ))
    md5 = F.md5(F.concat_ws("|", "topic", F.col("day").cast("string")))
    uuid = F.concat_ws("-", F.substring(md5, 1, 8), F.substring(md5, 9, 4), F.substring(md5, 13, 4), F.substring(md5, 17, 4), F.substring(md5, 21, 12))
    return (
        a.where((F.col("score") >= ALERT_MIN_SCORE) & ((F.col("signals") >= 2) | (F.col("peak_z") >= 8)))
        .select(
            uuid.alias("_id"), "day", F.col("peak_at").alias("created_at"), "topic", "qid", kind.alias("kind"),
            F.round("score", 3).alias("score"), "signals", evidence.alias("evidence"),
            "s_peak", "s_coord", "s_wiki", "s_organic", "cl_id", "war_article",
        )
    )


# ------------------------------------------------------------------ Trazabilidad

def by_id(spark, db, coll, _id):
    return read_mongo(spark, db, coll, match=json.dumps({"_id": _id}))


def as_doc(df, chain, stage, location):
    """Una etapa de la cadena como JSON. Los DID se reemplazan por su seudónimo en todas las etapas, y en
    las crudas también el usuario o IP de Wikipedia y los comentarios: el analista nunca ve un
    identificador real, ni siquiera en la trazabilidad."""
    df = df.select(F.to_json(F.struct(*df.columns)).alias("_doc"))
    # En todas las etapas: el autor (primer DID del documento) pasa a su seudónimo, igual que en curated,
    # para poder reconocerlo entre etapas, y cualquier otra cuenta se omite. En curated el DID sigue
    # en raw_id, que guarda el _id crudo del post.
    df = df.withColumn("_did", F.regexp_extract("_doc", r"(did:(plc|web):[A-Za-z0-9._:%-]+)", 1))
    df = df.withColumn("_p", pseudonym(F.col("_did")))
    df = df.withColumn("_doc", F.when(F.col("_did") != "", F.expr("replace(_doc, _did, 'seudonimo:' || _p)")).otherwise(F.col("_doc")))
    df = df.withColumn("_doc", F.regexp_replace("_doc", r"did:(plc|web):[A-Za-z0-9._:%-]+", "[otra cuenta]"))
    if stage.startswith("1-raw"):
        df = df.withColumn("_user", F.regexp_extract("_doc", r'"user":"([^"]*)"', 1)).withColumn("_u", pseudonym(F.col("_user")))
        df = df.withColumn("_doc", F.when(F.col("_user") != "", F.expr("""replace(_doc, '"user":"' || _user || '"', '"user":"seudonimo:' || _u || '"')""")).otherwise(F.col("_doc")))
        df = df.withColumn("_doc", F.regexp_replace("_doc", r'https?://[^/"]+/(@|users/)[^"]*', "[cuenta omitida]"))
        for k in ("comment", "parsedcomment", "acct", "username", "display_name", "note", "avatar", "avatar_static", "header", "header_static"):
            df = df.withColumn("_doc", F.regexp_replace("_doc", rf'"{k}":"(\\.|[^"\\])*"', f'"{k}":"[omitido]"'))
    return df.limit(1).select(
        F.lit(f"{chain}|{stage}").alias("_id"), F.lit(chain).alias("chain"), F.lit(stage).alias("stage"),
        F.lit(location).alias("location"), F.col("_doc").alias("doc"),
    )


def lineage(spark, alerts_df, tw, z):
    """Sigue un evento real desde raw hasta la alerta en la que terminó.

    Elige la alerta más alta con tema de hashtag o entidad, un post que aportó a su pico y
    guarda cada etapa como JSON: raw -> curated.posts -> topic_windows -> z-score -> alerta."""
    top = alerts_df.orderBy(F.desc("score")).limit(1).collect()
    if not top:
        return None
    alert = top[0]
    peak = read_window(spark, "curated", "topic_windows", "window_start", alert["created_at"], alert["created_at"] + timedelta(minutes=15), TOPIC_WINDOWS)
    peak = peak.where(F.col("topic") == alert["topic"]).orderBy(F.desc("events")).limit(1).collect()
    if not peak:
        return None
    window = peak[0]
    cond = (
        F.array_contains("hashtags", alert["topic"][1:]) if alert["topic"].startswith("#") else F.array_contains("entities", alert["qid"] or "")
    )
    posts = sfw(spark, read_window(spark, "curated", "posts", "ts", window["window_start"], window["window_start"] + timedelta(minutes=15)))
    post = posts.where(cond & (F.col("source") == window["source"]) & ~F.col("deleted")).orderBy("ts").limit(1)
    rows = post.collect()
    if not rows:
        return None
    p = rows[0]
    raw = by_id(spark, "raw", p["source"], p["raw_id"])
    z_row = z.where((F.col("topic") == alert["topic"]) & (F.col("window_start") == F.lit(window["window_start"])) & (F.col("source") == window["source"]))
    stages = [
        ("1-raw", f"raw.{p['source']}", raw),
        ("2-curated", "curated.posts", post),
        ("3-topic_window", "curated.topic_windows", tw.where((F.col("topic") == alert["topic"]) & (F.col("window_start") == F.lit(window["window_start"])) & (F.col("source") == window["source"]))),
        ("4-metric", "cassandra.metrics_by_topic", z_row.select("topic", "source", "window_start", "events", "authors", "baseline", "zscore")),
        ("5-alert", "cassandra.alerts_by_day", alerts_df.where(F.col("_id") == alert["_id"])),
    ]
    out = None
    for stage, where, df in stages:
        doc = as_doc(df, "post", stage, where)
        out = doc if out is None else out.unionByName(doc)
    return out


def lineage_other(spark, wars, news_tone_daily):
    """Cadenas cortas para Wikipedia (edición -> artículo-hora -> guerra de ediciones) y GDELT
    (fila del CSV -> evento enriquecido -> tono del país)."""
    stages = []
    w = wars.orderBy(F.desc("score")).limit(1).collect()
    if w:
        w = w[0]
        e = read_window(spark, "curated", "edits", "ts", w["peak_hour"], w["peak_hour"] + timedelta(hours=1))
        e = e.where((F.col("wiki") == w["wiki"]) & (F.col("title") == w["title"])).orderBy(F.desc("is_revert")).limit(1).cache()
        if e.count():
            hours = read_mongo(spark, "curated", "article_hours", match=json.dumps({"wiki": w["wiki"], "title": w["title"]}))
            stages += [
                ("wiki", "1-raw", "raw.wikimedia", by_id(spark, "raw", "wikimedia", e.first()["raw_id"])),
                ("wiki", "2-curated", "curated.edits", e),
                ("wiki", "3-article_hours", "curated.article_hours", hours.orderBy(F.desc("edits")).limit(1)),
                ("wiki", "4-insight", "curated.insight_edit_wars", wars.where(F.col("_id") == w["_id"])),
            ]
    t = news_tone_daily.orderBy(F.desc("events")).limit(1).collect()
    if t:
        t = t[0]
        day = datetime.combine(t["day"], time(0), UTC)
        n = read_window(spark, "curated", "news", "ts", day, day + timedelta(days=1))
        n = n.where(F.col("place_country") == t["place_country"]).orderBy(F.desc("mentions")).limit(1).cache()
        if n.count():
            stages += [
                ("news", "1-raw", "raw.gdelt", by_id(spark, "raw", "gdelt", n.first()["raw_id"])),
                ("news", "2-curated", "curated.news", n),
                ("news", "3-insight", "curated.insight_news_tone", news_tone_daily.where(F.col("_id") == t["_id"])),
            ]
    docs = None
    for chain, stage, where, df in stages:
        d = as_doc(df, chain, stage, where)
        docs = d if docs is None else docs.unionByName(d)
    return docs


# ------------------------------------------------------------------ Corrida

def write_insight(df, name):
    """Reemplaza la colección completa: cada corrida refleja los últimos 7 días."""
    df = df.withColumn("generated_at", F.current_timestamp())
    (
        df.write.format("mongodb")
        .option("connection.uri", mongo_uri())
        .option("database", "curated").option("collection", name)
        .mode("overwrite").save()
    )


def run(spark):
    end = now()
    start = end - HORIZON
    tw = read_window(spark, "curated", "topic_windows", "window_start", start - timedelta(days=1), end, TOPIC_WINDOWS).cache()
    z = zscores(tw).where(F.col("window_start") >= F.lit(start)).cache()

    spk = spikes(z).cache()
    write_insight(spk, "insight_spikes")

    cl = cluster_ranking(read_window(spark, "curated", "clusters", "first_seen", start, end, CLUSTERS)).cache()
    write_insight(cl.orderBy(F.desc("score")).limit(500), "insight_clusters")
    write_insight(recurrent_accounts(cl).orderBy(F.desc("clusters")).limit(500), "insight_accounts")

    wars = edit_wars(read_window(spark, "curated", "article_hours", "hour", start, end, ARTICLE_HOURS)).cache()
    write_insight(wars.orderBy(F.desc("score")).limit(500), "insight_edit_wars")

    cross = cross_platform(tw.where(F.col("window_start") >= F.lit(start))).cache()
    write_insight(cross, "insight_cross")

    daily, trend = news_tone(read_window(spark, "curated", "news", "ts", start, end, NEWS))
    daily = daily.cache()
    write_insight(daily, "insight_news_tone")
    write_insight(trend, "insight_news_trend")

    aliases = static(spark, "entities.csv").select(key(F.col("alias")).alias("key"), "qid").where(F.length("key") >= 4).dropDuplicates(["key"])
    al = alerts(spk, cl, wars, cross, aliases).cache()
    write_insight(al, "alerts")
    write_cassandra(al.select("day", "created_at", F.col("_id").alias("alert_id"), "topic", "kind", "score", "evidence"), "alerts_by_day")

    chains = [c for c in (lineage(spark, al, tw, z), lineage_other(spark, wars, daily)) if c is not None]
    if chains:
        docs = chains[0] if len(chains) == 1 else chains[0].unionByName(chains[1])
        write_insight(docs, "lineage")

    print(
        f"[analysis] {spk.count()} picos, {cl.count()} grupos, {wars.count()} artículos en disputa, "
        f"{cross.count()} entidades correlacionadas, {al.count()} alertas",
        flush=True,
    )


if __name__ == "__main__":
    run(spark_session("analysis"))
