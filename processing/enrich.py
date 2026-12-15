"""Enriquecimiento: cruce de los datos limpios con los datasets estáticos de data/static/.

- entities.csv   Wikidata: países, capitales, jefes de Estado y de gobierno, organismos y empresas,
                 con sus nombres en 7 idiomas. Es la llave común entre las cuatro fuentes.
- wikis.csv      Sitematrix de Wikimedia: idioma y proyecto de cada wiki.
- countries.csv  Wikidata: códigos FIPS, ISO y continente de cada país.
- cameo_*.csv    Codebook de GDELT: descripción de eventos, países y tipos de actor.
- fips_countries.csv  Nombres de los códigos FIPS que usa GDELT para la geografía.
"""
from pyspark.ml.feature import NGram
from pyspark.sql import DataFrame, Window, functions as F

from common import fold, key, static

# Nombres de entidades que también son palabras comunes o nombres propios frecuentes
AMBIGUOUS = {
    "chad", "jordan", "georgia", "turkey", "china", "guinea", "victoria", "lima", "male", "praia",
    "apple", "amazon", "meta", "tesla", "union", "francis", "charles", "king", "states",
    "republic", "kingdom", "island", "islands", "city", "saint", "santo", "santa", "nice",
}
KIND_ORDER = {"pais": 0, "organizacion": 1, "empresa": 2, "jefe_estado": 3, "jefe_gobierno": 4, "capital": 5}
QUAD = {1: "Cooperación verbal", 2: "Cooperación material", 3: "Conflicto verbal", 4: "Conflicto material"}


class Static:
    """Carga cada dataset una vez por job y lo marca para broadcast: son tablas chicas que se
    copian a cada worker en lugar de mover los datos grandes."""

    def __init__(self, spark):
        self.spark = spark
        ent = static(spark, "entities.csv")
        self.entities = ent.select("qid", "label", "kind").distinct()
        order = F.create_map(*[x for k, v in KIND_ORDER.items() for x in (F.lit(k), F.lit(v))])
        aliases = (
            ent.select(key(F.col("alias")).alias("key"), "qid", order[F.col("kind")].alias("rank"))
            .where((F.length("key") >= 4) & ~F.col("key").isin(*AMBIGUOUS))
            .withColumn("best", F.min("rank").over(Window.partitionBy("key")))
            .where("rank = best")
            .groupBy("key").agg(F.min("qid").alias("qid"))
        )
        self.aliases = F.broadcast(aliases.cache())
        self.langs = F.broadcast(
            static(spark, "wikis.csv").where("project = 'wiki' AND lang IS NOT NULL")
            .groupBy("lang").agg(F.first("lang_name").alias("lang_name"))
        )
        self.wikis = F.broadcast(static(spark, "wikis.csv").select("wiki", F.col("lang").alias("wiki_lang"), "project"))
        self.countries = F.broadcast(static(spark, "countries.csv").where("fips IS NOT NULL").dropDuplicates(["fips"]))
        self.fips = F.broadcast(static(spark, "fips_countries.csv"))
        self.cameo_events = F.broadcast(static(spark, "cameo_events.csv"))
        self.cameo_countries = F.broadcast(static(spark, "cameo_countries.csv"))
        self.cameo_types = F.broadcast(static(spark, "cameo_types.csv"))

    def match(self, df, id_col, keys_col):
        """(id, arreglo de llaves) -> (id, entidades): qids distintos de las llaves que están en el diccionario."""
        exploded = df.select(id_col, F.explode(keys_col).alias("key"))
        return exploded.join(self.aliases, "key").groupBy(id_col).agg(F.array_sort(F.collect_set("qid")).alias("entities"))


def with_entities(df, matched, id_col="_id"):
    return df.join(matched, id_col, "left").withColumn(
        "entities", F.coalesce("entities", F.array().cast("array<string>"))
    )


def enrich_posts(posts: DataFrame, st: Static) -> DataFrame:
    """Idioma, entidades mencionadas (por hashtag o en el texto) y antigüedad de la cuenta."""
    words = posts.select(
        "_id", F.filter(F.split(fold(F.coalesce("text", F.lit(""))), r"[^\p{L}\p{N}]+"), lambda w: w != "").alias("w1")
    )
    words = NGram(n=2, inputCol="w1", outputCol="w2").transform(words)
    words = NGram(n=3, inputCol="w1", outputCol="w3").transform(words)
    grams = words.select("_id", F.transform(F.concat("w1", "w2", "w3"), lambda g: F.regexp_replace(g, " ", "")).alias("k"))
    keys = grams.join(posts.select("_id", "hashtags"), "_id").select("_id", F.array_union("k", "hashtags").alias("keys"))

    out = with_entities(posts, st.match(keys, "_id", "keys"))
    out = out.join(st.langs, "lang", "left")
    if "author_created_at" in posts.columns:
        out = out.withColumn("author_age_days", F.datediff("ts", "author_created_at"))
    return out


def enrich_edits(edits: DataFrame, st: Static) -> DataFrame:
    """Idioma y proyecto de la wiki, y la entidad de la que trata el artículo."""
    out = edits.join(st.wikis, "wiki", "left").join(st.langs, F.col("wiki_lang") == F.col("lang"), "left")
    out = out.drop("lang").withColumnRenamed("wiki_lang", "lang")
    matched = st.match(edits.where("title_key IS NOT NULL").select("_id", F.array("title_key").alias("k")), "_id", "k")
    return with_entities(out, matched)


def enrich_news(news: DataFrame, st: Static) -> DataFrame:
    """Descripciones CAMEO, país y continente del lugar, países y tipos de los actores y entidades."""
    ev = st.cameo_events
    out = (
        news.join(ev.select(F.col("code").alias("event_code"), F.col("description").alias("event_desc")), "event_code", "left")
        .join(ev.select(F.col("code").alias("root_code"), F.col("description").alias("root_desc")), "root_code", "left")
        .withColumn("quad_label", F.create_map(*[x for k, v in QUAD.items() for x in (F.lit(k), F.lit(v))])[F.col("quad_class")])
    )
    c = st.countries
    out = (
        out.join(c.select(F.col("fips").alias("place_fips"), F.col("qid").alias("place_qid"), F.col("iso2").alias("place_iso2"),
                          F.col("name").alias("place_country_es"), F.col("continent")), "place_fips", "left")
        .join(st.fips.select(F.col("fips").alias("place_fips"), F.col("name").alias("place_country_en")), "place_fips", "left")
        .withColumn("place_country", F.coalesce("place_country_es", "place_country_en"))
        .drop("place_country_es", "place_country_en")
    )
    for a in ("actor1", "actor2"):
        out = (
            out.join(st.cameo_countries.select(F.col("code").alias(f"{a}_country"), F.col("name").alias(f"{a}_country_name")), f"{a}_country", "left")
            .join(st.cameo_types.select(F.col("code").alias(f"{a}_type"), F.col("label").alias(f"{a}_type_label")), f"{a}_type", "left")
        )
    keys = news.select("_id", F.filter(F.array(key(F.col("actor1")), key(F.col("actor2"))), lambda k: k.isNotNull()).alias("k"))
    out = with_entities(out, st.match(keys, "_id", "k"))
    # El país donde ocurrió el evento también es una entidad
    return out.withColumn(
        "entities",
        F.array_sort(F.array_distinct(F.when(F.col("place_qid").isNotNull(), F.array_union("entities", F.array("place_qid"))).otherwise(F.col("entities")))),
    )
