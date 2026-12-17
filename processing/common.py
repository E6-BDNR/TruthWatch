"""Utilidades compartidas por los jobs: sesión de Spark, lectura y escritura en las tres bases,
estado incremental y funciones de normalización.

Todo se expresa con funciones nativas de Spark (sin UDF de Python), así que los workers no
necesitan este módulo: solo el driver lo importa.
"""
import csv
import os
from datetime import datetime, timedelta, timezone
from functools import reduce
from operator import or_
from pathlib import Path
from urllib.parse import quote_plus

from pyspark.sql import Column, DataFrame, SparkSession, functions as F, types as T

env = os.environ
STATIC = Path(__file__).resolve().parent.parent / "data" / "static"
if not STATIC.exists():  # dentro del contenedor de Spark los datasets se montan aparte
    STATIC = Path("/data/static")

UTC = timezone.utc
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def spark_session(app):
    spark = SparkSession.builder.appName(app).getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ---------------------------------------------------------------- MongoDB

def mongo_uri():
    return f"mongodb://spark:{quote_plus(env['MONGO_SPARK_PASSWORD'])}@mongo-router:27017/?authSource=admin"


def date_json(dt):
    """Fecha en Extended JSON, para los $match del pipeline de lectura."""
    return '{"$date": {"$numberLong": "%d"}}' % int(dt.timestamp() * 1000)


SINGLE = "com.mongodb.spark.sql.connector.read.partitioner.SinglePartitionPartitioner"
MIN_DOCS = 10      # con menos documentos en la colección, el particionador por omisión falla
with_data = set()  # colecciones que ya pasaron de MIN_DOCS: no se vuelven a sondear


def has_data(spark, db, coll):
    """El particionador por omisión falla ($bucketAuto con 0 buckets) si la colección completa tiene
    0 o 1 documentos, como en la primera corrida de un despliegue nuevo. Ahí se lee en una sola partición."""
    if (db, coll) not in with_data:
        probe = (spark.read.format("mongodb").option("connection.uri", mongo_uri()).option("database", db)
                 .option("collection", coll).option("partitioner", SINGLE)
                 .option("aggregation.pipeline", '[{"$limit": %d}]' % MIN_DOCS))
        if probe.load().count() >= MIN_DOCS:
            with_data.add((db, coll))
    return (db, coll) in with_data


def read_mongo(spark, db, coll, schema=None, match=None):
    """Lee una colección. `match` es un $match en JSON que MongoDB aplica antes de mandar datos."""
    r = (
        spark.read.format("mongodb")
        .option("connection.uri", mongo_uri())
        .option("database", db)
        .option("collection", coll)
    )
    if not has_data(spark, db, coll):
        r = r.option("partitioner", SINGLE)
    if match:
        r = r.option("aggregation.pipeline", '[{"$match": %s}]' % match)
    if schema is not None:
        r = r.schema(schema)
    return r.load()


def read_window(spark, db, coll, field, start, end, schema=None):
    """Documentos con start <= field < end."""
    match = '{"%s": {"$gte": %s, "$lt": %s}}' % (field, date_json(start), date_json(end))
    return read_mongo(spark, db, coll, schema, match)


def write_mongo(df, coll, db="curated", operation="replace"):
    """Escribe por _id con reemplazo y upsert: volver a procesar una ventana no duplica nada.
    Con operation="update" solo cambia las columnas del DataFrame ($set) en documentos existentes."""
    (
        df.write.format("mongodb")
        .option("connection.uri", mongo_uri())
        .option("database", db)
        .option("collection", coll)
        .option("operationType", operation)
        .option("upsertDocument", str(operation == "replace").lower())
        .mode("append")
        .save()
    )


# ---------------------------------------------------------------- Cassandra y Neo4j

def write_cassandra(df, table):
    (
        df.write.format("org.apache.spark.sql.cassandra")
        .option("spark.cassandra.auth.username", "spark_writer")
        .option("spark.cassandra.auth.password", env["CASSANDRA_SPARK_PASSWORD"])
        .options(keyspace="truthwatch", table=table)
        .mode("append")
        .save()
    )


def write_neo4j(df, query, script=None):
    """Cada fila llega a Cypher como `event`. Se escribe desde una sola partición: varias
    transacciones con MERGE sobre los mismos nodos se bloquean entre sí en Neo4j."""
    w = (
        df.coalesce(1).write.format("org.neo4j.spark.DataSource")
        .option("url", "bolt://neo4j:7687")
        .option("authentication.basic.username", "neo4j")
        .option("authentication.basic.password", env["NEO4J_PASSWORD"])
        .option("query", query)
        .option("batch.size", "5000")
    )
    if script:
        w = w.option("script", script)
    w.mode("append").save()


# ---------------------------------------------------------------- Estado incremental

STATE_SCHEMA = T.StructType([T.StructField("_id", T.StringType()), T.StructField("until", T.TimestampType())])


def get_state(spark, job, default):
    rows = read_mongo(spark, "curated", "job_state", STATE_SCHEMA, '{"_id": "%s"}' % job).collect()
    if rows and rows[0]["until"]:
        # PySpark devuelve las fechas sin zona y en la hora local del proceso
        return rows[0]["until"].astimezone(UTC)
    return default


def set_state(spark, job, until):
    write_mongo(spark.createDataFrame([(job, until)], STATE_SCHEMA), "job_state")


def now():
    return datetime.now(UTC)


def windows(start, end, step):
    """Parte [start, end) en tramos de `step` para no cargar días completos en memoria."""
    while start < end:
        yield start, min(start + step, end)
        start = start + step


def default_start():
    """Sin estado previo se empieza por lo más viejo que todavía guarda raw (TTL de 7 días)."""
    return (now() - timedelta(days=7)).replace(minute=0, second=0, microsecond=0)


# ---------------------------------------------------------------- Normalización

ACCENTS = "áàäâãåéèëêíìïîóòöôõúùüûñçÁÀÄÂÃÅÉÈËÊÍÌÏÎÓÒÖÔÕÚÙÜÛÑÇ"
PLAIN = "aaaaaaeeeeiiiiooooouuuuncAAAAAAEEEEIIIIOOOOOUUUUNC"


def fold(c: Column) -> Column:
    """Minúsculas y sin acentos."""
    return F.lower(F.translate(c, ACCENTS, PLAIN))


def key(c: Column) -> Column:
    """Llave común entre fuentes: sin acentos, minúsculas y solo letras y números.

    "#UnitedStates", "United_States" (Wikipedia) y "UNITED STATES" (GDELT) dan "unitedstates"."""
    return F.regexp_replace(fold(c), r"[^\p{L}\p{N}]", "")


def pseudonym(c: Column) -> Column:
    """Seudónimo estable: SHA-256 con sal secreta, truncado a 20 caracteres hex.

    Sin la sal no se puede recuperar el identificador original ni comprobar uno adivinado."""
    return F.when(c.isNotNull(), F.substring(F.sha2(F.concat(F.lit(env["TW_SALT"]), c), 256), 1, 20))


def domain(url: Column) -> Column:
    """Dominio de una URL sin 'www.'."""
    host = F.lower(F.regexp_extract(url, r"^[a-zA-Z]+://([^/:?#]+)", 1))
    return F.when(host != "", F.regexp_replace(host, r"^www\.", ""))


def static(spark, name):
    """Dataset estático como DataFrame. Se lee en el driver (son KB) y se reparte a los workers,
    así que no hace falta que los workers tengan el archivo."""
    with open(STATIC / name, newline="", encoding="utf-8") as f:
        rows = list(csv.reader(f))
    schema = T.StructType([T.StructField(c, T.StringType()) for c in rows[0]])
    return spark.createDataFrame([[v or None for v in r] for r in rows[1:]], schema)


# Contenido sexual: etiquetas que pone el autor en Bluesky y hashtags inequívocos (nsfw_tags.csv).
# graphic-media (violencia) no se filtra: ahí cae material de guerra, relevante para la desinformación.
# La marca "sensitive" de Mastodon tampoco: se usa mucho como aviso en posts de política.
NSFW_LABELS = ("porn", "sexual", "nudity")
nsfw_tags = {}  # "exacto": hashtags completos; "contiene": fragmentos (el spam cambia la ciudad en cada hashtag)


def sfw(spark, posts: DataFrame) -> DataFrame:
    """Quita los posts sexuales del análisis. Siguen guardados en raw y curated."""
    if not nsfw_tags:
        for tag, match in static(spark, "nsfw_tags.csv").select(key(F.col("tag")), "match").distinct().collect():
            nsfw_tags.setdefault(match, []).append(tag)
    empty = F.array().cast("array<string>")
    labels = F.coalesce(F.col("labels"), empty) if "labels" in posts.columns else empty
    hashtags = F.coalesce(F.col("hashtags"), empty)
    contains = nsfw_tags.get("contiene", [])
    bad = (F.arrays_overlap(labels, F.array(*map(F.lit, NSFW_LABELS)))
           | F.arrays_overlap(hashtags, F.array(*map(F.lit, nsfw_tags.get("exacto", [])))))
    if contains:
        bad = bad | F.exists(hashtags, lambda h: reduce(or_, [h.contains(c) for c in contains]))
    return posts.where(~F.coalesce(bad, F.lit(False)))
