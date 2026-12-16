"""Job 1: raw -> curated. Limpia, enriquece y guarda cada fuente por tramos de tiempo.

    spark-submit /jobs/curate.py [fuente ...]

Procesa lo que llegó a raw desde la última corrida (por `received_at`) en tramos de una hora,
y guarda en curated.job_state hasta dónde llegó. Si se interrumpe, retoma desde ahí; si un tramo
se procesa dos veces, el reemplazo por _id lo deja igual.

| raw.<fuente>      | curated |
| bluesky, mastodon | posts   |
| wikimedia         | edits   |
| gdelt             | news    |
"""
import sys
import time
from datetime import timedelta

from pyspark.sql import functions as F, types as T

from clean import CLEANERS, SCHEMAS, bluesky_gone_accounts
from common import default_start, get_state, now, read_mongo, read_window, set_state, spark_session, windows, write_mongo
from enrich import Static, enrich_edits, enrich_news, enrich_posts

TARGET = {"bluesky": "posts", "mastodon": "posts", "wikimedia": "edits", "gdelt": "news"}
ENRICH = {"posts": enrich_posts, "edits": enrich_edits, "news": enrich_news}
ID = T.StructType([T.StructField("_id", T.StringType())])
STEP = timedelta(hours=1)
LAG = timedelta(minutes=2)  # margen para lo que el sink todavía está escribiendo


def forget_accounts(spark, gone):
    """Quita el texto de curated.posts de las cuentas que se eliminaron o fueron dadas de baja."""
    authors = [r["author"] for r in gone.collect()]
    if not authors:
        return 0
    match = '{"source": "bluesky", "author": {"$in": [%s]}, "text": {"$ne": null}}' % ", ".join(f'"{a}"' for a in authors)
    ids = read_mongo(spark, "curated", "posts", ID, match).cache()
    n = ids.count()
    if n:
        gone = ids.select("_id", F.lit(None).cast("string").alias("text"), F.lit(None).cast("int").alias("text_len"), F.lit(True).alias("deleted"))
        write_mongo(gone, "posts", operation="update")
    ids.unpersist()
    return n


def curate(spark, st, source):
    start = get_state(spark, f"curate.{source}", default_start())
    end = now() - LAG
    for a, b in windows(start, end, STEP):
        t = time.time()
        raw = read_window(spark, "raw", source, "received_at", a, b, SCHEMAS[source]).cache()
        n_raw = raw.count()
        target = TARGET[source]
        out = ENRICH[target](CLEANERS[source](raw), st).withColumn("processed_at", F.current_timestamp())
        out = out.cache()
        n_out = out.count()
        if n_out:
            write_mongo(out, target)
        forgotten = forget_accounts(spark, bluesky_gone_accounts(raw)) if source == "bluesky" else 0
        if n_raw:
            quality(spark, source, a, b, n_raw, out)
        set_state(spark, f"curate.{source}", b)
        raw.unpersist()
        out.unpersist()
        print(f"[curate] {source} {a:%m-%d %H:%M}–{b:%H:%M}: {n_raw} crudos -> {n_out} limpios"
              + (f", {forgotten} posts olvidados" if forgotten else "") + f" ({time.time() - t:.0f} s)", flush=True)


def quality(spark, source, start, end, n_raw, out):
    """Conteos y nulos por tramo, para la tabla de calidad de datos del README."""
    cols = [c for c in ("text", "lang", "ts", "editor", "author", "event_date", "goldstein", "place_country") if c in out.columns]
    agg = out.agg(
        F.count("*").alias("rows"),
        F.sum((F.size("entities") > 0).cast("int")).alias("with_entities"),
        *[F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in cols],
    ).first().asDict()
    doc = spark.createDataFrame([{
        "_id": f"{source}/{start:%Y%m%d%H%M}",
        "source": source,
        "window_start": start,
        "window_end": end,
        "raw": n_raw,
        "curated": agg["rows"] or 0,
        # Duplicados, versiones anteriores y eventos que no son de interés (p. ej. categorize)
        "discarded": n_raw - (agg["rows"] or 0),
        "with_entities": agg["with_entities"] or 0,
        "nulls": {c: agg[f"null_{c}"] or 0 for c in cols},
    }])
    write_mongo(doc, "quality")


if __name__ == "__main__":
    spark = spark_session("curate")
    st = Static(spark)
    for source in sys.argv[1:] or ["gdelt", "wikimedia", "mastodon", "bluesky"]:
        curate(spark, st, source)
