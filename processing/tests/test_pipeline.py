"""Prueba de punta a punta: curate -> transform -> graph con las bases cambiadas por un almacén en
memoria. Comprueba que los jobs encajan entre sí (columnas, estado incremental, idempotencia).

    docker compose run --rm --no-deps processing spark-submit --master "local[2]" /jobs/tests/test_pipeline.py
"""
import json
import os
import sys
import unittest
from datetime import timedelta

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("TW_SALT", "sal-de-prueba")

from pyspark.sql import SparkSession, Window, functions as F  # noqa: E402

import common  # noqa: E402
import curate  # noqa: E402
import graph  # noqa: E402
import transform  # noqa: E402
from clean import BLUESKY, MASTODON, WIKIMEDIA  # noqa: E402
from test_processing import T0, bsky, masto, wiki  # noqa: E402


class Store:
    """MongoDB, Cassandra y Neo4j de mentira: guardan DataFrames por colección o tabla."""

    def __init__(self, spark):
        self.spark, self.data, self.cassandra, self.neo4j, self.seq = spark, {}, {}, [], 0

    def put(self, db, coll, df):
        self.data[(db, coll)] = df.localCheckpoint()

    def _project(self, df, schema):
        if schema is None:
            return df
        cols = [F.col(f.name).cast(f.dataType) if f.name in df.columns else F.lit(None).cast(f.dataType).alias(f.name) for f in schema]
        return df.select(*cols)

    def _match(self, df, match):
        for k, v in json.loads(match).items():
            if isinstance(v, dict) and "$in" in v:
                df = df.where(F.col(k).isin(v["$in"]))
            elif isinstance(v, dict) and "$ne" in v:
                df = df.where(F.col(k).isNotNull())
            else:
                df = df.where(F.col(k) == v)
        return df

    def read_mongo(self, spark, db, coll, schema=None, match=None):
        df = self.data.get((db, coll))
        if df is None:
            return spark.createDataFrame([], schema)
        return self._project(self._match(df, match) if match else df, schema)

    def read_window(self, spark, db, coll, field, start, end, schema=None):
        df = self.data.get((db, coll))
        if df is None:
            return spark.createDataFrame([], schema)
        return self._project(df.where((F.col(field) >= F.lit(start)) & (F.col(field) < F.lit(end))), schema)

    def write_mongo(self, df, coll, db="curated", operation="replace"):
        self.seq += 1
        new = df.withColumn("_seq", F.lit(self.seq))
        old = self.data.get((db, coll))
        if old is not None and operation == "update":
            cols = [c for c in df.columns if c != "_id"]
            upd = df.select("_id", *[F.col(c).alias(f"_u_{c}") for c in cols]).withColumn("_hit", F.lit(True))
            merged = old.join(upd, "_id", "left")
            for c in cols:
                merged = merged.withColumn(c, F.when(F.col("_hit"), F.col(f"_u_{c}")).otherwise(F.col(c)))
            self.put(db, coll, merged.drop("_hit", *[f"_u_{c}" for c in cols]))
            return
        both = new if old is None else old.unionByName(new, allowMissingColumns=True)
        latest = Window.partitionBy("_id").orderBy(F.desc("_seq"))
        self.put(db, coll, both.withColumn("_n", F.row_number().over(latest)).where("_n = 1").drop("_n"))

    def write_cassandra(self, df, table):
        self.cassandra[table] = df.localCheckpoint() if table not in self.cassandra else self.cassandra[table].unionByName(df).localCheckpoint()

    def write_neo4j(self, df, query, script=None):
        self.neo4j.append((query.split("\n")[1].strip(), df.count()))


class Pipeline(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 4).config("spark.sql.session.timeZone", "UTC").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.store = s = Store(cls.spark)
        for mod in (common, curate, transform, graph):
            for name in ("read_mongo", "read_window", "write_mongo", "write_cassandra", "write_neo4j"):
                if hasattr(mod, name):
                    setattr(mod, name, getattr(s, name))
        start = T0 - timedelta(hours=1)
        for mod in (curate, transform, graph):
            mod.default_start = lambda: start
            mod.now = lambda: T0 + timedelta(hours=2)
        common.now = lambda: T0 + timedelta(hours=2)

        spam = "Breaking: the election in the north was stolen by foreign agents, share this before it is deleted"
        bluesky = [bsky(f"did:plc:{i}", f"p{i}", "001", text=f"{spam} #Ukraine", tags=["Ukraine"], at=T0 + timedelta(minutes=i)) for i in range(5)]
        bluesky += [
            bsky("did:plc:z", "q", "001", text="Talks between NATO and Russia today #Ukraine", tags=["Ukraine"], at=T0),
            bsky("did:plc:z", "q", "002", op="delete", at=T0 + timedelta(minutes=30)),
        ]
        s.put("raw", "bluesky", cls.spark.createDataFrame(bluesky, BLUESKY))
        s.put("raw", "mastodon", cls.spark.createDataFrame([masto("https://mas.to/users/x/statuses/1", "mas.to", "<p>Ucrania hoy</p>", tags=["Ucrania"])], MASTODON))
        s.put("raw", "wikimedia", cls.spark.createDataFrame(
            [wiki(str(i), "Ukraine", f"user{i % 3}", comment="Reverted edit" if i % 2 else "", at=T0 + timedelta(minutes=i)) for i in range(6)], WIKIMEDIA))

        st = curate.Static(cls.spark)
        for src in ("wikimedia", "mastodon", "bluesky"):
            curate.curate(cls.spark, st, src)
        s.put("curated", "job_state", s.data[("curated", "job_state")].union(
            cls.spark.createDataFrame([("curate.gdelt", T0 + timedelta(hours=2) - curate.LAG, 99)], "_id string, until timestamp, _seq int")))
        transform.run(cls.spark)
        graph.run(cls.spark)

    def coll(self, name):
        return self.store.data[("curated", name)]

    def test_curated(self):
        posts = {r["raw_id"]: r for r in self.coll("posts").collect()}
        self.assertEqual(len(posts), 7)
        deleted = posts["did:plc:z/q/002"]
        self.assertTrue(deleted["deleted"])
        self.assertIsNone(deleted["text"])
        self.assertEqual(self.coll("edits").count(), 6)
        q = {r["source"]: r for r in self.coll("quality").collect()}
        self.assertEqual((q["bluesky"]["raw"], q["bluesky"]["curated"], q["bluesky"]["discarded"]), (7, 6, 1))

    def test_state_is_saved(self):
        state = {r["_id"]: r["until"] for r in self.coll("job_state").collect()}
        self.assertIn("transform", state)
        self.assertEqual(state["graph"], state["transform"])

    def test_metrics(self):
        m = self.store.cassandra["metrics_by_topic"]
        top = {(r["topic"], r["source"]): r["events"] for r in m.groupBy("topic", "source").agg(F.sum("events").alias("events")).collect()}
        self.assertEqual(top[("#ukraine", "bluesky")], 5)  # el post borrado ya no cuenta su hashtag
        self.assertEqual(top[("Ukraine", "wikimedia")], 6)
        self.assertIn(("Ukraine", "all"), top)

    def test_articles_and_clusters(self):
        a = self.store.cassandra["edits_by_article"].first()
        self.assertEqual((a["title"], a["edits"], a["editors"], a["reverts"]), ("Ukraine", 6, 3, 3))
        c = self.store.cassandra["clusters_by_day"].first()
        self.assertEqual((c["size"], c["authors"]), (5, 5))

    def test_graph(self):
        written = dict(self.store.neo4j)
        self.assertGreater(written["MERGE (a:Account {id: event.author}) ON CREATE SET a.source = event.source"], 0)
        self.assertEqual(written["MERGE (u:Editor {id: event.editor}) SET u.anon = event.anon = 1"], 3)
        self.assertEqual(written["MERGE (a:Account {id: event.a}) MERGE (b:Account {id: event.b})"], 10)  # 5 cuentas: 10 pares


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if result.wasSuccessful() else 1)
