"""Pruebas de las consultas analíticas con series sintéticas cuyo resultado se conoce de antemano.

    docker compose run --rm --no-deps processing /opt/spark/bin/spark-submit --master "local[2]" /jobs/tests/test_analysis.py
"""
import math
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
os.environ.setdefault("TW_SALT", "sal-de-prueba")

from pyspark.sql import SparkSession, functions as F  # noqa: E402

from analysis import cluster_ranking, cross_platform, edit_wars, news_tone, recurrent_accounts, spikes  # noqa: E402

T0 = datetime(2026, 12, 10, tzinfo=timezone.utc)


class Analysis(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 4).config("spark.sql.session.timeZone", "UTC").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")

    def test_spike_episodes(self):
        # Dos episodios del mismo tema: ventanas 10-12 y 20 (la 13 no llega al umbral)
        z = {10: 6.0, 11: 9.0, 12: 5.0, 13: 2.0, 20: 7.0}
        rows = [("#x", src, T0 + timedelta(minutes=15 * n), 50, 40, 5.0, v, "hashtag", None)
                for n, v in z.items() for src in ("all", "bluesky")]
        df = self.spark.createDataFrame(rows, "topic string, source string, window_start timestamp, events long, authors long, baseline double, zscore double, kind string, qid string")
        eps = sorted((r["windows"], r["peak_z"], r["events"]) for r in spikes(df).where("source = 'all'").collect())
        self.assertEqual(eps, [(1, 7.0, 50), (3, 9.0, 150)])
        self.assertEqual(spikes(df).where("source = 'all'").first()["sources_up"], ["bluesky"])

    def test_cross_platform_lags(self):
        """A: Wikipedia repite la serie social 2 horas después. B: las redes repiten las noticias 1 hora después."""
        rows = []
        for h in range(48):
            t = T0 + timedelta(hours=h)
            wave = lambda k: 10 + 8 * math.sin((h - k) / 3) + (h - k) % 5
            for src, n in (("bluesky", wave(0)), ("wikimedia", wave(2))):
                rows.append(("A", "Q1", src, t, int(n)))
            for src, n in (("gdelt", wave(0)), ("bluesky", wave(1))):
                rows.append(("B", "Q2", src, t, int(n)))
        df = self.spark.createDataFrame(rows, "topic string, qid string, source string, window_start timestamp, events long")
        df = df.withColumn("kind", F.lit("entity"))
        out = {r["topic"]: r for r in cross_platform(df).collect()}
        self.assertEqual(out["A"]["lag_social_wiki"], 2)
        self.assertGreater(out["A"]["r_social_wiki"], 0.99)
        self.assertEqual(out["A"]["pattern"], "Redes → Wikipedia")
        self.assertEqual(out["B"]["lag_news_social"], 1)
        self.assertEqual(out["B"]["pattern"], "Noticia → redes")

    def test_edit_wars(self):
        rows = [("enwiki", "A", T0 + timedelta(hours=h), "en", 10, 0, 4, 2, 4, 500, ["Q1"]) for h in range(3)]
        rows += [("enwiki", "B", T0, "en", 50, 5, 20, 0, 0, 900, [])]  # mucha edición sin reversiones
        df = self.spark.createDataFrame(rows, "wiki string, title string, hour timestamp, lang string, edits long, bot_edits long, editors long, anon_edits long, reverts long, bytes_changed long, entities array<string>")
        wars = edit_wars(df).collect()
        self.assertEqual([w["title"] for w in wars], ["A"])
        a = wars[0]
        self.assertEqual((a["edits"], a["reverts"], a["editor_hours"], a["hours_active"]), (30, 12, 12, 3))
        self.assertAlmostEqual(a["score"], 12 * 0.4 * math.log2(13))

    def test_news_tone_trend(self):
        rows = []
        for d in range(4):
            for i in range(80):
                rows.append((f"{d}-{i}", T0 + timedelta(days=d, minutes=i), -1.0 - d, 4 if i % 4 == 0 else 1, 1, "Ucrania", "UA", "Europa", "FIGHT"))
        df = self.spark.createDataFrame(rows, "_id string, ts timestamp, avg_tone double, quad_class int, mentions int, place_country string, place_iso2 string, continent string, root_desc string")
        daily, trend = news_tone(df.withColumn("goldstein", df.avg_tone))
        self.assertEqual(daily.count(), 4)
        t = trend.first()
        self.assertAlmostEqual(t["tone_slope"], -1.0)
        self.assertAlmostEqual(t["material_conflict"], 0.25)

    def test_clusters_and_accounts(self):
        rows = [("c1", 10, 10, 1, T0, T0 + timedelta(minutes=2), 120, ["a", "b", "c"], ["x"]),
                ("c2", 10, 3, 2, T0 + timedelta(days=1), T0 + timedelta(days=1, hours=5), 18000, ["a", "d"], ["y"])]
        df = self.spark.createDataFrame(rows, "_id string, size long, authors long, variants long, first_seen timestamp, last_seen timestamp, span_s long, members array<string>, hashtags array<string>")
        ranked = {r["_id"]: r for r in cluster_ranking(df).collect()}
        self.assertGreater(ranked["c1"]["score"], ranked["c2"]["score"])  # más cuentas y más rápido
        self.assertTrue(ranked["c1"]["exact_copy"])
        acc = recurrent_accounts(df).collect()
        self.assertEqual([(r["account"], r["clusters"], r["days"], r["hashtags"]) for r in acc], [("a", 2, 2, ["x", "y"])])


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if result.wasSuccessful() else 1)
