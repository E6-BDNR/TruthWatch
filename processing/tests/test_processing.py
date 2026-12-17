"""Pruebas de los jobs con datos de ejemplo, en Spark local y sin bases de datos.

    docker compose run --rm --no-deps processing spark-submit --master "local[2]" /jobs/tests/test_processing.py
"""
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
os.environ.setdefault("TW_SALT", "sal-de-prueba")

from pyspark.sql import SparkSession, functions as F  # noqa: E402

from clean import BLUESKY, GDELT, GDELT_COLUMNS, MASTODON, WIKIMEDIA, bluesky_gone_accounts, clean_bluesky, clean_gdelt, clean_mastodon, clean_wikimedia  # noqa: E402
from common import sfw  # noqa: E402
from enrich import Static, enrich_edits, enrich_news, enrich_posts  # noqa: E402
from graph import edited_by, human_edits  # noqa: E402
from transform import article_hours, clusters, components, topic_windows, zscores  # noqa: E402

T0 = datetime(2026, 12, 14, 12, 0, tzinfo=timezone.utc)
US = lambda dt: int(dt.timestamp() * 1_000_000)


def bsky(did, rkey, rev, op="create", text=None, at=T0, tags=(), langs=("en",), kind="commit", status=None):
    record = None
    if op != "delete":
        record = {
            "text": text, "createdAt": at.isoformat().replace("+00:00", "Z"), "langs": list(langs),
            "facets": [{"features": [{"$type": "app.bsky.richtext.facet#tag", "tag": t, "uri": None, "did": None}]} for t in tags]
            + [{"features": [{"$type": "app.bsky.richtext.facet#link", "tag": None, "uri": "https://www.Example.com/a?b", "did": None}]}],
            "reply": None, "labels": None,
        }
    data = {"did": did, "time_us": US(at), "kind": kind, "account": {"active": status is None, "status": status} if kind == "account" else None,
            "commit": {"rev": rev, "operation": op, "collection": "app.bsky.feed.post", "rkey": rkey, "record": record} if kind == "commit" else None}
    _id = f"{did}/{rkey}/{rev}" if kind == "commit" else f"{did}/{kind}/{US(at)}"
    return {"_id": _id, "received_at": at, "data": data}


def wiki(id_, title, user, comment="", bot=False, type_="edit", old=100, new=120, at=T0, wiki_="enwiki"):
    return {"_id": id_, "received_at": at, "data": {
        "meta": {"id": id_, "dt": at.isoformat(), "domain": "en.wikipedia.org"}, "type": type_, "namespace": 0, "title": title,
        "comment": comment, "timestamp": int(at.timestamp()), "user": user, "bot": bot, "minor": False,
        "length": {"old": old, "new": new}, "revision": {"old": 1, "new": 2}, "wiki": wiki_, "log_type": None, "log_action": None}}


def masto(uri, instance, content, at=T0, edited=None, tags=()):
    return {"_id": f"{uri}@{edited or at.isoformat()}", "received_at": at, "data": {"instance": instance, "status": {
        "uri": uri, "created_at": at.isoformat(), "edited_at": edited, "content": content, "language": "es", "sensitive": False,
        "spoiler_text": "", "visibility": "public", "replies_count": 1, "reblogs_count": 2, "favourites_count": 3,
        "tags": [{"name": t} for t in tags], "mentions": [], "card": None,
        "account": {"url": "https://mas.to/@alguien", "bot": False, "created_at": "2025-12-14T00:00:00Z", "followers_count": 10, "statuses_count": 5}}}}


class Processing(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", 4).config("spark.sql.session.timeZone", "UTC").getOrCreate()
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.st = Static(cls.spark)

    def df(self, rows, schema):
        return self.spark.createDataFrame(rows, schema)

    # ---------------------------------------------------------------- Bluesky

    def test_bluesky_versions_deletes_and_pseudonyms(self):
        raw = self.df([
            bsky("did:plc:a", "p1", "001", text="War in #Ukraine again", tags=["Ukraine"]),
            bsky("did:plc:a", "p1", "002", op="update", text="War in #Ukraine again (edited)", tags=["Ukraine"]),
            bsky("did:plc:a", "p1", "002", op="update", text="War in #Ukraine again (edited)", tags=["Ukraine"]),  # duplicado
            bsky("did:plc:b", "p2", "001", text="secret text"),
            bsky("did:plc:b", "p2", "003", op="delete", at=T0 + timedelta(minutes=1)),
            bsky("did:plc:c", "x", "001", kind="account", status="deleted"),
            bsky("did:plc:c", "x", "001", kind="identity"),
        ], BLUESKY)
        out = {r["raw_id"]: r for r in clean_bluesky(raw).collect()}
        self.assertEqual(set(out), {"did:plc:a/p1/002", "did:plc:b/p2/003"})
        edited, deleted = out["did:plc:a/p1/002"], out["did:plc:b/p2/003"]
        self.assertIn("edited", edited["text"])
        self.assertEqual(edited["versions"], 3)
        self.assertEqual(edited["hashtags"], ["ukraine"])
        self.assertEqual(edited["domains"], ["example.com"])
        self.assertEqual(edited["lang"], "en")
        self.assertNotIn("did:plc", edited["author"] + edited["_id"])
        self.assertTrue(deleted["deleted"])
        self.assertIsNone(deleted["text"])
        self.assertEqual(bluesky_gone_accounts(raw).count(), 1)

    def test_bluesky_clock_skew(self):
        raw = self.df([bsky("did:plc:a", "p1", "001", text="hola")], BLUESKY)
        raw = raw.withColumn("data", F.col("data").withField("time_us", F.lit(US(T0 + timedelta(days=3)))))
        row = clean_bluesky(raw).first()
        self.assertTrue(row["clock_skew"])
        self.assertIsNone(row["created_at"])

    def test_posts_entities_from_text_and_hashtags(self):
        raw = self.df([
            bsky("did:plc:a", "p1", "001", text="Talks between the United States and NATO", tags=[]),
            bsky("did:plc:b", "p2", "001", text="nothing here", tags=["Ucrania"]),
            bsky("did:plc:c", "p3", "001", text="Chad went to the store"),  # nombre ambiguo: no cuenta
        ], BLUESKY)
        out = {r["raw_id"].split("/")[1]: r for r in enrich_posts(clean_bluesky(raw), self.st).collect()}
        self.assertTrue({"Q30", "Q7184"} <= set(out["p1"]["entities"]))
        self.assertIn("Q212", out["p2"]["entities"])
        self.assertEqual(out["p3"]["entities"], [])
        self.assertEqual(out["p1"]["lang_name"], "English")

    def test_sfw_filter(self):
        # Hashtags y etiquetas como quedan en curated.posts (los hashtags ya pasaron por key())
        posts = self.df([
            ("ok", ["ukraine"], []),
            ("label", ["ukraine"], ["porn"]),
            ("tag", ["nsfw", "ukraine"], None),
            ("tag_ja", ["エロ動画"], []),
            ("gore", ["ukraine"], ["graphic-media"]),   # violencia: no se filtra
            ("masto", ["uspol"], ["sensitive"]),        # aviso de contenido de Mastodon: no se filtra
            ("sin_tags", None, None),
            # Spam tailandés: el fragmento "นัดเย็ด" con otra ciudad, ya sin marcas de vocal como lo deja key()
            ("thai", ["นดเยดภเกต"], []),
            ("thai_ok", ["เชยงใหม"], []),                # "Chiang Mai" solo: no se filtra
        ], "_id string, hashtags array<string>, labels array<string>")
        self.assertEqual({r["_id"] for r in sfw(self.spark, posts).collect()}, {"ok", "gore", "masto", "sin_tags", "thai_ok"})

    # ---------------------------------------------------------------- Mastodon

    def test_mastodon_dedup_across_instances(self):
        uri = "https://mas.to/users/x/statuses/1"
        raw = self.df([
            masto(uri, "mas.to", "<p>Hola &amp; adiós <a href='#'>#Tag</a></p>", tags=["Tag"]),
            masto(uri, "mastodon.world", "<p>Hola &amp; adiós (editado)</p>", edited=(T0 + timedelta(minutes=5)).isoformat(), tags=["Tag"]),
        ], MASTODON)
        rows = enrich_posts(clean_mastodon(raw), self.st).collect()
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual(r["text"], "Hola & adiós (editado)")
        self.assertEqual(r["seen_on"], ["mas.to", "mastodon.world"])
        self.assertEqual(r["instance"], "mas.to")
        self.assertEqual(r["hashtags"], ["tag"])
        self.assertEqual(r["author_age_days"], 365)
        self.assertNotIn("mas.to", r["_id"] + r["author"])

    # ---------------------------------------------------------------- Wikimedia

    def test_wikimedia(self):
        raw = self.df([
            wiki("1", "Ukraine", "203.0.113.5", comment="Reverted edits by X (talk) to last version"),
            wiki("1", "Ukraine", "203.0.113.5", comment="Reverted edits by X (talk) to last version"),
            wiki("2", "Ukraine", "BotUser", bot=True),
            wiki("3", "Ukraine", "Persona", comment="Deshecha la edición 123", old=120, new=90, wiki_="eswiki"),
            wiki("4", "Category:X", "Persona", type_="categorize"),
        ], WIKIMEDIA)
        out = {r["_id"]: r for r in enrich_edits(clean_wikimedia(raw), self.st).collect()}
        self.assertEqual(set(out), {"1", "2", "3"})
        self.assertTrue(out["1"]["anon"] and out["1"]["is_revert"])
        self.assertFalse(out["2"]["is_revert"])
        self.assertTrue(out["3"]["is_revert"])
        self.assertEqual(out["3"]["delta"], -30)
        self.assertEqual(out["3"]["lang"], "es")
        self.assertEqual(out["1"]["entities"], ["Q212"])
        self.assertNotEqual(out["1"]["editor"], "203.0.113.5")

        hours = article_hours(enrich_edits(clean_wikimedia(raw), self.st)).collect()
        self.assertEqual({(h["wiki"], h["edits"], h["bot_edits"], h["reverts"]) for h in hours}, {("enwiki", 1, 1, 1), ("eswiki", 1, 0, 1)})

    def test_wikimedia_without_user(self):
        # Wikipedia suprime a veces el usuario: la edición cuenta, pero no crea un nodo Editor con id nulo
        edits = enrich_edits(clean_wikimedia(self.df([wiki("5", "Ukraine", None), wiki("6", "Ukraine", "Persona")], WIKIMEDIA)), self.st)
        out = {r["_id"]: r for r in edits.collect()}
        self.assertIsNone(out["5"]["editor"])
        self.assertIs(out["5"]["anon"], False)
        human = human_edits(edits)
        self.assertEqual({r["_id"] for r in human.collect()}, {"5", "6"})  # el artículo y sus entidades no se pierden
        self.assertEqual([(r["editor"] is None, r["n"]) for r in edited_by(human).collect()], [(False, 1)])

    # ---------------------------------------------------------------- GDELT

    def test_gdelt(self):
        row = {c: "" for c in GDELT_COLUMNS}
        row.update(GLOBALEVENTID="99", SQLDATE="20261214", IsRootEvent="1", EventCode="190", EventBaseCode="190",
                   EventRootCode="19", QuadClass="4", GoldsteinScale="-10.0", NumMentions="12", NumSources="3", NumArticles="10",
                   AvgTone="-6.5", Actor1Name="UKRAINE", Actor1CountryCode="UKR", Actor1Type1Code="MIL", Actor2Name="RUSSIA",
                   ActionGeo_CountryCode="UP", ActionGeo_Lat="0", ActionGeo_Long="0", DATEADDED="20261214121500",
                   SOURCEURL="https://www.news.example.org/story")
        raw = self.df([{"_id": "99", "received_at": T0, "data": row}, {"_id": "99", "received_at": T0, "data": row}], GDELT)
        out = enrich_news(clean_gdelt(raw), self.st).collect()
        self.assertEqual(len(out), 1)
        r = out[0]
        self.assertEqual(r["goldstein"], -10.0)
        self.assertIsNone(r["lat"])
        self.assertEqual(r["quad_label"], "Conflicto material")
        self.assertEqual(r["root_desc"].upper(), "FIGHT")
        when = clean_gdelt(raw).select(F.date_format("ts", "yyyy-MM-dd HH:mm").alias("t"), F.col("event_date").cast("string").alias("d")).first()
        self.assertEqual((when["t"], when["d"]), ("2026-12-14 12:15", "2026-12-14"))
        self.assertEqual(r["place_country"], "Ucrania")
        self.assertEqual(r["actor1_country_name"], "Ukraine")
        self.assertEqual(r["domain"], "news.example.org")
        self.assertTrue({"Q212", "Q159"} <= set(r["entities"]))

    # ---------------------------------------------------------------- Transformación

    def test_topic_windows_and_zscore(self):
        labels = self.spark.createDataFrame([("Q212", "Ukraine")], "qid string, label string")
        posts = self.spark.createDataFrame(
            [("bluesky", f"a{i}", T0 + timedelta(minutes=i % 10), ["ukraine"], ["Q212"]) for i in range(30)],
            "source string, author string, ts timestamp, hashtags array<string>, entities array<string>",
        )
        empty_edits = self.spark.createDataFrame([], "source string, ts timestamp, editor string, entities array<string>, namespace int, bot boolean")
        empty_news = self.spark.createDataFrame([], "ts timestamp, domain string, entities array<string>")
        tw = {(r["topic"], r["source"]): r for r in topic_windows(posts, empty_edits, empty_news, labels).collect()}
        self.assertEqual(tw[("Ukraine", "bluesky")]["events"], 30)
        self.assertEqual(tw[("#ukraine", "bluesky")]["authors"], 30)

        # Historia plana de 4 eventos por ventana y un pico de 40
        hist = [("Ukraine", "bluesky", T0 - timedelta(minutes=15 * k), 4, 4) for k in range(1, 97)] + [("Ukraine", "bluesky", T0, 40, 40)]
        df = self.spark.createDataFrame(hist, "topic string, source string, window_start timestamp, events long, authors long")
        df = df.withColumn("kind", F.lit("entity")).withColumn("qid", F.lit("Q212")).withColumn("_id", F.lit("x"))
        z = {(r["source"]): r for r in zscores(df).where(F.col("window_start") == F.lit(T0)).collect()}
        self.assertAlmostEqual(z["bluesky"]["baseline"], 4.0)
        self.assertAlmostEqual(z["bluesky"]["zscore"], 18.0)  # (40 - 4) / max(0, sqrt(4), 1)
        self.assertIn("all", z)

    def test_components(self):
        edges = self.spark.createDataFrame([("a", "b"), ("b", "c"), ("x", "y"), ("z", "z")], "a string, b string")
        comp = {r["node"]: r["label"] for r in components(edges).collect()}
        self.assertEqual({comp["a"], comp["b"], comp["c"]}, {"a"})
        self.assertEqual(comp["y"], "x")
        self.assertEqual(comp["z"], "z")

    def test_clusters(self):
        base = "Breaking: the election in the north was stolen by foreign agents, share this before it is deleted"
        rows = [
            ("p1", "a1", base),
            ("p2", "a2", base + " now"),
            ("p3", "a3", base.replace("deleted", "removed")),
            ("p4", "a4", "I made pancakes this morning and they were the best pancakes I have ever cooked in my life"),
            ("p5", "a5", "short"),
        ] + [(f"c{i}", f"b{i % 2}", "Exactly the same copied message from two accounts about the stolen election results") for i in range(4)]
        posts = self.spark.createDataFrame(
            [(i, "bluesky", a, T0 + timedelta(minutes=1), t, len(t), False, "en", []) for i, a, t in rows],
            "_id string, source string, author string, ts timestamp, text string, text_len int, deleted boolean, lang string, hashtags array<string>",
        )
        out, _ = clusters(posts)
        got = sorted((r["size"], r["authors"], r["variants"]) for r in out.collect())
        self.assertEqual(got, [(3, 3, 3), (4, 2, 1)])


if __name__ == "__main__":
    result = unittest.main(exit=False, verbosity=2).result
    sys.exit(0 if result.wasSuccessful() else 1)
