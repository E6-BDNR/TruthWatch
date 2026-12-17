"""Job 3: curated -> grafo de relaciones en Neo4j.

    spark-submit /jobs/graph.py

Nodos: Account, Hashtag, Entity, Editor, Article, Domain (todas las personas con seudónimo).

    (:Account)-[:USED {n}]->(:Hashtag)            hashtags que usa cada cuenta
    (:Hashtag)-[:CO_OCCURS {n}]->(:Hashtag)       hashtags que aparecen en el mismo post
    (:Account)-[:MENTIONS {n}]->(:Entity)         entidades de las que habla cada cuenta
    (:Hashtag)-[:REFERS_TO]->(:Entity)            el hashtag es un nombre de la entidad
    (:Editor)-[:EDITED {n, reverts}]->(:Article)  ediciones humanas en artículos
    (:Article)-[:ABOUT]->(:Entity)                el artículo es sobre la entidad
    (:Domain)-[:COVERS {n, tone}]->(:Entity)      cobertura de un medio (GDELT)
    (:Account)-[:SIMILAR {clusters}]->(:Account)  publicaron casi el mismo texto (grupos de transform)

Los conteos se suman por corrida, y cada documento se procesa una sola vez gracias al estado
incremental. SIMILAR guarda el conjunto de grupos, así que repetirlo no cambia nada.
"""
from datetime import timedelta

from pyspark.sql import functions as F, types as T

from common import default_start, get_state, key, read_window, set_state, sfw, spark_session, static, windows, write_neo4j
from transform import EDITS, NEWS, POSTS

SCRIPT = ";".join(
    f"CREATE CONSTRAINT {label.lower()}_{prop} IF NOT EXISTS FOR (n:{label}) REQUIRE n.{prop} IS UNIQUE"
    for label, prop in [("Account", "id"), ("Hashtag", "name"), ("Entity", "qid"), ("Editor", "id"), ("Article", "key"), ("Domain", "name")]
)
CLUSTERS = T.StructType([T.StructField(n, t) for n, t in [
    ("_id", T.StringType()), ("first_seen", T.TimestampType()), ("members", T.ArrayType(T.StringType())),
    ("sources", T.ArrayType(T.StringType())),
]])
MAX_TAGS = 10  # un post con 30 hashtags genera 435 pares: es spam, no co-ocurrencia


def human_edits(edits):
    """Ediciones humanas en artículos."""
    return edits.where("namespace = 0 AND NOT bot AND type IN ('edit', 'new')").withColumn("akey", F.concat_ws("|", "wiki", "title"))


def edited_by(human):
    """Editor -> artículo. Si Wikipedia suprimió el usuario no hay Editor: un id comodín uniría artículos sin relación."""
    return human.where("editor IS NOT NULL").groupBy("editor", "akey", "wiki", "title").agg(
        F.count("*").alias("n"), F.sum(F.col("is_revert").cast("int")).alias("reverts"), F.max(F.col("anon").cast("int")).alias("anon")
    )


def load(spark, start, end):
    posts = sfw(spark, read_window(spark, "curated", "posts", "received_at", start, end, POSTS).where("NOT deleted")).cache()
    edits = read_window(spark, "curated", "edits", "received_at", start, end, EDITS)
    news = read_window(spark, "curated", "news", "received_at", start, end, NEWS)
    entities = static(spark, "entities.csv")
    labels = entities.groupBy("qid").agg(F.first("label").alias("label"), F.first("kind").alias("kind"))

    def entity_edges(df, query):
        write_neo4j(df.join(F.broadcast(labels), "qid"), query)

    # Cuentas y hashtags
    used = posts.select("source", "author", F.explode("hashtags").alias("tag")).groupBy("source", "author", "tag").count()
    write_neo4j(used, """
        MERGE (a:Account {id: event.author}) ON CREATE SET a.source = event.source
        MERGE (h:Hashtag {name: event.tag})
        MERGE (a)-[r:USED]->(h) SET r.n = coalesce(r.n, 0) + event.count""", SCRIPT)

    tags = posts.where(F.size("hashtags").between(2, MAX_TAGS)).select("_id", F.explode("hashtags").alias("t"))
    co = (
        tags.alias("x").join(tags.alias("y"), "_id").where("x.t < y.t")
        .groupBy(F.col("x.t").alias("a"), F.col("y.t").alias("b")).count()
    )
    write_neo4j(co, """
        MERGE (a:Hashtag {name: event.a}) MERGE (b:Hashtag {name: event.b})
        MERGE (a)-[r:CO_OCCURS]->(b) SET r.n = coalesce(r.n, 0) + event.count""")

    mentions = posts.select("source", "author", F.explode("entities").alias("qid")).groupBy("source", "author", "qid").count()
    entity_edges(mentions, """
        MERGE (a:Account {id: event.author}) ON CREATE SET a.source = event.source
        MERGE (e:Entity {qid: event.qid}) SET e.label = event.label, e.kind = event.kind
        MERGE (a)-[r:MENTIONS]->(e) SET r.n = coalesce(r.n, 0) + event.count""")

    aliases = entities.select(key(F.col("alias")).alias("tag"), "qid").where(F.length("tag") >= 4).distinct()
    refers = used.select("tag").distinct().join(F.broadcast(aliases), "tag")
    entity_edges(refers, """
        MERGE (h:Hashtag {name: event.tag})
        MERGE (e:Entity {qid: event.qid}) SET e.label = event.label, e.kind = event.kind
        MERGE (h)-[:REFERS_TO]->(e)""")

    # Wikipedia: solo ediciones humanas en artículos
    human = human_edits(edits)
    write_neo4j(edited_by(human), """
        MERGE (u:Editor {id: event.editor}) SET u.anon = event.anon = 1
        MERGE (p:Article {key: event.akey}) ON CREATE SET p.wiki = event.wiki, p.title = event.title
        MERGE (u)-[r:EDITED]->(p) SET r.n = coalesce(r.n, 0) + event.n, r.reverts = coalesce(r.reverts, 0) + event.reverts""")
    about = human.select("akey", "wiki", "title", F.explode("entities").alias("qid")).distinct()
    entity_edges(about, """
        MERGE (p:Article {key: event.akey}) ON CREATE SET p.wiki = event.wiki, p.title = event.title
        MERGE (e:Entity {qid: event.qid}) SET e.label = event.label, e.kind = event.kind
        MERGE (p)-[:ABOUT]->(e)""")

    # GDELT: qué medios cubren qué entidades y con qué tono
    covers = (
        news.where("domain IS NOT NULL").select("domain", "avg_tone", F.explode("entities").alias("qid"))
        .groupBy("domain", "qid").agg(F.count("*").alias("n"), F.sum("avg_tone").alias("tone"))
    )
    entity_edges(covers, """
        MERGE (d:Domain {name: event.domain})
        MERGE (e:Entity {qid: event.qid}) SET e.label = event.label, e.kind = event.kind
        MERGE (d)-[r:COVERS]->(e) SET r.n = coalesce(r.n, 0) + event.n, r.tone = coalesce(r.tone, 0) + event.tone""")

    posts.unpersist()


def similar(spark, start, end):
    """Cuentas que publicaron casi lo mismo. Incluye los grupos recalculados del último día."""
    cl = read_window(spark, "curated", "clusters", "first_seen", start - timedelta(days=1), end, CLUSTERS)
    m = cl.select("_id", F.explode("members").alias("m"))
    similar = m.alias("x").join(m.alias("y"), "_id").where("x.m < y.m").select(
        F.col("x.m").alias("a"), F.col("y.m").alias("b"), F.col("_id").alias("cluster")
    )
    write_neo4j(similar, """
        MERGE (a:Account {id: event.a}) MERGE (b:Account {id: event.b})
        MERGE (a)-[r:SIMILAR]->(b)
        SET r.clusters = CASE WHEN event.cluster IN coalesce(r.clusters, []) THEN r.clusters
                              ELSE coalesce(r.clusters, []) + event.cluster END,
            r.n = size(r.clusters)""")


def run(spark):
    start = get_state(spark, "graph", default_start())
    end = get_state(spark, "transform", start)  # el grafo usa los grupos que calcula transform
    if end <= start:
        print("[graph] nada nuevo")
        return
    for a, b in windows(start, end, timedelta(hours=6)):
        load(spark, a, b)
        set_state(spark, "graph", b)
        print(f"[graph] {a:%m-%d %H:%M} – {b:%m-%d %H:%M} cargado en Neo4j", flush=True)
    similar(spark, start, end)


if __name__ == "__main__":
    run(spark_session("graph"))
