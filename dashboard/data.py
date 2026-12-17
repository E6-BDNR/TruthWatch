"""Acceso a datos del dashboard y del reporte. Todo es de solo lectura:

- MongoDB con el usuario `analyst` (solo lectura en curated): insights, calidad y trazabilidad.
- Cassandra con `web_reader` (solo SELECT): series de métricas y alertas, con consistencia ONE
  para seguir respondiendo aunque caigan dos nodos (AP).
- Neo4j: algoritmos de Graph Data Science sobre el grafo que carga graph.py.
"""
import json
import os
from datetime import date, datetime, timedelta, timezone
from functools import cache
from urllib.parse import quote_plus

import pandas as pd

env = os.environ


# ------------------------------------------------------------------ Conexiones

@cache
def mongo():
    from pymongo import MongoClient

    uri = f"mongodb://analyst:{quote_plus(env['MONGO_ANALYST_PASSWORD'])}@{env.get('MONGO_HOST', 'mongo-router')}:27017/?authSource=admin"
    return MongoClient(uri, serverSelectionTimeoutMS=5000, tz_aware=True).curated


@cache
def cassandra():
    from cassandra import ConsistencyLevel
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
    from cassandra.query import dict_factory

    profile = ExecutionProfile(consistency_level=ConsistencyLevel.ONE, row_factory=dict_factory, request_timeout=15)
    hosts = env.get("CASSANDRA_HOSTS", "cassandra-1,cassandra-2,cassandra-3").split(",")
    cluster = Cluster(hosts, auth_provider=PlainTextAuthProvider("web_reader", env["CASSANDRA_WEB_PASSWORD"]),
                      execution_profiles={EXEC_PROFILE_DEFAULT: profile}, protocol_version=5)
    return cluster.connect("truthwatch")


@cache
def neo4j():
    from neo4j import GraphDatabase

    return GraphDatabase.driver(env.get("NEO4J_URI", "bolt://neo4j:7687"), auth=("neo4j", env["NEO4J_PASSWORD"]))


def last_days(n=7):
    today = datetime.now(timezone.utc).date()
    return [today - timedelta(days=i) for i in range(n)]


# ------------------------------------------------------------------ MongoDB · curated

def insight(name, sort=None, limit=0, query=None):
    cur = mongo()[name].find(query or {}, {"generated_at": 0})
    if sort:
        cur = cur.sort(sort, -1)
    if limit:
        cur = cur.limit(limit)
    return pd.DataFrame(list(cur))


def generated_at():
    doc = mongo().alerts.find_one({}, {"generated_at": 1}) or mongo().insight_spikes.find_one({}, {"generated_at": 1})
    return doc["generated_at"] if doc else None


def quality():
    rows = mongo().quality.aggregate([{"$group": {
        "_id": "$source", "raw": {"$sum": "$raw"}, "curated": {"$sum": "$curated"},
        "discarded": {"$sum": "$discarded"}, "with_entities": {"$sum": "$with_entities"},
        "from": {"$min": "$window_start"}, "to": {"$max": "$window_end"},
    }}])
    df = pd.DataFrame(list(rows)).rename(columns={"_id": "source"})
    if not df.empty:
        df["entity_rate"] = df.with_entities / df.curated.where(df.curated > 0)
    return df


def volumes():
    """Documentos actuales en cada colección de curated (estimación rápida de MongoDB)."""
    db = mongo()
    return {c: db[c].estimated_document_count() for c in ("posts", "edits", "news", "topic_windows", "article_hours", "clusters")}


def lineage():
    return pd.DataFrame(list(mongo().lineage.find({}, {"generated_at": 0}).sort("_id", 1)))


def entity_hourly(qid):
    """Serie horaria por grupo de fuentes de una entidad, desde topic_windows."""
    since = datetime.now(timezone.utc) - timedelta(days=7)
    rows = mongo().topic_windows.aggregate([
        {"$match": {"qid": qid, "window_start": {"$gte": since}}},
        {"$group": {"_id": {"source": "$source", "hour": {"$dateTrunc": {"date": "$window_start", "unit": "hour"}}}, "events": {"$sum": "$events"}}},
    ])
    df = pd.DataFrame([{"source": r["_id"]["source"], "hour": r["_id"]["hour"], "events": r["events"]} for r in rows])
    if df.empty:
        return df
    group = {"bluesky": "Redes sociales", "mastodon": "Redes sociales", "wikimedia": "Wikipedia", "gdelt": "Noticias"}
    df["grupo"] = df.source.map(group)
    return df.groupby(["grupo", "hour"], as_index=False).events.sum()


# ------------------------------------------------------------------ Cassandra

def topic_series(topic, days=3, source="all"):
    q = cassandra().prepare("SELECT window_start, source, events, baseline, zscore FROM metrics_by_topic WHERE topic = ? AND day = ?")
    rows = [r for d in last_days(days) for r in cassandra().execute(q, (topic, d)) if r["source"] == source]
    return pd.DataFrame(rows).sort_values("window_start") if rows else pd.DataFrame(columns=["window_start", "source", "events", "baseline", "zscore"])


def alerts(days=7):
    q = cassandra().prepare("SELECT * FROM alerts_by_day WHERE day = ?")
    rows = [r for d in last_days(days) for r in cassandra().execute(q, (d,))]
    df = pd.DataFrame(rows)
    if df.empty:
        return df
    df["day"] = pd.to_datetime(df.day.astype(str))
    df["alert_id"] = df.alert_id.astype(str)  # UUID de Cassandra: las gráficas solo serializan texto
    ev = df.evidence.apply(json.loads).apply(pd.Series)
    return pd.concat([df.drop(columns="evidence"), ev], axis=1)


def article_series(wiki, title):
    rows = cassandra().execute("SELECT * FROM edits_by_article WHERE wiki = %s AND title = %s", (wiki, title))
    return pd.DataFrame(list(rows))


# ------------------------------------------------------------------ Neo4j · Graph Data Science

def _run(query, **params):
    with neo4j().session() as s:
        return pd.DataFrame([r.data() for r in s.run(query, **params)])


def _project(name, match_query, **params):
    """Proyecta un grafo en memoria de GDS; si ya existía de una corrida anterior, lo reemplaza."""
    _run("CALL gds.graph.drop($name, false) YIELD graphName RETURN graphName", name=name)
    return _run(match_query, name=name, **params)


def _projected(g):
    return not g.empty and bool(g.iloc[0].get("nodes"))


def hashtag_centrality(min_n=3, top=25):
    """PageRank y comunidades (Louvain) sobre la co-ocurrencia de hashtags.

    Un hashtag con PageRank alto conecta muchas conversaciones; una comunidad de Louvain es un
    conjunto de hashtags que se usan juntos: una narrativa."""
    g = _project("tw_tags", """
        MATCH (a:Hashtag)-[r:CO_OCCURS]->(b:Hashtag) WHERE r.n >= $min_n
        WITH gds.graph.project($name, a, b, {relationshipType: 'CO_OCCURS', relationshipProperties: r {.n}},
                               {undirectedRelationshipTypes: ['CO_OCCURS']}) AS g
        RETURN g.nodeCount AS nodes, g.relationshipCount AS rels""", min_n=min_n)
    if not _projected(g):
        return pd.DataFrame(), pd.DataFrame()
    pr = _run("""
        CALL gds.pageRank.stream('tw_tags', {relationshipWeightProperty: 'n'}) YIELD nodeId, score
        RETURN gds.util.asNode(nodeId).name AS hashtag, score ORDER BY score DESC LIMIT $top""", top=top)
    comm = _run("""
        CALL gds.louvain.stream('tw_tags', {relationshipWeightProperty: 'n'}) YIELD nodeId, communityId
        WITH communityId, collect(gds.util.asNode(nodeId).name) AS tags
        WHERE size(tags) >= 3
        RETURN communityId AS community, size(tags) AS size, tags[0..12] AS sample ORDER BY size DESC LIMIT 15""")
    _run("CALL gds.graph.drop('tw_tags', false) YIELD graphName RETURN graphName")
    return pr, comm


def account_communities(top=15):
    """Componentes de cuentas que publicaron casi lo mismo (SIMILAR) y cuántos grupos comparten."""
    g = _project("tw_similar", """
        MATCH (a:Account)-[r:SIMILAR]->(b:Account)
        WITH gds.graph.project($name, a, b, {relationshipType: 'SIMILAR', relationshipProperties: r {.n}},
                               {undirectedRelationshipTypes: ['SIMILAR']}) AS g
        RETURN g.nodeCount AS nodes, g.relationshipCount AS rels""")
    if not _projected(g):
        return pd.DataFrame()
    comm = _run("""
        CALL gds.wcc.stream('tw_similar') YIELD nodeId, componentId
        WITH componentId, collect(gds.util.asNode(nodeId)) AS accounts
        WHERE size(accounts) >= 3
        CALL {
            WITH accounts
            UNWIND accounts AS a
            MATCH (a)-[r:SIMILAR]->(b) WHERE b IN accounts
            RETURN count(r) AS links, max(r.n) AS max_shared
        }
        RETURN componentId AS community, size(accounts) AS accounts, links, max_shared,
               apoc.coll.toSet([a IN accounts | a.source]) AS sources
        ORDER BY accounts DESC LIMIT $top""", top=top)
    _run("CALL gds.graph.drop('tw_similar', false) YIELD graphName RETURN graphName")
    return comm


def media_coverage(top=20):
    """Medios (dominios de GDELT) que cubren más entidades y con qué tono promedio."""
    return _run("""
        MATCH (d:Domain)-[r:COVERS]->(e:Entity)
        WITH d, count(e) AS entities, sum(r.n) AS events, sum(r.tone) / sum(r.n) AS tone
        RETURN d.name AS domain, entities, events, tone ORDER BY entities DESC LIMIT $top""", top=top)


def graph_size():
    return _run("MATCH (n) RETURN labels(n)[0] AS label, count(*) AS n ORDER BY n DESC")
