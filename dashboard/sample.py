"""Datos SINTÉTICOS con la misma forma que data.py, para probar la interfaz y el reporte sin el
clúster (TW_SAMPLE=1). Nada de esto es real; el dashboard lo avisa en rojo arriba de todo."""
import json
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

rng = np.random.default_rng(7)
NOW = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
TOPICS = ["Ukraine", "#election", "NATO", "#climate", "Gaza Strip", "#bitcoin", "OpenAI", "#football", "Venezuela", "#ai"]


def generated_at():
    return NOW


def quality():
    df = pd.DataFrame({"source": ["bluesky", "wikimedia", "mastodon", "gdelt"], "raw": [21_400_000, 16_800_000, 410_000, 690_000]})
    df["curated"] = (df.raw * [0.93, 0.71, 0.62, 0.99]).astype(int)
    df["discarded"] = df.raw - df.curated
    df["with_entities"] = (df.curated * [0.12, 0.04, 0.09, 0.81]).astype(int)
    df["entity_rate"] = df.with_entities / df.curated
    return df


def volumes():
    return {"posts": 19_000_000, "edits": 12_000_000, "news": 680_000, "topic_windows": 2_400_000, "article_hours": 900_000, "clusters": 3_100}


def _spikes():
    rows = []
    for i, t in enumerate(TOPICS):
        start = NOW - timedelta(hours=int(rng.integers(2, 150)))
        rows.append({"topic": t, "source": "all", "kind": "hashtag" if t.startswith("#") else "entity", "qid": None, "start": start,
                     "end": start + timedelta(minutes=45), "windows": int(rng.integers(1, 8)), "peak_z": float(30 - 2.5 * i + rng.normal()),
                     "peak_at": start, "peak_events": int(rng.integers(80, 900)), "baseline_at_peak": float(rng.uniform(5, 40)),
                     "events": int(rng.integers(200, 3000)), "peak_authors": int(rng.integers(40, 500)),
                     "sources_up": list(rng.choice(["bluesky", "wikimedia", "mastodon", "gdelt"], size=int(rng.integers(1, 4)), replace=False))})
    return pd.DataFrame(rows)


def _clusters():
    n = 120
    return pd.DataFrame({
        "_id": [f"c{i}" for i in range(n)], "authors": rng.integers(2, 200, n), "size": rng.integers(3, 400, n), "variants": rng.integers(1, 6, n),
        "span_s": rng.integers(30, 3600, n), "first_seen": [NOW - timedelta(hours=int(h)) for h in rng.integers(1, 160, n)],
        "sources": [["bluesky"]] * n, "langs": [["en"]] * n, "hashtags": [[t.strip("#").lower()] for t in rng.choice(TOPICS, n)],
        "score": rng.uniform(0.5, 9, n),
    }).assign(exact_copy=lambda d: d.variants == 1)


def insight(name, sort=None, limit=0, query=None):
    if name == "insight_spikes":
        return _spikes()
    if name == "insight_clusters":
        return _clusters()
    if name == "insight_accounts":
        return pd.DataFrame({"account": [f"{i:020x}" for i in range(12)], "clusters": rng.integers(2, 9, 12), "days": rng.integers(1, 7, 12),
                             "first_seen": NOW - timedelta(days=5), "last_seen": NOW, "hashtags": [["election"]] * 12})
    if name == "insight_edit_wars":
        titles = ["Ukraine", "2026 election", "NATO", "Climate change", "Bitcoin", "Gaza Strip", "Venezuela", "OpenAI"]
        e = rng.integers(20, 300, len(titles))
        r = (e * rng.uniform(0.05, 0.4, len(titles))).astype(int)
        return pd.DataFrame({"wiki": "enwiki", "title": titles, "edits": e, "reverts": r, "revert_rate": r / e, "anon_rate": rng.uniform(0, 0.5, len(titles)),
                             "editor_hours": rng.integers(5, 80, len(titles)), "peak_edits": rng.integers(5, 60, len(titles)),
                             "peak_hour": NOW - timedelta(hours=10), "score": r * (r / e) * np.log2(1 + rng.integers(5, 80, len(titles)))})
    if name == "insight_cross":
        pats = ["Noticia → redes", "Redes → Wikipedia", "Simultáneo", "Sin relación clara", "Wikipedia → redes"]
        return pd.DataFrame({"qid": [f"Q{i}" for i in range(40)], "topic": [f"Entidad {i}" for i in range(40)], "pattern": rng.choice(pats, 40, p=[.35, .2, .15, .25, .05]),
                             "r_social_wiki": rng.uniform(-0.2, 0.95, 40), "lag_social_wiki": rng.integers(-6, 7, 40), "r_news_social": rng.uniform(-0.2, 0.9, 40),
                             "lag_news_social": rng.integers(-6, 7, 40), "social_events": rng.integers(100, 9000, 40), "wiki_events": rng.integers(10, 900, 40),
                             "news_events": rng.integers(0, 3000, 40)})
    if name == "insight_news_trend":
        countries = ["Ucrania", "Rusia", "Israel", "Estados Unidos", "China", "México", "Venezuela", "Irán", "Francia", "India", "Brasil", "Sudán", "Siria", "Taiwán"]
        return pd.DataFrame({"place_country": countries, "continent": "—", "events": rng.integers(300, 9000, len(countries)),
                             "tone": rng.uniform(-6, 1, len(countries)), "tone_slope": rng.normal(0, 0.4, len(countries)),
                             "material_conflict": rng.uniform(0, 0.5, len(countries))})
    if name == "alerts":
        return alerts()
    return pd.DataFrame()


def alerts(days=7):
    kinds = ["coordinacion", "wikipedia", "pico_sin_noticias", "pico"]
    rows = []
    for i, t in enumerate(TOPICS[:8]):
        rows.append({"day": pd.Timestamp(NOW.date()) - pd.Timedelta(days=i % 3), "topic": t, "kind": kinds[i % 4], "score": 0.9 - 0.07 * i,
                     "signals": 4 - i % 3, "peak_z": 25 - 2 * i, "cl_authors": 120 - 10 * i, "war_article": "enwiki:Ukraine" if i % 2 else None,
                     "r_news_social": 0.1 * i, "s_peak": 1.0, "s_coord": 0.8 - 0.1 * i, "s_wiki": 0.5 if i % 2 else 0.0, "s_organic": float(i % 2)})
    return pd.DataFrame(rows)


def topic_series(topic, days=3, source="all"):
    w = pd.date_range(NOW - timedelta(days=days), NOW, freq="15min")
    ev = rng.poisson(20, len(w)).astype(float)
    ev[-40:-30] += np.linspace(50, 400, 10)
    base = pd.Series(ev).rolling(96, min_periods=1).mean().shift(1).fillna(ev[0])
    std = pd.Series(ev).rolling(96, min_periods=1).std().shift(1).fillna(1).clip(lower=1)
    return pd.DataFrame({"window_start": w, "source": source, "events": ev, "baseline": base, "zscore": (ev - base) / std})


def entity_hourly(qid):
    h = pd.date_range(NOW - timedelta(days=3), NOW, freq="h")
    wave = 50 + 40 * np.sin(np.arange(len(h)) / 4)
    return pd.concat([pd.DataFrame({"grupo": g, "hour": h, "events": np.roll(wave * k, s) + rng.poisson(5, len(h))})
                      for g, k, s in (("Redes sociales", 10, 0), ("Wikipedia", 1, 2), ("Noticias", 3, -1))])


def lineage():
    def j(d):
        return json.dumps(d, ensure_ascii=False)
    return pd.DataFrame([
        {"_id": "post|1-raw", "chain": "post", "stage": "1-raw", "location": "raw.bluesky", "doc": j({"_id": "seudonimo:ab12/3kx/001", "data": {"kind": "commit", "commit": {"record": {"text": "(texto sintético)"}}}})},
        {"_id": "post|2-curated", "chain": "post", "stage": "2-curated", "location": "curated.posts", "doc": j({"author": "ab12", "hashtags": ["ukraine"], "entities": ["Q212"]})},
        {"_id": "post|3-topic_window", "chain": "post", "stage": "3-topic_window", "location": "curated.topic_windows", "doc": j({"topic": "Ukraine", "events": 310})},
        {"_id": "post|4-metric", "chain": "post", "stage": "4-metric", "location": "cassandra.metrics_by_topic", "doc": j({"zscore": 24.1})},
        {"_id": "post|5-alert", "chain": "post", "stage": "5-alert", "location": "cassandra.alerts_by_day", "doc": j({"kind": "coordinacion", "score": 0.82})},
    ])


def hashtag_centrality(min_n=3, top=25):
    tags = ["ukraine", "election", "nato", "climate", "gaza", "bitcoin", "ai", "football", "news", "breaking"]
    pr = pd.DataFrame({"hashtag": tags, "score": sorted(rng.uniform(1, 30, len(tags)), reverse=True)})
    comm = pd.DataFrame({"community": [1, 2, 3], "size": [40, 22, 9], "sample": [tags[:4], tags[4:7], tags[7:]]})
    return pr, comm


def account_communities(top=15):
    return pd.DataFrame({"community": [1, 2], "accounts": [48, 12], "links": [300, 40], "max_shared": [6, 2], "sources": [["bluesky"], ["bluesky", "mastodon"]]})


def media_coverage(top=20):
    return pd.DataFrame({"domain": [f"medio{i}.example" for i in range(10)], "entities": rng.integers(5, 80, 10), "events": rng.integers(50, 900, 10), "tone": rng.uniform(-5, 1, 10)})


def graph_size():
    return pd.DataFrame({"label": ["Account", "Hashtag", "Article", "Editor", "Entity", "Domain"], "n": [900_000, 300_000, 120_000, 60_000, 847, 9_000]})


def article_series(wiki, title):
    return pd.DataFrame()
