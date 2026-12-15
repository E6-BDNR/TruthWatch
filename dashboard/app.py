"""TruthWatch · dashboard de análisis.

    streamlit run app.py

Lee solo resultados (curated, Cassandra y Neo4j) con usuarios de solo lectura. Cada sección es
independiente: si una base no responde, esa sección lo dice y las demás siguen funcionando.
Con TW_SAMPLE=1 usa datos sintéticos (para probar la interfaz sin el clúster) y lo avisa arriba.
"""
import json
import os
from datetime import datetime

import pandas as pd
import streamlit as st

import charts

SAMPLE = os.environ.get("TW_SAMPLE") == "1"
if SAMPLE:
    import sample as data
else:
    import data

st.set_page_config(page_title="TruthWatch", page_icon="🔎", layout="wide")
st.markdown(
    """<style>
    .block-container {padding-top: 2rem; max-width: 1200px}
    [data-testid="stMetricValue"] {font-size: 1.8rem}
    </style>""",
    unsafe_allow_html=True,
)


def cached(fn, *args, ttl=300):
    return st.cache_data(ttl=ttl, show_spinner=False)(fn)(*args)


def section(load, render, what):
    """Carga y dibuja una sección; si la base no responde, lo explica sin romper la página."""
    try:
        result = load()
    except Exception as e:  # noqa: BLE001 - se muestra al usuario
        st.warning(f"No se pudo leer {what}: {type(e).__name__}. El resto del tablero sigue disponible.")
        return
    empty = result is None or (isinstance(result, pd.DataFrame) and result.empty) or (
        isinstance(result, tuple) and all(isinstance(r, pd.DataFrame) and r.empty for r in result))
    if empty:
        st.info(f"Todavía no hay {what}. El análisis se recalcula cada 30 minutos.")
        return
    render(result)


def chart(c):
    st.altair_chart(c, use_container_width=True, theme=None)


MESES = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"]


def fecha(v, hora=True):
    if v is None or pd.isna(v):
        return "—"
    t = pd.Timestamp(v)
    return f"{t.day} {MESES[t.month - 1]}" + (f" {t:%H:%M}" if hora and (t.hour or t.minute) else "")


def table(df, cols, names, fmt=None):
    """Tabla junto a cada gráfica: fechas en español y '—' donde no aplica."""
    view = df[[c for c in cols if c in df.columns]].copy()
    for c in view.columns:
        if pd.api.types.is_datetime64_any_dtype(view[c]) or (view[c].dtype == object and view[c].map(lambda v: isinstance(v, (pd.Timestamp, datetime))).any()):
            view[c] = view[c].map(fecha)
        elif view[c].dtype == object:
            view[c] = view[c].map(lambda v: "—" if v is None or (isinstance(v, float) and pd.isna(v)) else v)
    if "kind" in view.columns and "kind" in names and names["kind"] == "Señal principal":
        view["kind"] = view["kind"].map(lambda k: charts.KIND_NAMES.get(k, k))
    text_cols = {names.get(c, c) for c in view.columns if view[c].dtype == object}
    fmt = {k: v for k, v in (fmt or {}).items() if k not in text_cols}
    st.dataframe(view.rename(columns=names), hide_index=True, use_container_width=True, column_config=fmt)


def as_list(v):
    return ", ".join(map(str, v)) if isinstance(v, (list, tuple)) else ("" if v is None else str(v))


# ------------------------------------------------------------------ Encabezado

st.title("TruthWatch")
st.caption("Observación de actividad informativa en Bluesky, Mastodon, Wikipedia y GDELT para detectar patrones que merezcan revisión humana. "
           "Las cuentas y los editores aparecen con seudónimo.")
if SAMPLE:
    st.error("Datos sintéticos de prueba: TW_SAMPLE=1. Nada de lo que se ve aquí es real.")
try:
    ts = cached(data.generated_at, ttl=60)
    if ts is not None:
        t = pd.Timestamp(ts).tz_convert("America/Mexico_City")
        mes = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"][t.month - 1]
        st.caption(f"Último análisis: {t.day} {mes} {t.year}, {t:%H:%M} (hora del centro de México) · ventana de 7 días")
except Exception:  # noqa: BLE001
    pass

tabs = st.tabs(["Resumen", "Alertas", "Narrativas", "Coordinación", "Wikipedia", "Entre plataformas", "Noticias", "Grafo", "Trazabilidad"])

# ------------------------------------------------------------------ Resumen

with tabs[0]:
    def render_summary(q):
        al = cached(data.insight, "alerts")
        cl = cached(data.insight, "insight_clusters")
        wars = cached(data.insight, "insight_edit_wars")
        c = st.columns(5)
        c[0].metric("Eventos crudos procesados", f"{int(q.raw.sum()):,}")
        c[1].metric("Documentos limpios", f"{int(q.curated.sum()):,}")
        c[2].metric("Grupos coordinados", f"{len(cl):,}")
        c[3].metric("Artículos en disputa", f"{len(wars):,}")
        c[4].metric("Alertas para revisión", f"{len(al):,}")
        chart(charts.quality_bars(q))
        tw = cached(data.volumes)
        spikes = cached(data.insight, "insight_spikes")
        stages = pd.DataFrame({
            "etapa": ["Eventos crudos (raw)", "Documentos limpios (curated)", "Temas por ventana", "Episodios de pico", "Alertas"],
            "registros": [q.raw.sum(), q.curated.sum(), tw["topic_windows"], len(spikes), max(len(al), 1)],
        })
        chart(charts.lifecycle_funnel(stages))
        table(q.assign(source=q.source.map(lambda x: charts.SOURCE_NAMES.get(x, x))), ["source", "raw", "curated", "discarded", "entity_rate"],
              {"source": "Fuente", "raw": "Crudos", "curated": "Limpios", "discarded": "Descartados", "entity_rate": "Ligados a una entidad"},
              {"Ligados a una entidad": st.column_config.NumberColumn(format="percent")})

    section(lambda: cached(data.quality), render_summary, "datos de calidad")

# ------------------------------------------------------------------ Alertas

with tabs[1]:
    st.markdown("Cada alerta combina cuatro señales sobre un **tema** (nunca sobre una persona): pico de actividad, "
                "grupo de publicaciones casi idénticas, disputa en Wikipedia y ausencia de noticias que expliquen el pico.")

    def render_alerts(al):
        chart(charts.alerts_bar(al))
        al = al.sort_values("score", ascending=False)
        table(al, ["topic", "kind", "score", "signals", "day", "peak_z", "cl_authors", "war_article", "r_news_social"],
              {"topic": "Tema", "kind": "Señal principal", "score": "Puntuación", "signals": "Señales", "day": "Día",
               "peak_z": "z máximo", "cl_authors": "Cuentas en el grupo", "war_article": "Artículo en disputa", "r_news_social": "Correlación con noticias"},
              {"Día": st.column_config.DateColumn(format="DD MMM")})
        topic = st.selectbox("Ver la evidencia de un tema", al.topic.unique())
        a = al[al.topic == topic].iloc[0]
        c = st.columns(4)
        c[0].metric("Pico (z)", f"{a.get('peak_z', 0):.1f}")
        c[1].metric("Coordinación", f"{a.get('s_coord', 0):.0%}")
        c[2].metric("Wikipedia", f"{a.get('s_wiki', 0):.0%}")
        c[3].metric("Sin noticias", "Sí" if a.get("s_organic", 0) else "No")
        section(lambda: cached(data.topic_series, topic), lambda s: chart(charts.topic_timeline(s, topic)), f"la serie de {topic}")

    section(lambda: cached(data.alerts), render_alerts, "alertas")

# ------------------------------------------------------------------ Narrativas

with tabs[2]:
    st.markdown("**¿Qué narrativas registran aumentos extraordinarios?** Un episodio de pico son ventanas consecutivas de 15 minutos "
                "con z-score ≥ 4 y al menos 20 eventos, contra las 24 horas anteriores del mismo tema.")

    def render_spikes(sp):
        chart(charts.spikes_bar(sp))
        allsp = sp[sp.source == "all"].sort_values("peak_z", ascending=False).copy()
        allsp["sources_up"] = allsp.sources_up.apply(as_list)
        table(allsp, ["topic", "kind", "start", "windows", "peak_z", "peak_events", "baseline_at_peak", "events", "sources_up"],
              {"topic": "Tema", "kind": "Tipo", "start": "Inicio", "windows": "Ventanas", "peak_z": "z máximo", "peak_events": "Eventos en el pico",
               "baseline_at_peak": "Línea base", "events": "Eventos del episodio", "sources_up": "Fuentes que subieron"},
              {"Inicio": st.column_config.DatetimeColumn(format="DD MMM HH:mm"), "z máximo": st.column_config.NumberColumn(format="%.1f"),
               "Línea base": st.column_config.NumberColumn(format="%.1f")})
        topic = st.selectbox("Ver la serie de un tema", allsp.topic.unique(), key="spike_topic")
        section(lambda: cached(data.topic_series, topic), lambda s: chart(charts.topic_timeline(s, topic)), f"la serie de {topic}")

    section(lambda: cached(data.insight, "insight_spikes"), render_spikes, "picos")

# ------------------------------------------------------------------ Coordinación

with tabs[3]:
    st.markdown("**¿Hay grupos de publicaciones similares en intervalos muy cortos?** MinHash + LSH sobre trigramas de palabras: "
                "posts con similitud de Jaccard ≥ 0.7, de 2 o más cuentas, publicados con menos de 10 minutos de diferencia.")

    def render_clusters(cl):
        chart(charts.clusters_scatter(cl))
        cl = cl.copy()
        cl["hashtags"] = cl.hashtags.apply(lambda h: as_list(["#" + x for x in h]) if isinstance(h, (list, tuple)) else "")
        cl["sources"] = cl.sources.apply(as_list)
        cl["langs"] = cl.langs.apply(as_list)
        table(cl, ["first_seen", "authors", "size", "variants", "span_s", "sources", "langs", "hashtags", "score"],
              {"first_seen": "Primer post", "authors": "Cuentas", "size": "Posts", "variants": "Variantes", "span_s": "Duración (s)",
               "sources": "Fuentes", "langs": "Idiomas", "hashtags": "Hashtags", "score": "Puntuación"},
              {"Primer post": st.column_config.DatetimeColumn(format="DD MMM HH:mm"), "Puntuación": st.column_config.NumberColumn(format="%.2f")})

    section(lambda: cached(data.insight, "insight_clusters", "score", 500), render_clusters, "grupos de casi-duplicados")

    st.subheader("Cuentas que reaparecen")
    st.caption("Seudónimos que participan en dos o más grupos. Reaparecer no prueba coordinación: es una pista para revisar.")
    section(lambda: cached(data.insight, "insight_accounts", "clusters", 100),
            lambda a: table(a.assign(hashtags=a.hashtags.apply(lambda h: as_list(["#" + x for x in h]))),
                            ["account", "clusters", "days", "first_seen", "last_seen", "hashtags"],
                            {"account": "Cuenta (seudónimo)", "clusters": "Grupos", "days": "Días", "first_seen": "Primera vez", "last_seen": "Última vez", "hashtags": "Hashtags"}),
            "cuentas recurrentes")

    st.subheader("Comunidades de cuentas (Neo4j · WCC)")
    section(lambda: cached(data.account_communities, ttl=900),
            lambda c: table(c.assign(sources=c.sources.apply(as_list)), ["community", "accounts", "links", "max_shared", "sources"],
                            {"community": "Comunidad", "accounts": "Cuentas", "links": "Pares similares", "max_shared": "Máx. grupos compartidos", "sources": "Fuentes"}),
            "comunidades del grafo")

# ------------------------------------------------------------------ Wikipedia

with tabs[4]:
    st.markdown("**¿Qué artículos presentan picos de ediciones y reversiones?** Solo ediciones humanas a artículos; "
                "las reversiones se detectan por el comentario de la edición en 12 idiomas.")

    def render_wars(w):
        chart(charts.edit_wars_bar(w))
        table(w, ["wiki", "title", "edits", "reverts", "revert_rate", "anon_rate", "editor_hours", "peak_edits", "peak_hour", "score"],
              {"wiki": "Wiki", "title": "Artículo", "edits": "Ediciones", "reverts": "Reversiones", "revert_rate": "Tasa de reversión",
               "anon_rate": "Anónimas", "editor_hours": "Editores-hora", "peak_edits": "Ediciones en el pico", "peak_hour": "Hora pico", "score": "Puntuación"},
              {"Tasa de reversión": st.column_config.NumberColumn(format="percent"), "Anónimas": st.column_config.NumberColumn(format="percent"),
               "Hora pico": st.column_config.DatetimeColumn(format="DD MMM HH:mm"), "Puntuación": st.column_config.NumberColumn(format="%.2f")})

    section(lambda: cached(data.insight, "insight_edit_wars", "score", 200), render_wars, "artículos en disputa")

# ------------------------------------------------------------------ Entre plataformas

with tabs[5]:
    st.markdown("**¿Coinciden temporalmente las anomalías de las redes y de Wikipedia?** Para cada entidad se correlacionan las series "
                "horarias con desfases de −6 a +6 horas. Las noticias de GDELT sirven de control: si las redes reaccionan después de las "
                "noticias, el pico tiene una explicación orgánica.")

    def render_cross(cx):
        chart(charts.patterns_bar(cx))
        table(cx.sort_values("social_events", ascending=False),
              ["topic", "pattern", "r_social_wiki", "lag_social_wiki", "r_news_social", "lag_news_social", "social_events", "wiki_events", "news_events"],
              {"topic": "Entidad", "pattern": "Patrón", "r_social_wiki": "r redes→wiki", "lag_social_wiki": "Desfase (h)",
               "r_news_social": "r noticias→redes", "lag_news_social": "Desfase (h) ", "social_events": "Eventos en redes",
               "wiki_events": "Ediciones", "news_events": "Noticias"},
              {"r redes→wiki": st.column_config.NumberColumn(format="%.2f"), "r noticias→redes": st.column_config.NumberColumn(format="%.2f")})
        pick = st.selectbox("Ver una entidad", cx.sort_values("social_events", ascending=False).topic.unique())
        qid = cx[cx.topic == pick].iloc[0]["qid"]
        section(lambda: cached(data.entity_hourly, qid), lambda h: chart(charts.entity_overlay(h, pick)), f"la serie de {pick}")

    section(lambda: cached(data.insight, "insight_cross"), render_cross, "correlaciones entre plataformas")

# ------------------------------------------------------------------ Noticias

with tabs[6]:
    st.markdown("**¿Cómo cambia la cobertura?** Tono promedio de las noticias por país (GDELT), ponderado por el número de menciones.")
    section(lambda: cached(data.insight, "insight_news_trend"),
            lambda t: (chart(charts.tone_slope_bar(t)),
                       table(t.sort_values("tone_slope"), ["place_country", "continent", "events", "tone", "tone_slope", "material_conflict"],
                             {"place_country": "País", "continent": "Continente", "events": "Eventos", "tone": "Tono promedio",
                              "tone_slope": "Cambio diario", "material_conflict": "Conflicto material"},
                             {"Tono promedio": st.column_config.NumberColumn(format="%.2f"), "Cambio diario": st.column_config.NumberColumn(format="%+.2f"),
                              "Conflicto material": st.column_config.NumberColumn(format="percent")})),
            "tendencias de tono")
    st.subheader("Medios que más entidades cubren (Neo4j)")
    section(lambda: cached(data.media_coverage, ttl=900),
            lambda m: table(m, ["domain", "entities", "events", "tone"], {"domain": "Medio", "entities": "Entidades", "events": "Eventos", "tone": "Tono"},
                            {"Tono": st.column_config.NumberColumn(format="%.2f")}),
            "cobertura de medios")

# ------------------------------------------------------------------ Grafo

with tabs[7]:
    st.markdown("**Centralidad y comunidades de hashtags** (Neo4j Graph Data Science). PageRank mide qué hashtags conectan más "
                "conversaciones; Louvain agrupa los que se usan juntos, cada comunidad es una narrativa.")

    def render_graph(res):
        pr, comm = res
        if not pr.empty:
            chart(charts.ranking_bar(pr.assign(hashtag="#" + pr.hashtag), "hashtag", "score", "Hashtags más centrales",
                                     "PageRank ponderado por co-ocurrencias (aristas con 3 o más posts)", "PageRank"))
        if not comm.empty:
            table(comm.assign(sample=comm["sample"].apply(lambda t: as_list(["#" + x for x in t]))), ["community", "size", "sample"],
                  {"community": "Comunidad", "size": "Hashtags", "sample": "Ejemplos"})

    section(lambda: cached(data.hashtag_centrality, ttl=900), render_graph, "el grafo de hashtags")
    section(lambda: cached(data.graph_size, ttl=900),
            lambda g: st.caption("Tamaño del grafo: " + " · ".join(f"{r.label}: {int(r.n):,}" for r in g.itertuples())), "el tamaño del grafo")

# ------------------------------------------------------------------ Trazabilidad

with tabs[8]:
    st.markdown("**Del evento crudo a la información estratégica.** Un evento real seguido por todas las capas. En la etapa cruda, "
                "las cuentas aparecen con el mismo seudónimo que en curated y los comentarios se omiten.")
    CHAINS = {"post": "Post de una red social → alerta", "wiki": "Edición de Wikipedia → artículo en disputa", "news": "Noticia de GDELT → tono del país"}

    def render_lineage(lin):
        for chain, title in CHAINS.items():
            steps = lin[lin.chain == chain].sort_values("stage")
            if steps.empty:
                continue
            st.subheader(title)
            cols = st.columns(len(steps))
            for col, step in zip(cols, steps.itertuples()):
                with col:
                    st.markdown(f"**{step.stage.split('-', 1)[1].replace('_', ' ')}**  \n`{step.location}`")
                    st.json(json.loads(step.doc), expanded=1)

    section(lambda: cached(data.lineage), render_lineage, "cadenas de trazabilidad")
