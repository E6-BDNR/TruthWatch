"""TruthWatch · dashboard de análisis.

    streamlit run app.py

Lee solo resultados (curated, Cassandra y Neo4j) con usuarios de solo lectura. Cada sección es
independiente: si una base no responde, esa sección lo dice y las demás siguen funcionando.
Con TW_SAMPLE=1 usa datos sintéticos (para probar la interfaz sin el clúster) y lo avisa arriba.
"""
import html
import json
import os
from datetime import datetime

import altair as alt
import pandas as pd
import streamlit as st

import charts

SAMPLE = os.environ.get("TW_SAMPLE") == "1"
if SAMPLE:
    import sample as data
else:
    import data

st.set_page_config(page_title="TruthWatch", page_icon="🔎", layout="wide")
charts.set_mode("dark")

st.markdown(
    """<style>
    :root {
        --tw-bg: #14110e; --tw-card: #1f1a15; --tw-line: #2e2720; --tw-line-2: #3d342a;
        --tw-ink: #ece3d0; --tw-ink-2: #b3a68f; --tw-ink-3: #857a68; --tw-accent: #d9a441;
        --tw-font: system-ui, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", sans-serif;
    }
    html, body, [data-testid="stAppViewContainer"], .stMarkdown, button, input, textarea, select {font-family: var(--tw-font)}
    [data-testid="stAppViewContainer"] {background: var(--tw-bg)}
    [data-testid="stHeader"] {background: transparent; height: 0}
    [data-testid="stToolbar"], [data-testid="stDecoration"] {display: none}
    .block-container {padding: 1.8rem 2.2rem 3rem; max-width: 1400px}

    /* Encabezado */
    .tw-top {display: flex; align-items: flex-end; justify-content: space-between; gap: 1.5rem; flex-wrap: wrap;
             padding-bottom: 1rem; margin-bottom: .6rem; border-bottom: 1px solid var(--tw-line)}
    .tw-brand {display: flex; align-items: center; gap: .55rem; font-size: 1.3rem; font-weight: 700; color: var(--tw-ink); letter-spacing: -.01em}
    .tw-sub {color: var(--tw-ink-2); font-size: .9rem; margin: .35rem 0 0; line-height: 1.5; max-width: 760px}
    .tw-meta {color: var(--tw-ink-3); font-size: .8rem; line-height: 1.5; text-align: right}
    .tw-meta b {color: var(--tw-ink-2); font-weight: 500}
    .tw-dot {display: inline-block; width: 7px; height: 7px; margin-right: .4rem; border-radius: 50%; background: #0aac23; vertical-align: 1px}

    /* Pestañas */
    .stTabs [data-baseweb="tab-list"] {gap: 1.4rem; border-bottom: 1px solid var(--tw-line)}
    .stTabs [data-baseweb="tab"] {height: 42px; padding: 0; color: var(--tw-ink-3); background: transparent}
    .stTabs [data-baseweb="tab"] p {font-size: .9rem; font-weight: 500}
    .stTabs [data-baseweb="tab"]:hover {color: var(--tw-ink)}
    .stTabs [aria-selected="true"] {color: var(--tw-ink) !important}
    .stTabs [data-baseweb="tab-highlight"] {background: var(--tw-accent); height: 2px}
    .stTabs [data-baseweb="tab-border"] {display: none}
    .stTabs [data-baseweb="tab-panel"] {padding-top: 1.4rem}

    /* Papel: post-its y fichas comparten color, sombra y chincheta */
    :root {--tw-paper: #ece3c9; --tw-paper-ink: #1d1d1f; --tw-paper-ink-2: #5c5243; --tw-thread: #eb6263}

    /* Cifras clave: post-its pegados en fila, con una inclinación mínima */
    .tw-kpis {display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 1.1rem; margin: .6rem 0 1.4rem}
    .tw-kpi {position: relative; padding: 1rem 1rem .85rem; background: var(--tw-paper); border-radius: 2px;
             box-shadow: 0 6px 14px -6px rgba(0,0,0,.65); transform: rotate(-.8deg)}
    .tw-kpi:nth-child(2n) {transform: rotate(.7deg)}
    .tw-kpi:nth-child(3n) {transform: rotate(-.3deg)}
    .tw-pin {position: absolute; top: -5px; left: 50%; width: 11px; height: 11px; margin-left: -5px; border-radius: 50%;
             background: var(--tw-thread); box-shadow: 0 2px 3px rgba(0,0,0,.5)}
    .tw-kpi-label {color: var(--tw-paper-ink-2); font-size: .8rem; font-weight: 500; line-height: 1.3; margin-bottom: .3rem}
    .tw-kpi-value {color: var(--tw-paper-ink); font-size: 1.6rem; font-weight: 700; letter-spacing: -.02em; line-height: 1.1; font-variant-numeric: tabular-nums}

    /* Inicio */
    .tw-lead {color: var(--tw-ink-2); font-size: 1rem; line-height: 1.65; max-width: 760px; margin: 0 0 .5rem}
    .tw-lead-2 {color: var(--tw-ink-3); font-size: .9rem; margin-bottom: 1.2rem}
    .tw-h {color: var(--tw-ink); font-size: 1.05rem; font-weight: 600; margin: 1.8rem 0 .8rem}
    /* Cómo funciona: fichas de papel unidas por un hilo rojo */
    .tw-flow {position: relative; display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 1.2rem}
    .tw-flow::before {content: ""; position: absolute; top: 4px; left: 8%; right: 8%; height: 2px; background: var(--tw-thread); opacity: .75}
    .tw-flow-step {position: relative; padding: .9rem .9rem .8rem; background: var(--tw-paper); border-radius: 2px;
                   box-shadow: 0 6px 14px -6px rgba(0,0,0,.65); transform: rotate(.5deg)}
    .tw-flow-step:nth-child(2n) {transform: rotate(-.6deg)}
    .tw-flow-step::before {content: ""; position: absolute; top: -1px; left: 50%; width: 11px; height: 11px; margin-left: -5px; border-radius: 50%;
                           background: var(--tw-thread); box-shadow: 0 2px 3px rgba(0,0,0,.5)}
    .tw-flow-n {display: block; color: var(--tw-paper-ink-2); font-size: .75rem; font-variant-numeric: tabular-nums; margin-bottom: .2rem}
    .tw-flow-step b {display: block; color: var(--tw-paper-ink); font-size: .92rem; font-weight: 700; margin-bottom: .25rem}
    .tw-flow-step > span:last-child {color: var(--tw-paper-ink-2); font-size: .84rem; line-height: 1.45}

    /* Tablero en franja: versión de 8 notas en pantallas normales y de 4 en celular */
    [data-testid="stVerticalBlockBorderWrapper"]:has(.tw-solo-angosta):not(:has([data-testid="stVerticalBlockBorderWrapper"])) {display: none}
    .tw-note {color: var(--tw-ink-3); font-size: .85rem; margin-top: 1.4rem}
    .tw-gap {height: 1.6rem}

    /* Pregunta de cada pestaña y su método plegado */
    .tw-q {color: var(--tw-ink); font-size: 1.3rem; font-weight: 650; letter-spacing: -.01em; line-height: 1.3; margin: .1rem 0 .5rem}
    [data-testid="stExpander"] details {border: none; border-left: 2px solid var(--tw-line-2); border-radius: 0; background: transparent}
    [data-testid="stExpander"] summary {padding: .25rem .8rem; color: var(--tw-ink-3)}
    [data-testid="stExpander"] summary:hover {color: var(--tw-ink)}
    [data-testid="stExpander"] summary p {font-size: .85rem}
    [data-testid="stExpanderDetails"] {padding: 0 .8rem .6rem; color: var(--tw-ink-2); font-size: .9rem}
    [data-testid="stExpander"] {margin-bottom: 1rem; max-width: 760px}

    /* Tarjetas de gráficas y tablas */
    /* el contenedor con borde más interno que tiene una gráfica: la tarjeta */
    [data-testid="stVerticalBlockBorderWrapper"]:has([data-testid="stVegaLiteChart"]):not(:has([data-testid="stVerticalBlockBorderWrapper"])) {
        background: var(--tw-card); border: 1px solid var(--tw-line) !important; border-radius: 10px; padding: .6rem .7rem}
    [data-testid="stDataFrame"] {border: 1px solid var(--tw-line); border-radius: 10px; overflow: hidden}
    [data-testid="stVegaLiteChart"] {background: var(--tw-card)}
    .tw-ct {color: var(--tw-ink); font-size: .98rem; font-weight: 600; line-height: 1.3; padding: .15rem .35rem 0}
    .tw-cs {color: var(--tw-ink-2); font-size: .84rem; line-height: 1.4; padding: .1rem .35rem 0}

    /* Títulos, avisos y controles */
    h3 {color: var(--tw-ink) !important; font-size: 1.05rem !important; font-weight: 600 !important; margin-top: 1.4rem !important}
    [data-testid="stCaptionContainer"] {color: var(--tw-ink-2)}
    [data-testid="stAlert"] {border-radius: 10px}
    [data-baseweb="select"] > div {background: var(--tw-card); border-color: var(--tw-line-2); border-radius: 8px}
    [data-testid="stWidgetLabel"] p {color: var(--tw-ink-2); font-size: .85rem}
    [data-testid="stJson"] {background: var(--tw-card); border: 1px solid var(--tw-line); border-radius: 10px; padding: .5rem}
    .tw-step {display: flex; flex-direction: column; gap: .3rem; margin-bottom: .5rem}
    .tw-step-n {display: inline-grid; place-items: center; width: 22px; height: 22px; border-radius: 50%; font-size: .72rem; font-weight: 600;
                color: var(--tw-ink-2); border: 1px solid var(--tw-line-2)}
    .tw-step-name {display: block; color: var(--tw-ink); font-weight: 600}
    .tw-step-name::first-letter {text-transform: uppercase}
    .tw-step-loc {color: var(--tw-ink-3); font: .76rem ui-monospace, SFMono-Regular, Menlo, monospace; word-break: break-all}

    /* Pantallas medianas: las filas de columnas pasan a una segunda línea antes de apretarse */
    @media (max-width: 900px) {
        .tw-flow::before {display: none}
        [data-testid="stHorizontalBlock"] {flex-wrap: wrap}
        [data-testid="stHorizontalBlock"] > [data-testid="stColumn"] {min-width: 220px}
        .tw-meta {text-align: left}
    }
    /* Celular */
    @media (max-width: 640px) {
        .block-container {padding: 1.1rem .9rem 2rem}
        .tw-q {font-size: 1.12rem}
        .tw-kpis {grid-template-columns: repeat(2, 1fr)}
        .tw-kpi-value {font-size: 1.35rem}
        [data-testid="stVerticalBlockBorderWrapper"]:has(.tw-solo-ancha):not(:has([data-testid="stVerticalBlockBorderWrapper"])) {display: none}
        [data-testid="stVerticalBlockBorderWrapper"]:has(.tw-solo-angosta):not(:has([data-testid="stVerticalBlockBorderWrapper"])) {display: block}
    }
    </style>""",
    unsafe_allow_html=True,
)

# Lupa del logo (trazo de 24 × 24)
LOGO = "M11 19a8 8 0 1 0 0-16 8 8 0 0 0 0 16zM21 21l-4.35-4.35M7 11h2l1.5-3 2 6 1.5-3h2"


def logo(color, size=22):
    return (f'<svg width="{size}" height="{size}" viewBox="0 0 24 24" fill="none" stroke="{color}" stroke-width="2" '
            f'stroke-linecap="round" stroke-linejoin="round"><path d="{LOGO}"/></svg>')


def kpis(items):
    """Cifras en post-its: (etiqueta, valor) o (etiqueta, valor, color) si el color identifica algo en la gráfica;
    ese color pinta la chincheta."""
    cells = []
    for label, value, *color in items:
        pin = f'<span class="tw-pin" style="background:{color[0]}"></span>' if color else '<span class="tw-pin"></span>'
        cells.append(f'<div class="tw-kpi">{pin}<div class="tw-kpi-label" title="{label}">{label}</div><div class="tw-kpi-value">{value}</div></div>')
    st.markdown(f'<div class="tw-kpis">{"".join(cells)}</div>', unsafe_allow_html=True)


def intro(question, method):
    """Título de la pestaña: la pregunta que responde y, plegado, cómo se calcula."""
    st.markdown(f'<div class="tw-q">{question}</div>', unsafe_allow_html=True)
    with st.expander("Cómo se calcula"):
        st.markdown(method)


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


def chart(c, only=None):
    """Dibuja una gráfica en su tarjeta. only="ancha" o "angosta" la muestra solo en pantallas de ese tamaño."""
    # El título va como texto de la página, no dentro de la gráfica: así se acomoda en varias líneas en
    # pantallas angostas en lugar de quitarle ancho al área de datos (Vega lo descuenta del ancho disponible)
    title, subtitle = c.title, None
    if isinstance(title, alt.TitleParams):
        title, subtitle = title.text, title.subtitle
    c = c.copy()
    c.title = alt.Undefined
    # Streamlit usa autosize "fit": la altura incluiría título, leyenda y ejes y aplastaría las barras
    # el margen derecho deja espacio a la etiqueta de valor de la barra más larga
    c = c.properties(autosize=alt.AutoSizeParams(type="fit-x", contains="padding"),
                     padding={"left": 5, "top": 5, "bottom": 5, "right": 60})
    with st.container(border=True):
        if isinstance(title, str):
            sub = f'<div class="tw-cs">{html.escape(subtitle)}</div>' if isinstance(subtitle, str) else ""
            st.markdown(f'<div class="tw-ct{" tw-solo-" + only if only else ""}">{html.escape(title)}</div>{sub}', unsafe_allow_html=True)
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


def source_list(v):
    """Lista de fuentes con su nombre para mostrar (bluesky → Bluesky)."""
    return as_list([charts.SOURCE_NAMES.get(x, x) for x in v]) if isinstance(v, (list, tuple)) else as_list(v)


# Nombres para mostrar de valores internos
TOPIC_KINDS = {"entity": "Entidad", "hashtag": "Hashtag"}
STAGE_NAMES = {"raw": "Crudo", "curated": "Limpio", "topic_window": "Tema por ventana", "article_hours": "Artículo por hora",
               "metric": "Métrica", "insight": "Resultado", "alert": "Alerta"}


# ------------------------------------------------------------------ Encabezado

analysis_at = ""
try:
    ts = cached(data.generated_at, ttl=60)
    if ts is not None:
        t = pd.Timestamp(ts).tz_convert("America/Mexico_City")
        mes = ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"][t.month - 1]
        analysis_at = (f'<div class="tw-meta"><span class="tw-dot"></span>Último análisis: <b>{t.day} {mes} {t.year}, {t:%H:%M}</b>'
                       f'<br>hora del centro de México · ventana de 7 días</div>')
except Exception:  # noqa: BLE001
    pass
st.markdown(
    f'<div class="tw-top"><div><div class="tw-brand">{logo("#d9a441")}TruthWatch</div>'
    '<p class="tw-sub">Observación de actividad informativa en Bluesky, Mastodon, Wikipedia y GDELT para detectar patrones que merezcan '
    f'revisión humana. Las cuentas y los editores aparecen con seudónimo.</p></div>{analysis_at}</div>',
    unsafe_allow_html=True,
)
if SAMPLE:
    st.error("Datos sintéticos de prueba: TW_SAMPLE=1. Nada de lo que se ve aquí es real.", icon=":material/science:")

# Tablero de evidencias en franja, visible en todas las pestañas
section(lambda: cached(data.alerts),
        lambda al: (chart(charts.evidence_board(al, top=6), only="ancha"), chart(charts.evidence_board(al, top=4), only="angosta")),
        "el tablero de evidencias")

tabs = st.tabs(["Inicio", "Alertas", "Narrativas", "Coordinación", "Wikipedia", "Entre plataformas", "Noticias", "Grafo", "Datos y trazabilidad"])

# ------------------------------------------------------------------ Inicio

FLOW = [("Captura", "Bluesky, Mastodon, Wikipedia y GDELT llegan de forma continua a través de Kafka."),
        ("Ingesta", "MongoDB guarda cada evento crudo (raw) y su versión limpia (curated)."),
        ("Análisis", "Spark busca picos, grupos casi idénticos, disputas y correlaciones cada 30 minutos."),
        ("Resultados", "Cassandra guarda métricas y alertas; Neo4j, el grafo de cuentas y hashtags."),
        ("Revisión", "Este tablero reúne la evidencia para que una persona decida.")]

with tabs[0]:
    st.markdown(
        '<div class="tw-q">¿Hay señales de manipulación informativa esta semana?</div>'
        '<p class="tw-lead">TruthWatch observa la conversación pública en Bluesky y Mastodon, las ediciones de Wikipedia y la cobertura '
        'de noticias de GDELT. Sobre cada tema combina cuatro señales: picos de actividad, grupos de publicaciones casi idénticas, '
        'disputas en Wikipedia y ausencia de noticias que expliquen el pico. Los temas con más evidencia pasan a revisión humana.</p>'
        '<p class="tw-lead tw-lead-2">Una alerta no acusa a nadie: resume evidencia sobre un tema. Las cuentas y los editores aparecen con seudónimo.</p>',
        unsafe_allow_html=True,
    )

    def render_home(res):
        al_detail, al, cl, wars, spikes = res
        kpis([("Alertas para revisión", f"{len(al):,}"),
              ("Grupos coordinados", f"{len(cl):,}"),
              ("Artículos en disputa", f"{len(wars):,}"),
              ("Episodios de pico", f"{len(spikes):,}")])
        if not al_detail.empty:
            left, right = st.columns(2)
            with left:
                # misma altura que la serie de al lado; el párrafo de arriba ya explica qué es una alerta
                chart(charts.alerts_bar(al_detail, top=5).properties(
                    title=alt.TitleParams("Temas para revisión humana", subtitle="Las 5 con mayor puntuación"), height=260))
            with right:
                top = al_detail.sort_values("score", ascending=False).iloc[0].topic
                section(lambda: cached(data.topic_series, top), lambda s: chart(charts.topic_timeline(s, top)), f"la serie de {top}")
        if not cl.empty:
            chart(charts.clusters_scatter(cl))

    section(lambda: (cached(data.alerts), cached(data.insight, "alerts"), cached(data.insight, "insight_clusters"),
                     cached(data.insight, "insight_edit_wars"), cached(data.insight, "insight_spikes")),
            render_home, "los hallazgos de la semana")

    st.markdown('<div class="tw-h">Cómo funciona</div><div class="tw-flow">'
                + "".join(f'<div class="tw-flow-step"><span class="tw-flow-n">{i}</span><b>{t}</b><span>{d}</span></div>'
                          for i, (t, d) in enumerate(FLOW, 1))
                + '</div><div class="tw-note">El detalle de cada señal está en su pestaña; el recorrido de un evento real, en Datos y trazabilidad.</div>',
                unsafe_allow_html=True)

# ------------------------------------------------------------------ Alertas

with tabs[1]:
    intro("¿Qué temas merecen revisión humana?",
          "Cada alerta combina cuatro señales sobre un **tema** (nunca sobre una persona): pico de actividad, "
          "grupo de publicaciones casi idénticas, disputa en Wikipedia y ausencia de noticias que expliquen el pico.")

    def render_alerts(al):
        chart(charts.alerts_bar(al))
        al = al.sort_values("score", ascending=False)
        topic = st.selectbox("Ver la evidencia de un tema", al.topic.unique())
        a = al[al.topic == topic].iloc[0]
        K = charts.KIND_COLORS
        kpis([("Pico (z)", f"{a.get('peak_z', 0):.1f}", K["pico"]),
              ("Coordinación", f"{a.get('s_coord', 0):.0%}", K["coordinacion"]),
              ("Wikipedia", f"{a.get('s_wiki', 0):.0%}", K["wikipedia"]),
              ("Sin noticias", "Sí" if a.get("s_organic", 0) else "No", K["pico_sin_noticias"])])
        section(lambda: cached(data.topic_series, topic), lambda s: chart(charts.topic_timeline(s, topic)), f"la serie de {topic}")
        st.subheader("Todas las alertas")
        table(al, ["topic", "kind", "score", "signals", "day", "peak_z", "cl_authors", "war_article", "r_news_social"],
              {"topic": "Tema", "kind": "Señal principal", "score": "Puntuación", "signals": "Señales", "day": "Día",
               "peak_z": "z máximo", "cl_authors": "Cuentas en el grupo", "war_article": "Artículo en disputa", "r_news_social": "Correlación con noticias"},
              {"Día": st.column_config.DateColumn(format="DD MMM")})

    section(lambda: cached(data.alerts), render_alerts, "alertas")

# ------------------------------------------------------------------ Narrativas

with tabs[2]:
    intro("¿Qué narrativas registran aumentos extraordinarios?",
          "Un episodio de pico son ventanas consecutivas de 15 minutos "
          "con z-score ≥ 4 y al menos 20 eventos, contra las 24 horas anteriores del mismo tema.")

    def render_spikes(sp):
        chart(charts.spikes_bar(sp))
        allsp = sp[sp.source == "all"].sort_values("peak_z", ascending=False).copy()
        allsp["sources_up"] = allsp.sources_up.apply(source_list)
        allsp["kind"] = allsp.kind.map(lambda k: TOPIC_KINDS.get(k, k))
        topic = st.selectbox("Ver la serie de un tema", allsp.topic.unique(), key="spike_topic")
        section(lambda: cached(data.topic_series, topic), lambda s: chart(charts.topic_timeline(s, topic)), f"la serie de {topic}")
        st.subheader("Todos los episodios")
        table(allsp, ["topic", "kind", "start", "windows", "peak_z", "peak_events", "baseline_at_peak", "events", "sources_up"],
              {"topic": "Tema", "kind": "Tipo", "start": "Inicio", "windows": "Ventanas", "peak_z": "z máximo", "peak_events": "Eventos en el pico",
               "baseline_at_peak": "Línea base", "events": "Eventos del episodio", "sources_up": "Fuentes que subieron"},
              {"Inicio": st.column_config.DatetimeColumn(format="DD MMM HH:mm"), "z máximo": st.column_config.NumberColumn(format="%.1f"),
               "Línea base": st.column_config.NumberColumn(format="%.1f")})

    section(lambda: cached(data.insight, "insight_spikes"), render_spikes, "picos")

# ------------------------------------------------------------------ Coordinación

with tabs[3]:
    intro("¿Hay grupos de publicaciones similares en intervalos muy cortos?",
          "MinHash + LSH sobre trigramas de palabras: "
          "posts con similitud de Jaccard ≥ 0.7, de 2 o más cuentas, publicados con menos de 10 minutos de diferencia.")

    def render_clusters(cl):
        chart(charts.clusters_scatter(cl))
        cl = cl.copy()
        cl["hashtags"] = cl.hashtags.apply(lambda h: as_list(["#" + x for x in h]) if isinstance(h, (list, tuple)) else "")
        cl["sources"] = cl.sources.apply(source_list)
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
            lambda c: table(c.assign(sources=c.sources.apply(source_list)), ["community", "accounts", "links", "max_shared", "sources"],
                            {"community": "Comunidad", "accounts": "Cuentas", "links": "Pares similares", "max_shared": "Máx. grupos compartidos", "sources": "Fuentes"}),
            "comunidades del grafo")

# ------------------------------------------------------------------ Wikipedia

with tabs[4]:
    intro("¿Qué artículos presentan picos de ediciones y reversiones?",
          "Solo ediciones humanas a artículos; "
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
    intro("¿Coinciden temporalmente las anomalías de las redes y de Wikipedia?",
          "Para cada entidad se correlacionan las series "
          "horarias con desfases de −6 a +6 horas. Las noticias de GDELT sirven de control: si las redes reaccionan después de las "
          "noticias, el pico tiene una explicación orgánica.")

    def render_cross(cx):
        chart(charts.patterns_bar(cx))
        pick = st.selectbox("Ver una entidad", cx.sort_values("social_events", ascending=False).topic.unique())
        qid = cx[cx.topic == pick].iloc[0]["qid"]
        section(lambda: cached(data.entity_hourly, qid), lambda h: chart(charts.entity_overlay(h, pick)), f"la serie de {pick}")
        st.subheader("Todas las entidades")
        table(cx.sort_values("social_events", ascending=False),
              ["topic", "pattern", "r_social_wiki", "lag_social_wiki", "r_news_social", "lag_news_social", "social_events", "wiki_events", "news_events"],
              {"topic": "Entidad", "pattern": "Patrón", "r_social_wiki": "r redes→wiki", "lag_social_wiki": "Desfase (h)",
               "r_news_social": "r noticias→redes", "lag_news_social": "Desfase (h) ", "social_events": "Eventos en redes",
               "wiki_events": "Ediciones", "news_events": "Noticias"},
              {"r redes→wiki": st.column_config.NumberColumn(format="%.2f"), "r noticias→redes": st.column_config.NumberColumn(format="%.2f")})

    section(lambda: cached(data.insight, "insight_cross"), render_cross, "correlaciones entre plataformas")

# ------------------------------------------------------------------ Noticias

with tabs[6]:
    intro("¿Cómo cambia la cobertura?", "Tono promedio de las noticias por país (GDELT), ponderado por el número de menciones.")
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
    intro("¿Qué hashtags conectan más conversaciones y qué narrativas forman?",
          "**Centralidad y comunidades de hashtags** (Neo4j Graph Data Science). PageRank mide qué hashtags conectan más "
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

# ------------------------------------------------------------------ Datos y trazabilidad

with tabs[8]:
    intro("¿De dónde salen los datos y cuántos sobreviven a la limpieza?",
          "Por fuente: cuántos eventos crudos entraron, cuántos quedaron como documento limpio en curated y cuántos se descartaron "
          "(duplicados, versiones anteriores y eventos sin interés analítico). El ciclo de vida muestra el volumen de cada etapa.")

    def render_summary(q):
        al = cached(data.insight, "alerts")
        kpis([("Eventos crudos procesados", f"{int(q.raw.sum()):,}"),
              ("Documentos limpios", f"{int(q.curated.sum()):,}")])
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

    st.markdown('<div class="tw-gap"></div>', unsafe_allow_html=True)
    intro("¿Cómo se ve un evento real en cada capa?",
          "**Del evento crudo a la información estratégica.** Un evento real seguido por todas las capas. En la etapa cruda, "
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
                    n, name = step.stage.split("-", 1)
                    st.markdown(f'<div class="tw-step"><span class="tw-step-n">{int(n)}</span><span class="tw-step-name">{STAGE_NAMES.get(name, name.replace("_", " "))}</span>'
                                f'<span class="tw-step-loc">{step.location}</span></div>', unsafe_allow_html=True)
                    st.json(json.loads(step.doc), expanded=1)

    section(lambda: cached(data.lineage), render_lineage, "cadenas de trazabilidad")
