"""Gráficas de TruthWatch (Altair). Las usan el dashboard y el reporte, así se ven igual en los dos.

Reglas de diseño:
- Cada fuente tiene siempre el mismo color, aunque un filtro deje menos series.
- Un solo eje por gráfica; si dos medidas tienen escalas distintas, van en gráficas separadas o
  indexadas a una base común.
- Barras delgadas con esquinas redondeadas solo en el extremo de datos, líneas de 2 px.
- Tooltip en cada marca y etiquetas directas solo en lo importante; la tabla siempre acompaña.
La paleta categórica es la de referencia validada para daltonismo (ΔE ≥ 11.8 entre adyacentes).
"""
import altair as alt
import pandas as pd

FONT = "system-ui, -apple-system, Segoe UI, sans-serif"
INK, INK_2, GRID, AXIS, SURFACE = "#191919", "#666666", "#e7e7e7", "#c2c2c2", "#ffffff"
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
NEUTRAL = "#c2c2c2"
SINGLE = SERIES[0]  # gráficas de una sola serie (sin entidad que identificar)
PAPER = "#f3ecd8"  # notas del tablero de evidencias
TITLE_SIZE, LABEL_SIZE = 14, 11

# Identidad fija: color por entidad, nunca por posición
SOURCE_COLORS = {"bluesky": SERIES[0], "wikimedia": SERIES[1], "mastodon": SERIES[2], "gdelt": SERIES[3]}
SOURCE_NAMES = {"bluesky": "Bluesky", "wikimedia": "Wikipedia", "mastodon": "Mastodon", "gdelt": "GDELT (noticias)", "all": "Todas"}
GROUP_COLORS = {"Redes sociales": SERIES[0], "Wikipedia": SERIES[1], "Noticias": SERIES[3]}
KIND_COLORS = {"coordinacion": SERIES[0], "wikipedia": SERIES[1], "pico_sin_noticias": SERIES[2], "pico": SERIES[3]}
KIND_NAMES = {"coordinacion": "Coordinación", "wikipedia": "Disputa en Wikipedia", "pico_sin_noticias": "Pico sin noticias", "pico": "Pico"}
DIVERGING = {"neg": "#ec4647", "pos": "#257de0"}
ORDINAL = ["#84b9f3", "#519ced", "#257de0", "#1b64be", "#1757ac"]  # rampa azul, del paso 250 al 600


def theme():
    return {
        "config": {
            "background": SURFACE,
            "font": FONT,
            "view": {"stroke": None},
            "title": {"color": INK, "fontSize": TITLE_SIZE, "fontWeight": 600, "anchor": "start", "subtitleColor": INK_2, "subtitleFontSize": LABEL_SIZE + 1,
                      "subtitlePadding": 4, "offset": 10},
            "axis": {"labelColor": INK_2, "titleColor": INK_2, "gridColor": GRID, "domainColor": AXIS, "tickColor": AXIS,
                     "labelFontSize": LABEL_SIZE, "titleFontSize": LABEL_SIZE, "titleFontWeight": 400},
            "axisY": {"domain": False, "ticks": False},
            "legend": {"labelColor": INK_2, "titleColor": INK_2, "orient": "top", "labelFontSize": LABEL_SIZE, "titleFontSize": LABEL_SIZE, "symbolType": "circle"},
            "bar": {"cornerRadiusEnd": 4},
            "line": {"strokeWidth": 2},
            # Fechas y números en español sin depender del idioma del sistema
            "locale": {
                "number": {"decimal": ".", "thousands": ",", "grouping": [3], "currency": ["$", ""]},
                "time": {
                    "dateTime": "%A, %e de %B de %Y, %X", "date": "%d/%m/%Y", "time": "%H:%M:%S", "periods": ["a. m.", "p. m."],
                    "days": ["domingo", "lunes", "martes", "miércoles", "jueves", "viernes", "sábado"],
                    "shortDays": ["dom", "lun", "mar", "mié", "jue", "vie", "sáb"],
                    "months": ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"],
                    "shortMonths": ["ene", "feb", "mar", "abr", "may", "jun", "jul", "ago", "sep", "oct", "nov", "dic"],
                },
            },
        }
    }


alt.themes.register("truthwatch", theme)
alt.themes.enable("truthwatch")
alt.data_transformers.disable_max_rows()

# Modo oscuro del dashboard ("noir": casi negro, papel y ámbar): los mismos ocho tonos escalonados para
# fondo oscuro (ΔE CVD ≥ 10.1 entre adyacentes; contraste ≥ 4.7:1 contra #1f1a15). El reporte sigue en claro.
DARK = {
    "INK": "#ece3d0", "INK_2": "#b3a68f", "GRID": "#2a231c", "AXIS": "#4a3f33", "SURFACE": "#1f1a15", "NEUTRAL": "#7a6d5c",
    "SINGLE": "#d9a441",
    "SERIES": ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"],
    "ORDINAL": ["#7a5418", "#9c6c1f", "#bf8628", "#d9a441", "#e8c27a"],
    "DIVERGING": {"neg": "#eb6263", "pos": "#338ced"},
    "TITLE_SIZE": 15, "LABEL_SIZE": 12, "PAPER": "#ece3c9",
}


def set_mode(mode):
    """Cambia toda la paleta a 'dark' o 'light'; los colores siguen atados a la misma entidad."""
    g = globals()
    values = DARK if mode == "dark" else _LIGHT
    g.update({k: (list(v) if isinstance(v, list) else dict(v) if isinstance(v, dict) else v) for k, v in values.items()})
    S = g["SERIES"]
    g["SOURCE_COLORS"] = {"bluesky": S[0], "wikimedia": S[1], "mastodon": S[2], "gdelt": S[3]}
    g["GROUP_COLORS"] = {"Redes sociales": S[0], "Wikipedia": S[1], "Noticias": S[3]}
    g["KIND_COLORS"] = {"coordinacion": S[0], "wikipedia": S[1], "pico_sin_noticias": S[2], "pico": S[3]}
    alt.themes.enable("truthwatch")  # el tema lee los colores al aplicarse


_LIGHT = {"INK": INK, "INK_2": INK_2, "GRID": GRID, "AXIS": AXIS, "SURFACE": SURFACE, "NEUTRAL": NEUTRAL, "SINGLE": SINGLE,
          "SERIES": list(SERIES), "ORDINAL": list(ORDINAL), "DIVERGING": dict(DIVERGING),
          "TITLE_SIZE": TITLE_SIZE, "LABEL_SIZE": LABEL_SIZE, "PAPER": PAPER}


def _title(text, subtitle=None):
    return alt.TitleParams(text, subtitle=subtitle) if subtitle else text


def _hbar(df, y, x, *, title, subtitle=None, label=None, tooltip=None, color=None, x_title="", sort="-x", height=None, x_format=None):
    """Barras horizontales delgadas con la etiqueta de valor al final de cada barra."""
    n = max(len(df), 1)
    base = alt.Chart(df).encode(
        y=alt.Y(f"{y}:N", sort=sort, title=None, axis=alt.Axis(labelLimit=260)),
        x=alt.X(f"{x}:Q", title=x_title, axis=alt.Axis(format=x_format, tickMinStep=1 if x_format == ",d" else alt.Undefined) if x_format else alt.Undefined),
        tooltip=tooltip or [y, x],
    )
    bars = base.mark_bar(size=12, color=color or SINGLE)
    text = base.mark_text(align="left", dx=4, color=INK_2, fontSize=LABEL_SIZE).encode(text=label or alt.Text(f"{x}:Q", format=x_format or ",.1f"))
    return (bars + text).properties(title=_title(title, subtitle), width=560, height=height or min(26 * n + 10, 520))


# ------------------------------------------------------------------ 1. Picos

def spikes_bar(spikes: pd.DataFrame, top=15):
    df = spikes[spikes.source == "all"].sort_values("peak_z", ascending=False).head(top).copy()
    df["fuentes"] = df.sources_up.apply(lambda s: ", ".join(SOURCE_NAMES.get(x, x) for x in s) if isinstance(s, (list, tuple)) else "")
    df["inicio"] = pd.to_datetime(df.start).dt.strftime("%d %b %H:%M")
    return _hbar(
        df, "topic", "peak_z", title="Picos más extraordinarios de la semana",
        subtitle="z-score máximo de cada episodio contra las 24 h anteriores del mismo tema (todas las fuentes)",
        x_title="z-score máximo",
        tooltip=[alt.Tooltip("topic:N", title="Tema"), alt.Tooltip("peak_z:Q", title="z máximo", format=".1f"),
                 alt.Tooltip("inicio:N", title="Inicio"), alt.Tooltip("windows:Q", title="Ventanas de 15 min"),
                 alt.Tooltip("events:Q", title="Eventos", format=","), alt.Tooltip("fuentes:N", title="Fuentes que subieron")],
    )


def topic_timeline(series: pd.DataFrame, topic: str, z_threshold=4.0):
    """Eventos por ventana de 15 min contra su línea base de 24 h. Los puntos marcan las ventanas pico."""
    df = series.copy()
    df["window_start"] = pd.to_datetime(df.window_start)
    base = alt.Chart(df).encode(x=alt.X("window_start:T", title=None, axis=alt.Axis(format="%-d %b %H:%M", labelAngle=0, tickCount=6)))
    long = df.melt(id_vars=["window_start", "zscore"], value_vars=["events", "baseline"], var_name="serie", value_name="valor")
    long["serie"] = long.serie.map({"events": "Eventos", "baseline": "Línea base (media 24 h)"})
    names = ["Eventos", "Línea base (media 24 h)"]
    lines = alt.Chart(long).mark_line().encode(
        x="window_start:T",
        y=alt.Y("valor:Q", title="Eventos por 15 min"),
        color=alt.Color("serie:N", scale=alt.Scale(domain=names, range=[SINGLE, NEUTRAL]), title=None,
                        legend=alt.Legend(symbolType="stroke", symbolStrokeWidth=2)),
        strokeDash=alt.condition(alt.datum.serie == names[1], alt.value([4, 3]), alt.value([1, 0])),
    )
    hot = base.transform_filter(alt.datum.zscore >= z_threshold).mark_point(size=70, filled=True, color=SERIES[7], stroke=SURFACE, strokeWidth=2, opacity=1).encode(
        y="events:Q", tooltip=[alt.Tooltip("window_start:T", title="Ventana", format="%d %b %H:%M"),
                               alt.Tooltip("events:Q", title="Eventos"), alt.Tooltip("baseline:Q", title="Línea base", format=".1f"),
                               alt.Tooltip("zscore:Q", title="z-score", format=".1f")])
    hover = alt.selection_point(fields=["window_start"], nearest=True, on="pointerover", empty=False, clear="pointerout")
    rule = base.mark_rule(color=AXIS).encode(
        opacity=alt.condition(hover, alt.value(1), alt.value(0)),
        tooltip=[alt.Tooltip("window_start:T", title="Ventana", format="%d %b %H:%M"), alt.Tooltip("events:Q", title="Eventos"),
                 alt.Tooltip("baseline:Q", title="Línea base", format=".1f"), alt.Tooltip("zscore:Q", title="z-score", format=".1f")],
    ).add_params(hover)
    return (lines + rule + hot).properties(
        title=_title(f"{topic}: actividad contra su línea base", f"Puntos rojos: ventanas con z-score ≥ {z_threshold:g}"), width=560, height=260)


# ------------------------------------------------------------------ 2. Coordinación

def clusters_scatter(clusters: pd.DataFrame, top=300):
    df = clusters.sort_values("score", ascending=False).head(top).copy()
    df["minutos"] = (df.span_s / 60).clip(lower=0.5)
    df["hashtags_txt"] = df.hashtags.apply(lambda h: " ".join("#" + x for x in h[:5]) if isinstance(h, (list, tuple)) else "")
    df["tipo"] = df.exact_copy.map({True: "Copia exacta", False: "Con variaciones"})
    return alt.Chart(df).mark_point(size=60, filled=True, opacity=0.85, stroke=SURFACE, strokeWidth=1).encode(
        x=alt.X("minutos:Q", scale=alt.Scale(type="log"), title="Duración del grupo (minutos, escala log)"),
        y=alt.Y("authors:Q", scale=alt.Scale(type="log"), title="Cuentas distintas (escala log)", axis=alt.Axis(tickCount=5, grid=True)),
        color=alt.Color("tipo:N", scale=alt.Scale(domain=["Copia exacta", "Con variaciones"], range=[SERIES[0], SERIES[1]]), title=None),
        tooltip=[alt.Tooltip("authors:Q", title="Cuentas"), alt.Tooltip("size:Q", title="Posts"), alt.Tooltip("variants:Q", title="Variantes del texto"),
                 alt.Tooltip("minutos:Q", title="Minutos", format=".1f"), alt.Tooltip("hashtags_txt:N", title="Hashtags"),
                 alt.Tooltip("score:Q", title="Puntuación", format=".2f")],
    ).properties(title=_title("Grupos de publicaciones casi idénticas", "Arriba a la izquierda: muchas cuentas en poco tiempo, la firma de la coordinación"),
                 width=560, height=320)


# ------------------------------------------------------------------ 3. Wikipedia

def edit_wars_bar(wars: pd.DataFrame, top=15):
    df = wars.sort_values("score", ascending=False).head(top).copy()
    df["articulo"] = df.title + " (" + df.wiki.str.replace("wiki", "", regex=False) + ")"
    df["etiqueta"] = df.reverts.astype(int).astype(str) + " de " + df.edits.astype(int).astype(str) + " ediciones revertidas"
    return _hbar(
        df, "articulo", "score", title="Artículos de Wikipedia en disputa",
        subtitle="Puntuación = reversiones × tasa de reversión × log₂(1 + editores-hora). Solo ediciones humanas.",
        x_title="Puntuación de disputa", label="etiqueta",
        tooltip=[alt.Tooltip("articulo:N", title="Artículo"), alt.Tooltip("edits:Q", title="Ediciones"), alt.Tooltip("reverts:Q", title="Reversiones"),
                 alt.Tooltip("revert_rate:Q", title="Tasa de reversión", format=".0%"), alt.Tooltip("anon_rate:Q", title="Anónimas", format=".0%"),
                 alt.Tooltip("editor_hours:Q", title="Editores-hora"), alt.Tooltip("peak_edits:Q", title="Ediciones en la hora pico")],
    )


# ------------------------------------------------------------------ 4. Entre plataformas

PATTERN_ORDER = ["Noticia → redes", "Redes → Wikipedia", "Wikipedia → redes", "Simultáneo", "Sin relación clara"]


def patterns_bar(cross: pd.DataFrame):
    df = cross.groupby("pattern", as_index=False).size().rename(columns={"size": "entidades"})
    return _hbar(df, "pattern", "entidades", title="¿Quién se mueve primero?",
                 subtitle="Patrón dominante por entidad según la correlación con desfase de −6 a +6 horas",
                 x_title="Entidades", sort=PATTERN_ORDER, x_format=",d",
                 tooltip=[alt.Tooltip("pattern:N", title="Patrón"), alt.Tooltip("entidades:Q", title="Entidades")])


def entity_overlay(hourly: pd.DataFrame, label: str):
    """Series horarias de una entidad indexadas a 100 = su máximo: escalas distintas en un solo eje."""
    df = hourly.copy()
    df["hour"] = pd.to_datetime(df.hour)
    df["indice"] = df.groupby("grupo").events.transform(lambda s: 100 * s / s.max() if s.max() else 0)
    return alt.Chart(df).mark_line().encode(
        x=alt.X("hour:T", title=None, axis=alt.Axis(format="%-d %b %H:%M", labelAngle=0, tickCount=6)),
        y=alt.Y("indice:Q", title="Índice (100 = máximo de cada serie)"),
        color=alt.Color("grupo:N", scale=alt.Scale(domain=list(GROUP_COLORS), range=list(GROUP_COLORS.values())), title=None),
        tooltip=[alt.Tooltip("grupo:N", title="Serie"), alt.Tooltip("hour:T", title="Hora", format="%d %b %H:%M"),
                 alt.Tooltip("events:Q", title="Eventos"), alt.Tooltip("indice:Q", title="Índice", format=".0f")],
    ).properties(title=_title(f"{label}: redes, Wikipedia y noticias", "Cada serie indexada a su propio máximo para comparar la forma, no el volumen"),
                 width=560, height=260)


# ------------------------------------------------------------------ 5. Noticias

def tone_slope_bar(trend: pd.DataFrame, top=12):
    df = pd.concat([trend.nsmallest(top, "tone_slope"), trend.nlargest(top, "tone_slope")]).drop_duplicates("place_country")
    df["dir"] = df.tone_slope.apply(lambda v: "Empeora" if v < 0 else "Mejora")
    return alt.Chart(df).mark_bar(size=10).encode(
        y=alt.Y("place_country:N", sort="x", title=None),
        x=alt.X("tone_slope:Q", title="Cambio del tono promedio por día"),
        color=alt.Color("dir:N", scale=alt.Scale(domain=["Empeora", "Mejora"], range=[DIVERGING["neg"], DIVERGING["pos"]]), title=None),
        tooltip=[alt.Tooltip("place_country:N", title="País"), alt.Tooltip("tone_slope:Q", title="Pendiente diaria", format="+.2f"),
                 alt.Tooltip("tone:Q", title="Tono promedio", format=".2f"), alt.Tooltip("events:Q", title="Eventos", format=","),
                 alt.Tooltip("material_conflict:Q", title="Conflicto material", format=".0%")],
    ).properties(title=_title("Países donde más cambia el tono de la cobertura", "Pendiente de una regresión lineal del tono diario (GDELT, ponderado por menciones)"),
                 width=560, height=min(22 * len(df) + 10, 560))


# ------------------------------------------------------------------ 6. Alertas

def alerts_bar(alerts: pd.DataFrame, top=20):
    df = alerts.sort_values("score", ascending=False).drop_duplicates("topic").head(top).copy()
    df["tipo"] = df.kind.map(KIND_NAMES)
    return alt.Chart(df).mark_bar(size=12).encode(
        y=alt.Y("topic:N", sort="-x", title=None),
        x=alt.X("score:Q", title="Puntuación de la alerta (0 a 1)", scale=alt.Scale(domain=[0, 1])),
        color=alt.Color("tipo:N", scale=alt.Scale(domain=list(KIND_NAMES.values()), range=list(KIND_COLORS.values())), title=None),
        tooltip=[alt.Tooltip("topic:N", title="Tema"), alt.Tooltip("tipo:N", title="Señal principal"), alt.Tooltip("score:Q", title="Puntuación", format=".2f"),
                 alt.Tooltip("signals:Q", title="Señales activas"), alt.Tooltip("day:T", title="Día", format="%d %b")],
    ).properties(title=_title("Temas para revisión humana", "Una alerta no acusa a nadie: resume evidencia sobre un tema para que una persona la revise"),
                 width=560, height=min(26 * len(df) + 10, 560))


# ------------------------------------------------------------------ Grafo y calidad

def ranking_bar(df: pd.DataFrame, name: str, value: str, title: str, subtitle: str, x_title: str, top=15, fmt=".3f"):
    d = df.sort_values(value, ascending=False).head(top)
    return _hbar(d, name, value, title=title, subtitle=subtitle, x_title=x_title, x_format=fmt)


def quality_bars(q: pd.DataFrame):
    """Por fuente: cuántos eventos crudos quedaron como documento limpio y cuántos se descartaron."""
    df = q.melt(id_vars="source", value_vars=["curated", "discarded"], var_name="estado", value_name="documentos")
    df["estado"] = df.estado.map({"curated": "Limpios en curated", "discarded": "Descartados"})
    df["fuente"] = df.source.map(SOURCE_NAMES)
    return alt.Chart(df).mark_bar(size=14, stroke=SURFACE, strokeWidth=2).encode(
        y=alt.Y("fuente:N", title=None, sort=["Bluesky", "Wikipedia", "Mastodon", "GDELT (noticias)"]),
        x=alt.X("documentos:Q", title="Eventos crudos procesados", stack="zero", axis=alt.Axis(format="~s", labelExpr="datum.value == 0 ? '0' : datum.label")),
        color=alt.Color("estado:N", scale=alt.Scale(domain=["Limpios en curated", "Descartados"], range=[SINGLE, NEUTRAL]), title=None),
        order=alt.Order("estado:N", sort="descending"),
        tooltip=[alt.Tooltip("fuente:N", title="Fuente"), alt.Tooltip("estado:N", title="Estado"), alt.Tooltip("documentos:Q", title="Documentos", format=",")],
    ).properties(title=_title("Del evento crudo al dato limpio", "Descartados: duplicados, versiones anteriores y eventos sin interés analítico"),
                 width=560, height=170)


def lifecycle_funnel(stages: pd.DataFrame):
    """Volumen en cada etapa del ciclo de vida, en escala log porque va de millones a decenas."""
    df = stages.copy()
    df["uno"] = 1  # en escala log la barra no puede empezar en 0
    order = list(df.etapa)
    base = alt.Chart(df).encode(
        y=alt.Y("etapa:N", sort=order, title=None, axis=alt.Axis(labelLimit=300)),
        tooltip=[alt.Tooltip("etapa:N", title="Etapa"), alt.Tooltip("registros:Q", title="Registros", format=",")],
    )
    bars = base.mark_bar(size=16).encode(
        x=alt.X("registros:Q", scale=alt.Scale(type="log", domainMin=1), title="Registros (escala log)", axis=alt.Axis(format="~s")),
        x2="uno:Q",
        color=alt.Color("etapa:N", scale=alt.Scale(domain=order, range=ORDINAL[: len(order)]), legend=None),
    )
    text = base.mark_text(align="left", dx=4, color=INK_2, fontSize=LABEL_SIZE).encode(x="registros:Q", text=alt.Text("registros:Q", format=","))
    return (bars + text).properties(title=_title("Ciclo de vida del dato", "De eventos crudos a información estratégica: cada etapa resume la anterior"), width=560, height=40 * len(df))


# ------------------------------------------------------------------ Inicio

# Señal → (columna de fuerza en la alerta, posición de su chincheta en el tablero)
EVIDENCE_PINS = {"pico": ("s_peak", (0.05, 0.86)), "coordinacion": ("s_coord", (0.95, 0.86)),
                 "wikipedia": ("s_wiki", (0.05, 0.14)), "pico_sin_noticias": ("s_organic", (0.95, 0.14))}


def evidence_board(alerts: pd.DataFrame, top=8, card_w=104, card_h=26, width=440, height=320):
    """Tablero de detective: cada tema es una nota unida con hilo a las señales que lo pusieron en revisión.

    Solo dibuja campos de la alerta (puntuación y fuerza de cada señal, de 0 a 1). Cada nota se acerca a sus
    señales más fuertes y luego se separa de las demás para no encimarse; el grosor del hilo es la fuerza.
    """
    import numpy as np

    df = alerts.sort_values("score", ascending=False).drop_duplicates("topic").head(top).reset_index(drop=True)
    strength = pd.DataFrame({k: pd.to_numeric(df[col], errors="coerce") if col in df else 0.0 for k, (col, _) in EVIDENCE_PINS.items()},
                            index=df.index).fillna(0).clip(0, 1)
    pins = np.array([xy for _, xy in EVIDENCE_PINS.values()])

    # Posición inicial: promedio de las chinchetas pesado por la fuerza, con el centro como ancla
    w = strength.to_numpy()
    pos = (0.5 * 1.0 + w @ pins) / (1.0 + w.sum(axis=1, keepdims=True))
    ang = np.arange(len(df)) * 2.4  # separación inicial determinista
    pos += 0.06 * np.c_[np.cos(ang), np.sin(ang)]
    # Separar notas encimadas (tamaño de una nota en unidades del tablero; width y height son el tamaño esperado en pantalla)
    span = np.array([(card_w + 12) / width, (card_h + 14) / height])
    for _ in range(300):
        for i in range(len(pos)):
            for j in range(i + 1, len(pos)):
                d = (pos[i] - pos[j]) / span
                r = np.hypot(*d)
                if r < 1:
                    push = (d / (r or 1)) * (1 - r) / 2 * span
                    pos[i] += push
                    pos[j] -= push
        pos = np.clip(pos, [0.22, 0.24], [0.78, 0.76])
    df["x"], df["y"] = pos[:, 0], pos[:, 1]
    df["tipo"] = df.kind.map(KIND_NAMES)

    # Hilos: curva cuadrática que cuelga un poco, como un hilo real
    links = []
    t = np.linspace(0, 1, 16)
    for i, row in df.iterrows():
        for k, (px, py) in zip(EVIDENCE_PINS, pins):
            f = strength.at[i, k]
            if f <= 0:
                continue
            p0, p2 = np.array([px, py]), np.array([row.x, row.y])
            c = (p0 + p2) / 2 - [0, 0.1 * np.hypot(*(p2 - p0)) + 0.03]
            pts = np.outer((1 - t) ** 2, p0) + np.outer(2 * (1 - t) * t, c) + np.outer(t ** 2, p2)
            links += [{"hilo": f"{row.topic}|{k}", "orden": n, "x": x, "y": y, "tema": row.topic, "señal": KIND_NAMES[k], "fuerza": f}
                      for n, (x, y) in enumerate(pts)]
    links = pd.DataFrame(links, columns=["hilo", "orden", "x", "y", "tema", "señal", "fuerza"])

    board = pd.DataFrame([{"señal": KIND_NAMES[k], "x": x, "y": y, "lado": "izq" if x < 0.5 else "der",
                           "ly": y + 0.09 if y > 0.5 else y - 0.09} for k, (x, y) in zip(EVIDENCE_PINS, pins)])
    X = alt.X("x:Q", scale=alt.Scale(domain=[0, 1]), axis=None)
    Y = alt.Y("y:Q", scale=alt.Scale(domain=[0, 1]), axis=None)
    signal_color = alt.Color("señal:N", scale=alt.Scale(domain=list(KIND_NAMES.values()), range=list(KIND_COLORS.values())), legend=None)
    note_tip = [alt.Tooltip("topic:N", title="Tema"), alt.Tooltip("tipo:N", title="Señal principal"),
                alt.Tooltip("score:Q", title="Puntuación", format=".2f")]

    threads = alt.Chart(links).mark_line(color=SERIES[7], opacity=0.7, strokeCap="round").encode(
        x=X, y=Y, detail="hilo:N", order="orden:Q",
        size=alt.Size("fuerza:Q", scale=alt.Scale(domain=[0, 1], range=[0.5, 3]), legend=None),
        tooltip=[alt.Tooltip("tema:N", title="Tema"), alt.Tooltip("señal:N", title="Señal"), alt.Tooltip("fuerza:Q", title="Fuerza", format=".0%")])
    pin = alt.Chart(board).mark_point(filled=True, size=280, opacity=1, stroke=SURFACE, strokeWidth=3).encode(
        x=X, y=Y, color=signal_color, tooltip=[alt.Tooltip("señal:N", title="Señal")])
    labels = [alt.Chart(board).transform_filter(alt.datum.lado == lado).mark_text(align=align, fontSize=LABEL_SIZE, fontWeight=600).encode(
        x=X, y=alt.Y("ly:Q", scale=alt.Scale(domain=[0, 1]), axis=None), text="señal:N", color=signal_color)
        for lado, align in (("izq", "left"), ("der", "right"))]
    notes = alt.Chart(df).encode(x=X, y=Y, tooltip=note_tip)
    paper = notes.mark_rect(width=card_w, height=card_h, color=PAPER, cornerRadius=3, opacity=1)
    tack = notes.mark_point(filled=True, size=45, color=SERIES[7], opacity=1, yOffset=-card_h / 2)
    text = notes.mark_text(color="#1d1d1f", fontSize=LABEL_SIZE, fontWeight=600, limit=card_w - 14).encode(text="topic:N")
    return alt.layer(threads, pin, *labels, paper, tack, text).properties(
        title=_title("Tablero de evidencias", "Cada hilo une un tema con una señal que lo puso en revisión; más grueso, señal más fuerte"),
        width=width, height=height)
