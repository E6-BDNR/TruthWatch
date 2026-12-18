"""Genera los resultados documentados de la Etapa 5 a partir de los datos reales del clúster.

    docker compose run --rm dashboard python report.py

- docs/resultados/*.png   gráficas (las mismas del dashboard)
- docs/resultados/*.csv   la tabla detrás de cada gráfica
- docs/resultados/trazabilidad.md   las cadenas de trazabilidad, sin texto de personas
- README.md   reescribe solo lo que está entre los marcadores de resultados

Las cifras y frases del bloque salen de los datos: no hay nada escrito a mano que pueda quedar
desactualizado. La interpretación de negocio está fuera de los marcadores.
"""
import json
import os
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

import charts

if os.environ.get("TW_SAMPLE") == "1":
    import sample as data
else:
    import data

REPO = Path(os.environ.get("TW_REPO", "/repo"))
OUT = REPO / "docs" / "resultados"
START, END = "<!-- resultados:inicio -->", "<!-- resultados:fin -->"
SOURCES = charts.SOURCE_NAMES


MESES = ["enero", "febrero", "marzo", "abril", "mayo", "junio", "julio", "agosto", "septiembre", "octubre", "noviembre", "diciembre"]


def dia(v, year=False):
    """14 dic (o 14 dic 2026): sin depender del idioma del sistema."""
    t = pd.Timestamp(v)
    return f"{t.day} {MESES[t.month - 1][:3]}" + (f" {t.year}" if year else "")


def dia_hora(v):
    t = pd.Timestamp(v)
    return f"{dia(t)} {t:%H:%M}"


def fmt(n, d=0):
    return f"{n:,.{d}f}" if pd.notna(n) else "—"


def md_table(df, cols, names, formats=None):
    formats = formats or {}
    head = "| " + " | ".join(names[c] for c in cols) + " |\n| " + " | ".join("---" for _ in cols) + " |\n"
    rows = []
    for _, r in df.iterrows():
        cells = []
        for c in cols:
            v = r[c]
            f = formats.get(c)
            cells.append(f(v) if f else ("—" if v is None or (isinstance(v, float) and pd.isna(v)) else str(v)).replace("|", "\\|"))
        rows.append("| " + " | ".join(cells) + " |")
    return head + "\n".join(rows) + "\n"


class Report:
    def __init__(self):
        self.parts, self.missing = [], []
        OUT.mkdir(parents=True, exist_ok=True)

    def add(self, text):
        self.parts.append(text.strip() + "\n")

    def figure(self, chart, name, df, alt_text):
        chart.save(str(OUT / f"{name}.png"), scale_factor=2)
        df.to_csv(OUT / f"{name}.csv", index=False)
        self.add(f"![{alt_text}](docs/resultados/{name}.png)\n\n<sub>Datos: [`docs/resultados/{name}.csv`](docs/resultados/{name}.csv)</sub>")

    def safe(self, what, fn):
        try:
            fn()
        except Exception as e:  # noqa: BLE001 - el reporte sigue con lo demás
            self.missing.append(what)
            print(f"[report] {what}: {type(e).__name__}: {e}", file=sys.stderr)


def summary(r: Report):
    q = data.quality()
    vol = data.volumes()
    period = ""
    if "from" in q and q["from"].notna().any():
        period = f" Datos capturados del {dia(q['from'].min(), True)} al {dia(q['to'].max(), True)}."
    r.add(f"""
#### Resumen

La capa de ingesta guardó **{fmt(q.raw.sum())} eventos crudos**, que la capa analítica convirtió en **{fmt(q.curated.sum())} documentos limpios**
({fmt(100 * q.curated.sum() / q.raw.sum(), 1)} %) y descartó {fmt(q.discarded.sum())} entre duplicados, versiones anteriores y eventos sin interés analítico.{period}
""")
    r.add(md_table(q, ["source", "raw", "curated", "discarded", "entity_rate"],
                   {"source": "Fuente", "raw": "Crudos", "curated": "Limpios", "discarded": "Descartados", "entity_rate": "Ligados a una entidad"},
                   {"source": lambda s: SOURCES.get(s, s), "raw": fmt, "curated": fmt, "discarded": fmt, "entity_rate": lambda v: f"{100 * v:.1f} %"}))
    r.figure(charts.quality_bars(q), "00_calidad", q, "Eventos crudos limpios y descartados por fuente")
    al = data.insight("alerts")
    spk = data.insight("insight_spikes")
    stages = pd.DataFrame({
        "etapa": ["Eventos crudos (raw)", "Documentos limpios (curated)", "Temas por ventana", "Episodios de pico", "Alertas"],
        "registros": [q.raw.sum(), q.curated.sum(), vol["topic_windows"], len(spk), max(len(al), 1)],
    })
    r.figure(charts.lifecycle_funnel(stages), "00_ciclo_de_vida", stages, "Volumen en cada etapa del ciclo de vida del dato")


def q1_spikes(r: Report):
    sp = data.insight("insight_spikes")
    allsp = sp[sp.source == "all"].sort_values("peak_z", ascending=False)
    top = allsp.iloc[0]
    multi = int((allsp.head(10).sources_up.apply(len) > 1).sum())
    r.add(f"""
#### 1. Narrativas con aumentos extraordinarios

Se detectaron **{fmt(len(allsp))} episodios de pico** en la semana ({fmt((allsp.kind == 'entity').sum())} de entidades y {fmt((allsp.kind == 'hashtag').sum())} de hashtags).
El más fuerte fue **{top.topic}**, con un z-score de **{top.peak_z:.1f}** el {pd.Timestamp(top.start).day} de {MESES[pd.Timestamp(top.start).month - 1]} a las {pd.Timestamp(top.start):%H:%M} UTC:
{fmt(top.peak_events)} eventos en 15 minutos contra una línea base de {top.baseline_at_peak:.1f}. {multi} de los 10 picos principales subieron en más de una fuente a la vez.
""")
    r.figure(charts.spikes_bar(sp), "01_picos", allsp.head(30).assign(sources_up=allsp.sources_up.apply(", ".join)), "Picos más extraordinarios")
    r.add(md_table(allsp.head(10), ["topic", "start", "windows", "peak_z", "peak_events", "sources_up"],
                   {"topic": "Tema", "start": "Inicio (UTC)", "windows": "Ventanas de 15 min", "peak_z": "z máx.", "peak_events": "Eventos en el pico", "sources_up": "Fuentes"},
                   {"start": dia_hora, "peak_z": lambda v: f"{v:.1f}", "peak_events": fmt,
                    "sources_up": lambda v: ", ".join(SOURCES.get(x, x) for x in v)}))
    series = data.topic_series(top.topic, days=3)
    if not series.empty:
        r.figure(charts.topic_timeline(series, top.topic), "01_pico_principal", series, f"Serie de {top.topic} contra su línea base")


def q2_coordination(r: Report):
    cl = data.insight("insight_clusters").sort_values("score", ascending=False)
    acc = data.insight("insight_accounts")
    big = int((cl.authors >= 10).sum())
    # analysis.py guarda solo los 500 grupos con mayor puntuación: con 500, son esos y no el total
    which, sep = (f"Entre los **{fmt(len(cl))} grupos con mayor puntuación**", ",") if len(cl) >= 500 else (f"Hay **{fmt(len(cl))} grupos**", ";")
    r.add(f"""
#### 2. Publicaciones casi idénticas en intervalos cortos

{which} de 3 o más publicaciones casi idénticas de 2 o más cuentas{sep} **{fmt(big)}** reúnen a 10 cuentas o más.
El {fmt(100 * cl.exact_copy.mean(), 0)} % son copias exactas del mismo texto y la mitad de los grupos duró menos de {fmt(cl.span_s.median() / 60, 1)} minutos.
El grupo más fuerte juntó a **{fmt(cl.iloc[0].authors)} cuentas** con {fmt(cl.iloc[0]['size'])} publicaciones en {fmt(cl.iloc[0].span_s / 60, 1)} minutos.
{fmt(len(acc))} seudónimos aparecen en dos o más grupos.
""")
    r.figure(charts.clusters_scatter(cl), "02_coordinacion", cl.drop(columns=["members", "posts"], errors="ignore").head(300), "Grupos de casi-duplicados")
    r.add(md_table(cl.head(10), ["first_seen", "authors", "size", "variants", "span_s", "hashtags"],
                   {"first_seen": "Primer post (UTC)", "authors": "Cuentas", "size": "Posts", "variants": "Variantes", "span_s": "Duración", "hashtags": "Hashtags"},
                   {"first_seen": dia_hora, "span_s": lambda v: f"{v / 60:.1f} min",
                    "hashtags": lambda h: " ".join("#" + x for x in list(h)[:5]) or "—"}))
    comm = data.account_communities()
    if not comm.empty:
        r.add(f"En el grafo, las cuentas que comparten grupos forman **{fmt(len(comm))} componentes** de 3 o más cuentas (WCC); "
              f"el mayor tiene {fmt(comm.accounts.max())} cuentas.")


def q3_wikipedia(r: Report):
    w = data.insight("insight_edit_wars").sort_values("score", ascending=False)
    top = w.iloc[0]
    r.add(f"""
#### 3. Artículos con picos de ediciones y reversiones

**{fmt(len(w))} artículos** tuvieron al menos 10 ediciones humanas y 2 reversiones en la semana. El más disputado fue **{top.title}** ({top.wiki}):
{fmt(top.reverts)} de {fmt(top.edits)} ediciones fueron reversiones ({100 * top.revert_rate:.0f} %), con {fmt(top.peak_edits)} ediciones en su hora pico
y {100 * top.anon_rate:.0f} % de ediciones anónimas.
""")
    r.figure(charts.edit_wars_bar(w), "03_wikipedia", w.head(50).drop(columns=["entities"], errors="ignore"), "Artículos de Wikipedia en disputa")
    r.add(md_table(w.head(10), ["wiki", "title", "edits", "reverts", "revert_rate", "anon_rate", "score"],
                   {"wiki": "Wiki", "title": "Artículo", "edits": "Ediciones", "reverts": "Reversiones", "revert_rate": "Tasa", "anon_rate": "Anónimas", "score": "Puntuación"},
                   {"edits": fmt, "reverts": fmt, "revert_rate": lambda v: f"{100 * v:.0f} %", "anon_rate": lambda v: f"{100 * v:.0f} %", "score": lambda v: f"{v:.1f}"}))


def q4_cross(r: Report):
    cx = data.insight("insight_cross")
    counts = cx.pattern.value_counts()
    share = lambda p: 100 * counts.get(p, 0) / len(cx)
    r.add(f"""
#### 4. Coincidencia entre plataformas

Se correlacionaron las series horarias de **{fmt(len(cx))} entidades** con actividad en redes durante al menos 12 horas.
En el {share('Noticia → redes'):.0f} % las noticias anteceden a las redes (una explicación orgánica); en el {share('Redes → Wikipedia'):.0f} %
Wikipedia reacciona después de las redes, y en el {share('Sin relación clara'):.0f} % no hay una relación clara.
""")
    r.figure(charts.patterns_bar(cx), "04_entre_plataformas", cx, "Patrón dominante por entidad")
    lead = cx[cx.pattern == "Redes → Wikipedia"].sort_values("r_social_wiki", ascending=False).head(10)
    if not lead.empty:
        r.add("Entidades donde Wikipedia sigue más de cerca a las redes:\n\n" + md_table(
            lead, ["topic", "r_social_wiki", "lag_social_wiki", "r_news_social", "social_events", "wiki_events"],
            {"topic": "Entidad", "r_social_wiki": "r redes→wiki", "lag_social_wiki": "Desfase (h)", "r_news_social": "r noticias→redes",
             "social_events": "Eventos en redes", "wiki_events": "Ediciones"},
            {"r_social_wiki": lambda v: f"{v:.2f}", "r_news_social": lambda v: f"{v:.2f}" if pd.notna(v) else "—", "social_events": fmt, "wiki_events": fmt}))
        h = data.entity_hourly(lead.iloc[0].qid)
        if not h.empty:
            r.figure(charts.entity_overlay(h, lead.iloc[0].topic), "04_entidad", h, f"Series de {lead.iloc[0].topic}")


def q5_news(r: Report):
    t = data.insight("insight_news_trend")
    if t.empty or "tone_slope" not in t:
        # La pendiente pide al menos 3 días de datos por país: con menos, la sección lo dice en vez de fallar
        r.add("#### 5. Tono de la cobertura por país\n\nLa tendencia del tono necesita al menos 3 días de datos por país; "
              "en esta corrida todavía no hay suficientes.")
    else:
        worst = t.sort_values("tone_slope").iloc[0]
        r.add(f"""
#### 5. Tono de la cobertura por país

Se midió la tendencia del tono en **{fmt(len(t))} países** con al menos 200 eventos y 3 días de datos. El mayor deterioro fue en
**{worst.place_country}**: el tono promedio cambió {worst.tone_slope:+.2f} puntos por día (promedio de la semana {worst.tone:.2f};
{100 * worst.material_conflict:.0f} % de los eventos fueron de conflicto material).
""")
        r.figure(charts.tone_slope_bar(t), "05_noticias", t, "Cambio del tono de la cobertura por país")
    media = data.media_coverage()
    if not media.empty:
        r.add("Medios que cubren más entidades (Neo4j):\n\n" + md_table(media.head(10), ["domain", "entities", "events", "tone"],
              {"domain": "Medio", "entities": "Entidades", "events": "Eventos", "tone": "Tono"}, {"events": fmt, "tone": lambda v: f"{v:.2f}"}))


def q6_graph(r: Report):
    pr, comm = data.hashtag_centrality()
    if pr.empty:
        return
    r.add(f"""
#### 6. Centralidad y comunidades de hashtags

Sobre el grafo de co-ocurrencia de hashtags (aristas con 3 o más posts), PageRank ubica a **#{pr.iloc[0].hashtag}** como el hashtag que conecta más conversaciones.
Louvain separa **{fmt(len(comm))} comunidades** de 3 o más hashtags, cada una una narrativa distinta.
""")
    r.figure(charts.ranking_bar(pr.assign(hashtag="#" + pr.hashtag), "hashtag", "score", "Hashtags más centrales", "PageRank ponderado por co-ocurrencias", "PageRank", fmt=",.1f"),
             "06_grafo", pr, "Hashtags más centrales")
    if not comm.empty:
        r.add(md_table(comm.head(8), ["community", "size", "sample"], {"community": "Comunidad", "size": "Hashtags", "sample": "Ejemplos"},
                       {"sample": lambda t: " ".join("#" + x for x in list(t)[:8])}))


def q7_alerts(r: Report):
    al = data.alerts().sort_values("score", ascending=False)
    # Cassandra guarda la evidencia sin el número de señales activas: se cuenta de las señales que trae
    if "signals" not in al:
        al["signals"] = sum((al[c].fillna(0) > 0).astype(int) for c in ("s_peak", "s_coord", "s_wiki", "s_organic") if c in al)
    for c in ("peak_z", "cl_authors", "war_article"):  # la evidencia omite las señales que no aplican
        if c not in al:
            al[c] = None
    kinds = al.kind.map(charts.KIND_NAMES).value_counts()
    r.add(f"""
#### 7. Temas para revisión humana

La combinación de señales produjo **{fmt(len(al))} alertas** en la semana: """ + ", ".join(f"{v} de {k.lower()}" for k, v in kinds.items()) + ".")
    r.figure(charts.alerts_bar(al), "07_alertas", al, "Temas para revisión humana")
    r.add(md_table(al.head(10), ["day", "topic", "kind", "score", "signals", "peak_z", "cl_authors", "war_article"],
                   {"day": "Día", "topic": "Tema", "kind": "Señal principal", "score": "Puntuación", "signals": "Señales", "peak_z": "z máx.",
                    "cl_authors": "Cuentas en el grupo", "war_article": "Artículo en disputa"},
                   {"day": dia, "kind": lambda k: charts.KIND_NAMES.get(k, k), "score": lambda v: f"{v:.2f}",
                    "peak_z": lambda v: f"{v:.1f}" if pd.notna(v) else "—", "cl_authors": lambda v: fmt(v) if pd.notna(v) and v else "—",
                    "war_article": lambda v: v or "—"}))


TEXT_FIELDS = re.compile(r'"(text|content|title_text|spoiler_text)"\s*:\s*"(\\.|[^"\\])*"')
DID = re.compile(r"did:(plc|web):[A-Za-z0-9._:%-]+")


def no_accounts(text, where):
    """Última barrera antes del repositorio: ningún identificador real de Bluesky sale publicado."""
    if n := len(DID.findall(text)):
        print(f"[report] AVISO: {n} identificador(es) de cuenta en {where}; reemplazados por [cuenta omitida]")
    return DID.sub("[cuenta omitida]", text)


def lineage_doc(r: Report):
    lin = data.lineage()
    names = {"post": "Post de una red social → alerta", "wiki": "Edición de Wikipedia → artículo en disputa", "news": "Noticia de GDELT → tono del país"}
    out = ["# Trazabilidad del dato", "",
           f"Generado el {dia_hora(datetime.now(timezone.utc))} UTC por `dashboard/report.py`. Cada cadena sigue un evento real desde la capa de "
           "ingesta hasta la información estratégica. Las cuentas aparecen con el seudónimo de curated; en esta copia del repositorio "
           "además se omite el texto de las publicaciones, porque su autor podría borrarlas después (derecho al olvido).", ""]
    for chain, title in names.items():
        steps = lin[lin.chain == chain].sort_values("stage")
        if steps.empty:
            continue
        out += [f"## {title}", ""]
        for s in steps.itertuples():
            doc = json.dumps(json.loads(TEXT_FIELDS.sub(lambda m: f'"{m.group(1)}": "[omitido en el repositorio]"', s.doc)), ensure_ascii=False, indent=2)
            out += [f"### {s.stage.split('-', 1)[1].replace('_', ' ').capitalize()} · `{s.location}`", "", "```json", doc, "```", ""]
    (OUT / "trazabilidad.md").write_text("\n".join(out), encoding="utf-8")
    r.add("#### Trazabilidad\n\nLas cadenas completas, etapa por etapa, están en [`docs/resultados/trazabilidad.md`](docs/resultados/trazabilidad.md).")


def main():
    charts.set_mode("light")  # el README se ve sobre fondo claro
    r = Report()
    if os.environ.get("TW_SAMPLE") == "1":
        r.add("> **DATOS SINTÉTICOS (TW_SAMPLE=1).** Este bloque es una prueba del formato; las cifras no son reales.")
    r.add(f"<sub>Generado el {dia(datetime.now(timezone.utc), True)} a las {datetime.now(timezone.utc):%H:%M} UTC con `dashboard/report.py` sobre la ventana de 7 días del clúster.</sub>")
    for what, fn in [("resumen", summary), ("picos", q1_spikes), ("coordinación", q2_coordination), ("Wikipedia", q3_wikipedia),
                     ("entre plataformas", q4_cross), ("noticias", q5_news), ("grafo", q6_graph), ("alertas", q7_alerts), ("trazabilidad", lineage_doc)]:
        r.safe(what, lambda fn=fn: fn(r))
    if r.missing:
        r.add("> Sin datos suficientes en esta corrida para: " + ", ".join(r.missing) + ".")
    for f in [*OUT.glob("*.csv"), *OUT.glob("*.md")]:
        f.write_text(no_accounts(f.read_text(encoding="utf-8"), f.name), encoding="utf-8")
    block = no_accounts(f"{START}\n\n" + "\n".join(r.parts) + f"\n{END}", "README")
    readme = REPO / "README.md"
    text = readme.read_text(encoding="utf-8")
    if START in text and END in text:
        text = re.sub(re.escape(START) + r".*?" + re.escape(END), lambda _: block, text, flags=re.S)
        readme.write_text(text, encoding="utf-8")
        print(f"[report] README actualizado; {len(list(OUT.glob('*.png')))} gráficas en {OUT}")
    else:
        (OUT / "resultados.md").write_text(block, encoding="utf-8")
        print(f"[report] el README no tiene marcadores; resultado en {OUT / 'resultados.md'}")


if __name__ == "__main__":
    main()
