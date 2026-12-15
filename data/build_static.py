"""Descarga los datasets estáticos de enriquecimiento y los guarda en data/static/.

Se corre una sola vez, con internet; los CSV resultantes se suben al repositorio para que
el procesamiento funcione sin conexión.

    python3 data/build_static.py
"""
import csv
import io
import json
import time
import urllib.parse
import urllib.request
from pathlib import Path

OUT = Path(__file__).parent / "static"
UA = {"User-Agent": "TruthWatch/1.0 (proyecto escolar)"}
LANGS = ["en", "es", "pt", "fr", "de", "it", "ja"]


def get(url, **params):
    if params:
        url += "?" + urllib.parse.urlencode(params)
    for attempt in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r:
                return r.read().decode("utf-8")
        except Exception:
            if attempt == 3:
                raise
            time.sleep(5 * (attempt + 1))


def write(name, header, rows):
    rows = sorted(set(map(tuple, rows)))
    with open(OUT / name, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"{name}: {len(rows)} filas")


def gdelt_lookups():
    """Tablas de códigos oficiales de GDELT: CAMEO y FIPS."""
    base = "https://www.gdeltproject.org/data/lookups/"
    tables = {
        "cameo_events.csv": ("CAMEO.eventcodes.txt", ["code", "description"]),
        "cameo_countries.csv": ("CAMEO.country.txt", ["code", "name"]),
        "cameo_types.csv": ("CAMEO.type.txt", ["code", "label"]),
        "fips_countries.csv": ("FIPS.country.txt", ["fips", "name"]),
    }
    for name, (src, header) in tables.items():
        lines = [l.split("\t") for l in get(base + src).splitlines() if "\t" in l]
        if lines and lines[0][0].upper() in ("CODE", "CAMEOEVENTCODE"):
            lines = lines[1:]
        write(name, header, [(a.strip(), b.strip()) for a, b, *_ in lines])


def sparql(query):
    text = get("https://query.wikidata.org/sparql", query=query, format="json")
    return json.loads(text)["results"]["bindings"]


def countries():
    """Países con sus códigos FIPS, ISO y región, para unir GDELT con nombres y continentes."""
    rows = sparql("""
      SELECT ?c ?iso2 ?iso3 ?fips ?label ?contLabel WHERE {
        ?c wdt:P31 wd:Q6256; wdt:P297 ?iso2.
        OPTIONAL { ?c wdt:P298 ?iso3 }
        OPTIONAL { ?c wdt:P901 ?fips }
        OPTIONAL { ?c wdt:P30 ?cont. ?cont rdfs:label ?contLabel FILTER(lang(?contLabel) = "es") }
        ?c rdfs:label ?label FILTER(lang(?label) = "es")
      }""")
    v = lambda r, k: r.get(k, {}).get("value", "")
    write(
        "countries.csv",
        ["qid", "iso2", "iso3", "fips", "name", "continent"],
        [(v(r, "c").rsplit("/", 1)[1], v(r, "iso2"), v(r, "iso3"), v(r, "fips"), v(r, "label"), v(r, "contLabel")) for r in rows],
    )


def entities():
    """Diccionario de entidades (nombre en varios idiomas -> entidad canónica).

    Es la llave común entre fuentes: un hashtag, un título de Wikipedia y un actor de GDELT
    que nombran lo mismo quedan unidos por el mismo qid."""
    langs = ", ".join(f'"{l}"' for l in LANGS)
    groups = {
        "pais": "?e wdt:P31 wd:Q6256.",
        "capital": "?c wdt:P31 wd:Q6256; wdt:P36 ?e.",
        "jefe_estado": "?c wdt:P31 wd:Q6256; p:P35 ?st. ?st ps:P35 ?e. FILTER NOT EXISTS { ?st pq:P582 [] }",
        "jefe_gobierno": "?c wdt:P31 wd:Q6256; p:P6 ?st. ?st ps:P6 ?e. FILTER NOT EXISTS { ?st pq:P582 [] }",
        "organizacion": "VALUES ?e { wd:Q1065 wd:Q458 wd:Q7184 wd:Q7825 wd:Q7809 wd:Q7804 wd:Q7164 wd:Q8908 wd:Q37143 wd:Q81299 wd:Q7159 wd:Q170481 wd:Q41550 wd:Q1043527 wd:Q1137381 }",
        "empresa": "VALUES ?e { wd:Q95 wd:Q312 wd:Q380 wd:Q2283 wd:Q3884 wd:Q478214 wd:Q918 wd:Q182477 wd:Q21708200 wd:Q116758847 wd:Q66 }",
    }
    out = []
    for kind, pattern in groups.items():
        rows = sparql(f"""
          SELECT DISTINCT ?e ?main ?name WHERE {{
            {pattern}
            ?e rdfs:label ?main FILTER(lang(?main) = "en")
            {{ ?e rdfs:label ?name }} UNION {{ ?e skos:altLabel ?name }}
            FILTER(lang(?name) IN ({langs}))
          }}""")
        for r in rows:
            out.append((r["e"]["value"].rsplit("/", 1)[1], r["main"]["value"], kind, r["name"]["value"]))
        time.sleep(2)  # límite de uso del servicio de consultas
    write("entities.csv", ["qid", "label", "kind", "alias"], out)


def wikis():
    """Cada wiki (enwiki, eswiki, ...) con su idioma y proyecto, desde la sitematrix de Wikimedia."""
    data = json.loads(get("https://meta.wikimedia.org/w/api.php", action="sitematrix", format="json"))["sitematrix"]
    rows = []
    for key, lang in data.items():
        if key in ("count", "specials"):
            continue
        for site in lang.get("site", []):
            rows.append((site["dbname"], lang["code"], lang.get("localname", lang.get("name", "")), site["code"]))
    for site in data["specials"]:
        rows.append((site["dbname"], "", "", site["code"]))
    write("wikis.csv", ["wiki", "lang", "lang_name", "project"], rows)


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    gdelt_lookups()
    countries()
    wikis()
    entities()
