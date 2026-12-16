"""Limpieza: duplicados, tipos, inconsistencias y seudonimización de cada fuente.

Cada función recibe los documentos crudos de raw.<fuente> ({_id, received_at, data}) y devuelve
un DataFrame plano, sin identificadores personales en claro. Son funciones puras: las pruebas
las llaman con datos de ejemplo, sin bases de datos.
"""
from pyspark.sql import DataFrame, Window, functions as F, types as T

from common import domain, fold, key, pseudonym

S, L, I, B, D, TS = T.StringType(), T.LongType(), T.IntegerType(), T.BooleanType(), T.DoubleType(), T.TimestampType()


def struct(**fields):
    return T.StructType([T.StructField(k, v) for k, v in fields.items()])


def raw_schema(data):
    return struct(_id=S, received_at=TS, data=data)


# ------------------------------------------------------------------ Esquemas de lectura
# Solo los campos que se usan: MongoDB no manda el resto.

FEATURE = struct(**{"$type": S, "tag": S, "uri": S, "did": S})
BLUESKY = raw_schema(struct(
    did=S, time_us=L, kind=S,
    commit=struct(
        rev=S, operation=S, collection=S, rkey=S,
        record=struct(
            text=S, createdAt=S, langs=T.ArrayType(S),
            facets=T.ArrayType(struct(features=T.ArrayType(FEATURE))),
            reply=struct(parent=struct(uri=S)),
            labels=struct(values=T.ArrayType(struct(val=S))),
        ),
    ),
    account=struct(active=B, status=S),
))

WIKIMEDIA = raw_schema(struct(
    meta=struct(id=S, dt=S, domain=S),
    type=S, namespace=I, title=S, comment=S, timestamp=L, user=S, bot=B, minor=B,
    length=struct(old=L, new=L), revision=struct(old=L, new=L),
    wiki=S, log_type=S, log_action=S,
))

MASTODON = raw_schema(struct(
    instance=S,
    status=struct(
        uri=S, created_at=S, edited_at=S, content=S, language=S, sensitive=B, spoiler_text=S,
        visibility=S, replies_count=L, reblogs_count=L, favourites_count=L,
        tags=T.ArrayType(struct(name=S)),
        mentions=T.ArrayType(struct(url=S)),
        card=struct(url=S),
        account=struct(url=S, bot=B, created_at=S, followers_count=L, statuses_count=L),
    ),
))

GDELT_COLUMNS = [
    "GLOBALEVENTID", "SQLDATE", "IsRootEvent", "EventCode", "EventBaseCode", "EventRootCode", "QuadClass",
    "GoldsteinScale", "NumMentions", "NumSources", "NumArticles", "AvgTone",
    "Actor1Name", "Actor1CountryCode", "Actor1Type1Code", "Actor2Name", "Actor2CountryCode", "Actor2Type1Code",
    "ActionGeo_Type", "ActionGeo_FullName", "ActionGeo_CountryCode", "ActionGeo_Lat", "ActionGeo_Long",
    "DATEADDED", "SOURCEURL",
]
GDELT = raw_schema(struct(**{c: S for c in GDELT_COLUMNS}))

SCHEMAS = {"bluesky": BLUESKY, "wikimedia": WIKIMEDIA, "mastodon": MASTODON, "gdelt": GDELT}

# Comentarios de reversión en los idiomas más editados
REVERT = (
    r"(?i)(\brevert|\brv\b|\brvv\b|\bundid\b|\bundo\b|deshecha|deshice|deshacer|revertid|"
    r"annul|rückgängig|zurückgesetzt|révoqu|ripristin|annullat|desfeit|reverti|"
    r"取り消し|差し戻し|отмена|откат)"
)
IP = r"^(\d{1,3}\.){3}\d{1,3}$|^[0-9a-fA-F:]+:[0-9a-fA-F:]+$"


def blank_to_null(c):
    return F.when(F.trim(c) != "", F.trim(c))


def lang(c):
    """'en-US', 'EN', 'pt_BR' -> 'en', 'en', 'pt'."""
    return F.when(c.isNotNull(), F.nullif(F.regexp_extract(F.lower(c), r"^([a-z]{2,3})", 1), F.lit("")))


def strip_html(c):
    """Texto plano a partir del HTML de Mastodon."""
    text = F.regexp_replace(c, r"(?i)<br\s*/?>|</p>", " ")
    text = F.regexp_replace(text, r"<[^>]+>", "")
    for entity, char in [("&lt;", "<"), ("&gt;", ">"), ("&quot;", '"'), ("&#39;", "'"), ("&nbsp;", " "), ("&amp;", "&")]:
        text = F.regexp_replace(text, entity, char)
    return F.trim(F.regexp_replace(text, r"\s+", " "))


def tags_from_text(text):
    """Hashtags escritos en el texto, para los clientes que no los marcan como facet."""
    return F.expr(f"regexp_extract_all({text}, '#([\\\\p{{L}}\\\\p{{N}}_]+)', 1)")


def arr(c):
    """Arreglo de texto vacío en lugar de nulo."""
    return F.coalesce(c, F.array().cast("array<string>"))


# ------------------------------------------------------------------ Bluesky

def clean_bluesky(raw: DataFrame) -> DataFrame:
    """Una fila por post con su versión más reciente (creación, edición o borrado)."""
    d = raw.select("_id", "received_at", "data.*")
    posts = d.where((F.col("kind") == "commit") & (F.col("commit.collection") == "app.bsky.feed.post"))

    # Duplicados y versiones: queda la última `rev` de cada post. Un borrado posterior gana.
    latest = Window.partitionBy("did", "commit.rkey").orderBy(F.desc("commit.rev"), F.desc("time_us"))
    posts = posts.withColumn("_n", F.row_number().over(latest)).withColumn(
        "versions", F.count("*").over(Window.partitionBy("did", "commit.rkey"))
    ).where("_n = 1")

    rec = F.col("commit.record")
    deleted = F.col("commit.operation") == "delete"
    # Un facet sin features volvería nulo todo el flatten
    facets = F.filter(rec["facets"], lambda f: f["features"].isNotNull())
    features = F.flatten(F.transform(facets, lambda f: f["features"]))
    of_type = lambda t: F.filter(features, lambda x: x["$type"] == f"app.bsky.richtext.facet#{t}")
    ts = F.expr("timestamp_micros(time_us)")
    created = rec["createdAt"].cast("timestamp")
    text = F.when(~deleted, rec["text"])
    hashtags = F.array_union(
        arr(F.transform(of_type("tag"), lambda x: key(x["tag"]))),
        arr(F.transform(tags_from_text("commit.record.text"), key)),
    )

    return posts.select(
        F.concat(pseudonym(F.col("did")), F.lit("/"), F.col("commit.rkey")).alias("_id"),
        F.col("_id").alias("raw_id"),
        F.lit("bluesky").alias("source"),
        pseudonym(F.col("did")).alias("author"),
        ts.alias("ts"),
        # La fecha la escribe el cliente y a veces está mal: si se aleja más de un día de la
        # del servidor, se descarta y se marca.
        F.when(F.abs(created.cast("long") - ts.cast("long")) <= 86400, created).alias("created_at"),
        (F.abs(created.cast("long") - ts.cast("long")) > 86400).alias("clock_skew"),
        F.col("received_at"),
        deleted.alias("deleted"),
        text.alias("text"),
        lang(F.element_at(rec["langs"], 1)).alias("lang"),
        F.filter(F.array_distinct(hashtags), lambda h: h != "").alias("hashtags"),
        arr(F.array_distinct(F.transform(of_type("mention"), lambda x: pseudonym(x["did"])))).alias("mentions"),
        arr(F.array_distinct(F.filter(F.transform(of_type("link"), lambda x: domain(x["uri"])), lambda x: x.isNotNull()))).alias("domains"),
        rec["reply"].isNotNull().alias("is_reply"),
        pseudonym(F.nullif(F.regexp_extract(rec["reply"]["parent"]["uri"], r"^at://([^/]+)/", 1), F.lit(""))).alias("parent_author"),
        arr(F.transform(rec["labels"]["values"], lambda v: v["val"])).alias("labels"),
        F.col("versions"),
    ).withColumn("text_len", F.length("text")).withColumn("instance", F.lit(None).cast(S))


def bluesky_gone_accounts(raw: DataFrame) -> DataFrame:
    """Seudónimos de cuentas eliminadas o dadas de baja: su texto se borra también en curated."""
    d = raw.select("data.*")
    return (
        d.where((F.col("kind") == "account") & F.col("account.status").isin("deleted", "takendown"))
        .select(pseudonym(F.col("did")).alias("author"))
        .distinct()
    )


# ------------------------------------------------------------------ Mastodon

def clean_mastodon(raw: DataFrame) -> DataFrame:
    """Un post llega por varias instancias y con cada edición: queda una fila por `uri`."""
    s = F.col("status")
    d = raw.select("_id", "received_at", "data.instance", "data.status")
    d = d.withColumn("ts", s["created_at"].cast("timestamp")).withColumn(
        "version", F.coalesce(s["edited_at"].cast("timestamp"), F.col("ts"))
    )
    by_post = Window.partitionBy(s["uri"])
    d = (
        d.withColumn("_n", F.row_number().over(by_post.orderBy(F.desc("version"), F.desc("received_at"))))
        .withColumn("versions", F.size(F.collect_set("version").over(by_post)))
        .withColumn("seen_on", F.array_sort(F.collect_set("instance").over(by_post)))
        .where("_n = 1")
    )

    text = strip_html(s["content"])
    hashtags = arr(F.transform(s["tags"], lambda t: key(t["name"])))
    return d.select(
        pseudonym(s["uri"]).alias("_id"),
        F.col("_id").alias("raw_id"),
        F.lit("mastodon").alias("source"),
        pseudonym(s["account"]["url"]).alias("author"),
        F.col("ts"),
        F.col("ts").alias("created_at"),
        F.lit(False).alias("clock_skew"),
        F.col("received_at"),
        F.lit(False).alias("deleted"),
        F.when(text != "", text).alias("text"),
        lang(s["language"]).alias("lang"),
        F.filter(F.array_distinct(hashtags), lambda h: h != "").alias("hashtags"),
        arr(F.array_distinct(F.transform(s["mentions"], lambda m: pseudonym(m["url"])))).alias("mentions"),
        F.filter(F.array(domain(s["card"]["url"])), lambda x: x.isNotNull()).alias("domains"),
        F.lit(None).cast(B).alias("is_reply"),
        F.lit(None).cast(S).alias("parent_author"),
        arr(F.when(s["sensitive"], F.array(F.lit("sensitive")))).alias("labels"),
        F.col("versions"),
        domain(s["uri"]).alias("instance"),
        F.col("seen_on"),
        s["account"]["bot"].alias("author_bot"),
        s["account"]["created_at"].cast("timestamp").alias("author_created_at"),
        s["account"]["followers_count"].alias("author_followers"),
        s["replies_count"].alias("replies"),
        s["reblogs_count"].alias("reblogs"),
        s["favourites_count"].alias("favourites"),
    ).withColumn("text_len", F.length("text"))


# ------------------------------------------------------------------ Wikimedia

def clean_wikimedia(raw: DataFrame) -> DataFrame:
    d = raw.dropDuplicates(["_id"]).select("_id", "received_at", "data.*")
    # categorize repite cada edición como "se agregó a la categoría X"; canary son pruebas de Wikimedia
    d = d.where(F.col("type").isin("edit", "new", "log") & (F.col("meta.domain") != "canary"))
    old, new = F.col("length.old"), F.col("length.new")
    return d.select(
        F.col("_id"),
        F.col("_id").alias("raw_id"),
        F.col("wiki"),
        F.col("type"),
        F.col("log_type"),
        F.col("namespace"),
        F.col("title"),
        F.when(F.col("namespace") == 0, key(F.col("title"))).alias("title_key"),
        F.coalesce(F.timestamp_seconds("timestamp"), F.col("meta.dt").cast("timestamp")).alias("ts"),
        F.col("received_at"),
        pseudonym(F.col("user")).alias("editor"),
        # Ediciones sin cuenta: IP o cuenta temporal (empieza con ~)
        F.coalesce(F.col("user").rlike(IP) | F.col("user").startswith("~"), F.lit(False)).alias("anon"),
        F.coalesce(F.col("bot"), F.lit(False)).alias("bot"),
        F.coalesce(F.col("minor"), F.lit(False)).alias("minor"),
        old.alias("len_old"),
        new.alias("len_new"),
        (F.coalesce(new, F.lit(0)) - F.coalesce(old, F.lit(0))).alias("delta"),
        F.col("revision.old").alias("rev_old"),
        F.col("revision.new").alias("rev_new"),
        ((F.col("type") == "edit") & F.coalesce(F.col("comment").rlike(REVERT), F.lit(False))).alias("is_revert"),
    )


# ------------------------------------------------------------------ GDELT

def clean_gdelt(raw: DataFrame) -> DataFrame:
    d = raw.dropDuplicates(["_id"]).select("_id", "received_at", "data.*")
    c = lambda name: blank_to_null(F.col(name))
    num = lambda name, t: c(name).cast(t)
    lat, lon = num("ActionGeo_Lat", D), num("ActionGeo_Long", D)
    return d.select(
        F.col("_id"),
        F.col("_id").alias("raw_id"),
        F.to_date(c("SQLDATE"), "yyyyMMdd").alias("event_date"),
        F.to_timestamp(c("DATEADDED"), "yyyyMMddHHmmss").alias("ts"),
        F.col("received_at"),
        (c("IsRootEvent") == "1").alias("is_root"),
        c("EventCode").alias("event_code"),
        c("EventBaseCode").alias("base_code"),
        c("EventRootCode").alias("root_code"),
        num("QuadClass", I).alias("quad_class"),
        num("GoldsteinScale", D).alias("goldstein"),
        num("AvgTone", D).alias("avg_tone"),
        num("NumMentions", I).alias("mentions"),
        num("NumSources", I).alias("sources"),
        num("NumArticles", I).alias("articles"),
        c("Actor1Name").alias("actor1"),
        c("Actor1CountryCode").alias("actor1_country"),
        c("Actor1Type1Code").alias("actor1_type"),
        c("Actor2Name").alias("actor2"),
        c("Actor2CountryCode").alias("actor2_country"),
        c("Actor2Type1Code").alias("actor2_type"),
        c("ActionGeo_FullName").alias("place"),
        c("ActionGeo_CountryCode").alias("place_fips"),
        # Coordenadas fuera de rango o (0, 0) son errores de geocodificación
        F.when(lat.between(-90, 90) & lon.between(-180, 180) & ~((lat == 0) & (lon == 0)), lat).alias("lat"),
        F.when(lat.between(-90, 90) & lon.between(-180, 180) & ~((lat == 0) & (lon == 0)), lon).alias("lon"),
        c("SOURCEURL").alias("source_url"),
        domain(c("SOURCEURL")).alias("domain"),
    )


CLEANERS = {"bluesky": clean_bluesky, "wikimedia": clean_wikimedia, "mastodon": clean_mastodon, "gdelt": clean_gdelt}
