# Trazabilidad del dato

Generado el 18 dic 04:04 UTC por `dashboard/report.py`. Cada cadena sigue un evento real desde la capa de ingesta hasta la información estratégica. Las cuentas aparecen con el seudónimo de curated; en esta copia del repositorio además se omite el texto de las publicaciones, porque su autor podría borrarlas después (derecho al olvido).

## Post de una red social → alerta

### Raw · `raw.bluesky`

```json
{
  "_id": "seudonimo:1c5e1b3ecbd5392ef9cc/3n4rw65v74r2b/3n4rw65vczr2b",
  "data": {
    "did": "seudonimo:1c5e1b3ecbd5392ef9cc",
    "time_us": 1797422477605264,
    "cursor": 28848943394,
    "kind": "commit",
    "commit": {
      "rev": "3n4rw65vczr2b",
      "operation": "create",
      "collection": "app.bsky.feed.post",
      "rkey": "3n4rw65v74r2b",
      "record": {
        "$type": "app.bsky.feed.post",
        "createdAt": "2026-12-16T12:01:16.754770+00:00",
        "embed": {
          "$type": "app.bsky.embed.images",
          "images": [
            {
              "$type": "app.bsky.embed.images#image",
              "alt": "",
              "image": {
                "$type": "blob",
                "mimeType": "image/jpeg",
                "ref": {
                  "$link": "bafkreihuftvahnzu7vpg76atkutzubqffbwvnz4uvm3q7bg2ds2ylplypy"
                },
                "size": 66012
              }
            }
          ]
        },
        "facets": [],
        "langs": [
          "en"
        ],
        "text": "[omitido en el repositorio]"
      },
      "cid": "bafyreigs5wbvek6u63cuechmkgxmxp2byndke3mli5cjzfixc54rhv4cci"
    }
  },
  "received_at": "2026-12-16T12:01:17.673Z",
  "source": "bluesky"
}
```

### Curated · `curated.posts`

```json
{
  "_id": "1c5e1b3ecbd5392ef9cc/3n4rw66khmz24",
  "author": "1c5e1b3ecbd5392ef9cc",
  "clock_skew": false,
  "created_at": "2026-12-16T12:01:17.461Z",
  "deleted": false,
  "domains": [],
  "entities": [],
  "hashtags": [
    "nufc"
  ],
  "is_reply": true,
  "labels": [],
  "lang": "en",
  "lang_name": "English",
  "mentions": [],
  "parent_author": "1c5e1b3ecbd5392ef9cc",
  "processed_at": "2026-12-16T12:24:30.334Z",
  "raw_id": "seudonimo:1c5e1b3ecbd5392ef9cc/3n4rw66khmz24/3n4rw66kjlj24",
  "received_at": "2026-12-16T12:01:17.673Z",
  "source": "bluesky",
  "text": "[omitido en el repositorio]",
  "text_len": 115,
  "ts": "2026-12-16T12:01:17.605Z",
  "versions": 1
}
```

### Topic window · `curated.topic_windows`

```json
{
  "_id": "#nufc|bluesky|202612161200",
  "topic": "#nufc",
  "source": "bluesky",
  "window_start": "2026-12-16T12:00:00.000Z",
  "events": 21,
  "authors": 14,
  "kind": "hashtag"
}
```

### Metric · `cassandra.metrics_by_topic`

```json
{
  "topic": "#nufc",
  "source": "bluesky",
  "window_start": "2026-12-16T12:00:00.000Z",
  "events": 21,
  "authors": 14,
  "baseline": 0.22916666666666666,
  "zscore": 20.770833333333332
}
```

### Alert · `cassandra.alerts_by_day`

```json
{
  "_id": "516c0174-3181-9144-0155-3977c8f33434",
  "day": "2026-12-16",
  "created_at": "2026-12-16T12:00:00.000Z",
  "topic": "#nufc",
  "kind": "coordinacion",
  "score": 0.7,
  "signals": 2,
  "evidence": "{\"peak_z\":24.8,\"peak_at\":\"2026-12-16 12:00\",\"spike_events\":25,\"sources_up\":[\"bluesky\",\"mastodon\"],\"cl_id\":\"918ad274d11b441c\",\"cl_authors\":12,\"cl_score\":13.53,\"s_peak\":1.0,\"s_coord\":1.0,\"s_wiki\":0.0,\"s_organic\":0.0}",
  "s_peak": 1.0,
  "s_coord": 1.0,
  "s_wiki": 0.0,
  "s_organic": 0.0,
  "cl_id": "918ad274d11b441c"
}
```

## Edición de Wikipedia → artículo en disputa

### Raw · `raw.wikimedia`

```json
{
  "_id": "b6096725-f0f4-4ded-9e4c-d6b5adf22a68",
  "data": {
    "$schema": "/mediawiki/recentchange/1.0.0",
    "meta": {
      "uri": "https://en.wikipedia.org/wiki/Header_(association_football)",
      "request_id": "977d4e81-2143-4ceb-9dfe-5e01ec7de9db",
      "id": "b6096725-f0f4-4ded-9e4c-d6b5adf22a68",
      "domain": "en.wikipedia.org",
      "stream": "mediawiki.recentchange",
      "dt": "2026-12-16T22:59:23.024Z",
      "topic": "codfw.mediawiki.recentchange",
      "partition": 0,
      "offset": 2253544726
    },
    "id": 2101996138,
    "type": "edit",
    "namespace": 0,
    "title": "Header (association football)",
    "title_url": "https://en.wikipedia.org/wiki/Header_(association_football)",
    "comment": "[omitido]",
    "timestamp": 1797461960,
    "user": "seudonimo:ca749f42d3611aca8a0c",
    "bot": false,
    "notify_url": "https://en.wikipedia.org/w/index.php?diff=1391947904&oldid=1391947894",
    "minor": true,
    "length": {
      "old": 22429,
      "new": 22685
    },
    "revision": {
      "old": 1391947894,
      "new": 1391947904
    },
    "server_url": "https://en.wikipedia.org",
    "server_name": "en.wikipedia.org",
    "server_script_path": "/w",
    "wiki": "enwiki",
    "parsedcomment": "[omitido]"
  },
  "received_at": "2026-12-16T22:59:23.344Z",
  "source": "wikimedia"
}
```

### Curated · `curated.edits`

```json
{
  "_id": "b6096725-f0f4-4ded-9e4c-d6b5adf22a68",
  "anon": false,
  "bot": false,
  "delta": 256,
  "editor": "ca749f42d3611aca8a0c",
  "entities": [],
  "is_revert": true,
  "lang": "en",
  "lang_name": "English",
  "len_new": 22685,
  "len_old": 22429,
  "minor": true,
  "namespace": 0,
  "processed_at": "2026-12-16T23:25:53.422Z",
  "project": "wiki",
  "raw_id": "b6096725-f0f4-4ded-9e4c-d6b5adf22a68",
  "received_at": "2026-12-16T22:59:23.344Z",
  "rev_new": 1391947904,
  "rev_old": 1391947894,
  "title": "Header (association football)",
  "title_key": "headerassociationfootball",
  "ts": "2026-12-16T22:59:20.000Z",
  "type": "edit",
  "wiki": "enwiki"
}
```

### Article hours · `curated.article_hours`

```json
{
  "_id": "enwiki|Header (association football)|2026121622",
  "anon_edits": 19,
  "bot_edits": 0,
  "bytes_changed": 4684,
  "editors": 11,
  "edits": 35,
  "entities": [],
  "hour": "2026-12-16T22:00:00.000Z",
  "lang": "en",
  "reverts": 15,
  "title": "Header (association football)",
  "wiki": "enwiki"
}
```

### Insight · `curated.insight_edit_wars`

```json
{
  "wiki": "enwiki",
  "title": "Header (association football)",
  "lang": "en",
  "edits": 90,
  "bot_edits": 1,
  "reverts": 35,
  "anon_edits": 41,
  "editor_hours": 54,
  "hours_active": 14,
  "peak_edits": 35,
  "peak_hour": "2026-12-16T22:00:00.000Z",
  "bytes_changed": 6984,
  "entities": [],
  "first_hour": "2026-12-16T17:00:00.000Z",
  "last_hour": "2026-12-18T01:00:00.000Z",
  "revert_rate": 0.3888888888888889,
  "anon_rate": 0.45555555555555555,
  "concentration": 65.33333333333333,
  "score": 78.69072943408565,
  "_id": "enwiki|Header (association football)"
}
```

## Noticia de GDELT → tono del país

### Raw · `raw.gdelt`

```json
{
  "_id": "1338542150",
  "data": {
    "GLOBALEVENTID": "1338542150",
    "SQLDATE": "20261217",
    "MonthYear": "202612",
    "Year": "2026",
    "FractionDate": "2026.9507",
    "Actor1Code": "MNCUSA",
    "Actor1Name": "JETBLUE",
    "Actor1CountryCode": "USA",
    "Actor1KnownGroupCode": "",
    "Actor1EthnicCode": "",
    "Actor1Religion1Code": "",
    "Actor1Religion2Code": "",
    "Actor1Type1Code": "MNC",
    "Actor1Type2Code": "",
    "Actor1Type3Code": "",
    "Actor2Code": "",
    "Actor2Name": "",
    "Actor2CountryCode": "",
    "Actor2KnownGroupCode": "",
    "Actor2EthnicCode": "",
    "Actor2Religion1Code": "",
    "Actor2Religion2Code": "",
    "Actor2Type1Code": "",
    "Actor2Type2Code": "",
    "Actor2Type3Code": "",
    "IsRootEvent": "1",
    "EventCode": "160",
    "EventBaseCode": "160",
    "EventRootCode": "16",
    "QuadClass": "4",
    "GoldsteinScale": "-4.0",
    "NumMentions": "300",
    "NumSources": "1",
    "NumArticles": "300",
    "AvgTone": "-1.4456672845227",
    "Actor1Geo_Type": "2",
    "Actor1Geo_FullName": "Hawaii, United States",
    "Actor1Geo_CountryCode": "US",
    "Actor1Geo_ADM1Code": "USHI",
    "Actor1Geo_ADM2Code": "",
    "Actor1Geo_Lat": "21.1098",
    "Actor1Geo_Long": "-157.531",
    "Actor1Geo_FeatureID": "HI",
    "Actor2Geo_Type": "0",
    "Actor2Geo_FullName": "",
    "Actor2Geo_CountryCode": "",
    "Actor2Geo_ADM1Code": "",
    "Actor2Geo_ADM2Code": "",
    "Actor2Geo_Lat": "",
    "Actor2Geo_Long": "",
    "Actor2Geo_FeatureID": "",
    "ActionGeo_Type": "2",
    "ActionGeo_FullName": "Hawaii, United States",
    "ActionGeo_CountryCode": "US",
    "ActionGeo_ADM1Code": "USHI",
    "ActionGeo_ADM2Code": "",
    "ActionGeo_Lat": "21.1098",
    "ActionGeo_Long": "-157.531",
    "ActionGeo_FeatureID": "HI",
    "DATEADDED": "20261217161500",
    "SOURCEURL": "https://97kicksfm.iheart.com/content/2026-12-17-over-25-of-flights-were-delayed-last-december-these-airlines-had-the-most-delays/"
  },
  "received_at": "2026-12-17T16:07:38.130Z",
  "source": "gdelt"
}
```

### Curated · `curated.news`

```json
{
  "_id": "1338542150",
  "actor1": "JETBLUE",
  "actor1_country": "USA",
  "actor1_country_name": "United States",
  "actor1_type": "MNC",
  "actor1_type_label": "Multinational Corporation",
  "articles": 300,
  "avg_tone": -1.4456672845227,
  "base_code": "160",
  "continent": "América del Norte",
  "domain": "97kicksfm.iheart.com",
  "entities": [
    "Q30"
  ],
  "event_code": "160",
  "event_date": "2026-12-17T00:00:00.000Z",
  "event_desc": "Reduce relations, not specified below",
  "goldstein": -4.0,
  "is_root": true,
  "lat": 21.1098,
  "lon": -157.531,
  "mentions": 300,
  "place": "Hawaii, United States",
  "place_country": "Estados Unidos",
  "place_fips": "US",
  "place_iso2": "US",
  "place_qid": "Q30",
  "processed_at": "2026-12-17T17:00:39.922Z",
  "quad_class": 4,
  "quad_label": "Conflicto material",
  "raw_id": "1338542150",
  "received_at": "2026-12-17T16:07:38.130Z",
  "root_code": "16",
  "root_desc": "REDUCE RELATIONS",
  "source_url": "https://97kicksfm.iheart.com/content/2026-12-17-over-25-of-flights-were-delayed-last-december-these-airlines-had-the-most-delays/",
  "sources": 1,
  "ts": "2026-12-17T16:15:00.000Z"
}
```

### Insight · `curated.insight_news_tone`

```json
{
  "place_country": "Estados Unidos",
  "place_iso2": "US",
  "continent": "América del Norte",
  "day": "2026-12-17",
  "events": 38845,
  "tone": -2.1828392977380244,
  "material_conflict": 0.1380100399021753,
  "goldstein": 0.48563521688760786,
  "top_event": "REDUCE RELATIONS",
  "_id": "Estados Unidos|2026-12-17"
}
```
