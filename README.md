# TruthWatch

**Observación de actividad informativa para detectar posibles campañas de manipulación.**

Proyecto final de **Bases de Datos No Relacionales - Otoño 2026**.

TruthWatch conecta la conversación pública en **Bluesky** y **Mastodon** con la actividad editorial de **Wikipedia** y la cobertura de medios de **GDELT** para identificar coincidencias, cambios bruscos y patrones que merezcan revisión humana.

## Contenido

1. [Estado del proyecto](#estado-del-proyecto)
2. [Equipo y organización](#equipo-y-organización)
3. [Selección de los streams](#selección-de-los-streams)
4. [Enlaces a APIs y documentación](#enlaces-a-apis-y-documentación)
5. [Stream 1 · Bluesky Jetstream](#stream-1--bluesky-jetstream)
6. [Stream 2 · Wikimedia Recent Changes](#stream-2--wikimedia-recent-changes)
7. [Stream 3 · Mastodon](#stream-3--mastodon)
8. [Stream 4 · GDELT](#stream-4--gdelt)
9. [Consideraciones éticas](#consideraciones-éticas)
10. [Arquitectura](#arquitectura)
11. [Justificación CAP](#justificación-cap)
12. [Control de accesos](#control-de-accesos)
13. [Despliegue](#despliegue)
14. [Pruebas de la infraestructura](#pruebas-de-la-infraestructura)
15. [Capa de ingesta](#capa-de-ingesta)
16. [Capa de procesamiento](#capa-de-procesamiento)
17. [Preguntas de análisis](#preguntas-de-análisis)
18. [Análisis de resultados](#análisis-de-resultados)
19. [Limitaciones](#limitaciones)

## Estado del proyecto

| Etapa | Descripción | Estado |
| --- | --- | --- |
| 1 | Selección del stream de datos | **Entregada** |
| 2 | Infraestructura y configuración | **Entregada** |
| 3 | Implementación de la capa de ingesta | **Entregada** |
| 4 | Capa de procesamiento para analíticos | **Entregada** |
| 5 | Análisis de resultados | **Entregada** |

La presentación final está en [`docs/presentacion/`](docs/presentacion/): en [PDF](docs/presentacion/truthwatch-presentacion.pdf) y en [HTML con las notas del presentador](docs/presentacion/truthwatch-presentacion.html).

## Equipo y organización

El proyecto vive en la organización de GitHub [`E6-BDNR`](https://github.com/E6-BDNR), que incluye a los integrantes del equipo.

| Integrante | GitHub |
| --- | --- |
| Mariana Aguayo | [@aguayo-0107](https://github.com/aguayo-0107) |
| Shagiel López | [@shagiel-lopez](https://github.com/shagiel-lopez) |
| Santiago Gatica | [@gaticadesS](https://github.com/gaticadesS) |

## Selección de los streams

Combinamos cuatro fuentes públicas y reales. Bluesky y Wikimedia cumplen los requisitos del curso por sí solas y son el centro del proyecto. Mastodon agrega una segunda red social, para ver si una narrativa aparece en dos plataformas a la vez, y GDELT da el contexto de noticias, para distinguir una anomalía de una noticia real.

| Requisito | Bluesky Jetstream | Wikimedia Recent Changes | Mastodon | GDELT |
| --- | --- | --- | --- | --- |
| Datos reales | Publicaciones de usuarios de Bluesky | Cambios en wikis de Wikimedia | Publicaciones del timeline federado de 4 instancias | Eventos extraídos de noticias de todo el mundo |
| Eventos/s (medido en ingesta, 10 min) | **≈ 38** | **≈ 31** | **≈ 2.8** | ≈ 0.6 en promedio, en lotes cada 15 min |
| Atributos por evento | 12–19 | 31–35 | ≈ 60 | 61 |
| Interés para el equipo | Conversación pública y difusión de narrativas | Disputa y evolución del conocimiento enciclopédico | Conversación en una red federada distinta | Cobertura de medios como línea base |

## Enlaces a APIs y documentación

**Bluesky · Jetstream**

- Endpoint utilizado: `wss://jetstream2.us-east.bsky.network/subscribe?wantedCollections=app.bsky.feed.post`
- [Repositorio y documentación de Jetstream](https://github.com/bluesky-social/jetstream)
- [Documentación de Jetstream (README)](https://github.com/bluesky-social/jetstream/blob/main/docs/README.md)
- [Lexicon `app.bsky.feed.post`](https://github.com/bluesky-social/atproto/blob/main/lexicons/app/bsky/feed/post.json)
- [Documentación del AT Protocol](https://atproto.com/)
- [Bluesky Playground](https://playground.bsky.guide/)

**Wikimedia · Recent Changes**

- Endpoint utilizado: `https://stream.wikimedia.org/v2/stream/recentchange`
- [Documentación de Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service)
- [Esquema `mediawiki/recentchange`](https://github.com/wikimedia/mediawiki-event-schemas/blob/master/jsonschema/mediawiki/recentchange/current.yaml)
- [Manual de la tabla `recentchanges` de MediaWiki](https://www.mediawiki.org/wiki/Manual:Recentchanges_table)
- [Visualización en vivo (Hatnote)](http://listen.hatnote.com/)

**Mastodon**

- Endpoint utilizado: `https://{instancia}/api/v1/timelines/public` en `mas.to`, `mastodon.world`, `social.vivaldi.net` y `universeodon.com`
- [API de timelines](https://docs.joinmastodon.org/methods/timelines/)
- [Entidad `Status`](https://docs.joinmastodon.org/entities/Status/)
- [Entidad `Account`](https://docs.joinmastodon.org/entities/Account/)

**GDELT 2.0**

- Endpoint utilizado: `http://data.gdeltproject.org/gdeltv2/lastupdate.txt`
- [Proyecto GDELT](https://www.gdeltproject.org/)
- [Codebook de eventos 2.0](http://data.gdeltproject.org/documentation/GDELT-Event_Codebook-V2.0.pdf)
- [Manual CAMEO](http://data.gdeltproject.org/documentation/CAMEO.Manual.1.1b3.pdf)

---

## Stream 1 · Bluesky Jetstream

### Resumen

Bluesky es una red social de microblogueo construida sobre el **AT Protocol**, un protocolo abierto y federado. Toda la actividad pública de la red (publicaciones, likes, reposts, follows, cambios de perfil) se emite en un flujo llamado *firehose*. **Jetstream** es un servicio que consume ese firehose y lo reexpone como **JSON sobre WebSocket**, con filtros por colección.

Para este proyecto usaremos solo la colección `app.bsky.feed.post`. Cada evento representa la **creación, actualización o borrado de una publicación**, e incluye su texto, idioma, fecha, menciones, enlaces, hashtags, respuestas, citas y archivos multimedia. Además, Jetstream emite eventos de **identidad** (cambio de *handle*) y de **cuenta** (activación, desactivación o suspensión).

### Origen y autoría

- **Contenido:** Lo escriben los usuarios de Bluesky. Cada cuenta guarda sus datos en un *Personal Data Server* (PDS), que puede ser de Bluesky o de terceros.
- **Agregación:** los *relays* del AT Protocol recolectan los cambios de todos los PDS y producen el firehose.
- **Servicio Jetstream:** desarrollado y operado por **Bluesky Social, PBC**, que publica instancias públicas (`jetstream1/2.us-east`, `us-west`) y el código fuente bajo licencia abierta.

### Diccionario de datos

Rutas expresadas en notación de puntos sobre el JSON recibido. Los atributos marcados con (opcional) no aparecen en todos los eventos.

**Todos los eventos**

| Atributo | Tipo | Descripción |
| --- | --- | --- |
| `did` | string | Identificador descentralizado (DID) de la cuenta que generó el evento, p. ej. `did:plc:…`. Es estable aunque cambie el *handle*. |
| `time_us` | int | Marca de tiempo en **microsegundos Unix** en la que Jetstream procesó el evento. También funciona como cursor para reanudar la conexión. |
| `kind` | string | Tipo de evento: `commit` (cambio en un registro), `identity` o `account`. |

**Evento `commit`**

| Atributo | Tipo | Descripción |
| --- | --- | --- |
| `commit.rev` | string | Revisión del repositorio del usuario tras el cambio (TID ordenable en el tiempo). |
| `commit.operation` | string | Operación: `create`, `update` o `delete`. |
| `commit.collection` | string | Colección (NSID) del registro; aquí siempre `app.bsky.feed.post`. |
| `commit.rkey` | string | Clave del registro dentro de la colección. `at://{did}/{collection}/{rkey}` identifica la publicación de forma única. |
| `commit.cid` (opcional) | string | Hash de contenido (CID) del registro. Ausente en `delete`. |
| `commit.record` (opcional) | object | Contenido de la publicación. No está presente en `delete`. |

**Registro `app.bsky.feed.post` (`commit.record.*`)**

| Atributo | Tipo | Descripción |
| --- | --- | --- |
| `$type` | string | Tipo de registro, `app.bsky.feed.post`. |
| `text` | string | Texto de la publicación (hasta 300 grafemas). |
| `createdAt` | string (ISO 8601) | Fecha de creación **declarada por el cliente**; puede diferir de `time_us`. |
| `langs` (opcional) | string[] | Idiomas declarados (BCP-47), p. ej. `["es"]`. Presente en ≈ 78 % de la muestra. |
| `facets` (opcional) | object[] | Anotaciones sobre rangos de bytes del texto: menciones (`#mention` con DID), enlaces (`#link` con URI) y hashtags (`#tag`). |
| `reply.root.uri` / `reply.root.cid` (opcional) | string | Publicación raíz del hilo, si es una respuesta. |
| `reply.parent.uri` / `reply.parent.cid` (opcional) | string | Publicación a la que responde directamente. |
| `embed.$type` (opcional) | string | Tipo de contenido incrustado: `images`, `external` (tarjeta de enlace), `record` (cita), `recordWithMedia` o `video`. |
| `embed.images[]` (opcional) | object[] | Imágenes con texto alternativo (`alt`), proporción (`aspectRatio.width/height`) y referencia al blob (`mimeType`, `size`). |
| `embed.external.uri/title/description` (opcional) | string | URL, título y descripción de la tarjeta de enlace. |
| `embed.record.uri/cid` (opcional) | string | Publicación citada. |
| `embed.video.*` (opcional) | object | Video: `mimeType`, `size` en bytes y proporción. |
| `labels.values[]` (opcional) | object[] | Etiquetas de autoclasificación (p. ej. contenido sensible) puestas por el autor. |
| `tags` (opcional) | string[] | Hashtags adicionales que no aparecen en el texto. |

**Eventos `identity` y `account`**

| Atributo | Tipo | Descripción |
| --- | --- | --- |
| `identity.did` | string | DID cuya identidad cambió. |
| `identity.handle` (opcional) | string | Nuevo *handle* (p. ej. `usuario.bsky.social`). |
| `identity.seq` | int | Número de secuencia del evento en el relay. |
| `identity.time` | string | Momento del cambio. |
| `account.active` | bool | Indica si la cuenta está activa. |
| `account.status` (opcional) | string | Motivo de inactividad: `takendown`, `suspended`, `deleted` o `deactivated`. |
| `account.did`, `account.seq`, `account.time` | string / int / string | Igual que en `identity`. |

### Clasificación de variables

| Categoría | Atributos |
| --- | --- |
| **Cuantitativas** | `time_us`, `identity.seq` / `account.seq`, `embed.*.size` (bytes), `aspectRatio.width/height`, `facets[].index.byteStart/byteEnd`. Derivadas: longitud del texto, número de menciones, enlaces, hashtags e imágenes. |
| **Cualitativas** | `kind`, `commit.operation`, `commit.collection`, `$type`, `embed.$type`, `langs`, `labels.values`, `account.active`, `account.status`, hashtags (`#tag`) y dominios de los enlaces. Identificadores (`did`, `rkey`, `cid`, `uri`) son nominales: sirven para unir registros, no para agregar. |
| **Texto no estructurado** | `record.text` (cuerpo principal), `embed.images[].alt`, `embed.external.title` y `embed.external.description`. |
| **Series temporales** | `time_us` (tiempo de procesamiento), `record.createdAt` (tiempo declarado por el autor), `commit.rev` (TID ordenable), `identity.time` / `account.time`. |

---

## Stream 2 · Wikimedia Recent Changes

### Resumen

**EventStreams** es un servicio de la Wikimedia Foundation que expone, mediante **Server-Sent Events (SSE)**, los eventos internos de sus plataformas. El stream `recentchange` emite **cada cambio realizado en cualquiera de los cientos de wikis de Wikimedia**: Wikipedia en todos los idiomas, Wikidata, Wikimedia Commons, Wiktionary, entre otras.

Cada evento describe un cambio: qué página se modificó, quién lo hizo, si fue un bot, el comentario de edición, el tamaño antes y después y los identificadores de revisión. Hay cinco tipos: `edit` (edición), `new` (página nueva), `log` (acciones administrativas como bloqueos, borrados o protecciones), `categorize` (cambio de categoría) y `external`.

### Origen y autoría

- **Contenido:** lo producen los **editores voluntarios** de los proyectos Wikimedia (usuarios registrados, cuentas temporales y bots).
- **Recolección y publicación:** la **Wikimedia Foundation**. MediaWiki registra cada cambio, lo envía a Apache Kafka a través de la *Event Platform* y EventStreams lo expone públicamente. El esquema es mantenido por la Fundación en el repositorio `mediawiki-event-schemas`.

### Diccionario de datos

Los atributos marcados con (opcional) solo aparecen en algunos tipos de evento.

**Metadatos del evento (`meta.*`)**

| Atributo | Tipo | Descripción |
| --- | --- | --- |
| `$schema` | string | Versión del esquema, p. ej. `/mediawiki/recentchange/1.0.0`. |
| `meta.id` | string (UUID) | Identificador único del evento. |
| `meta.dt` | string | Fecha y hora del evento en UTC. |
| `meta.uri` | string | URL de la página afectada. |
| `meta.domain` | string | Dominio de la wiki, p. ej. `es.wikipedia.org`. |
| `meta.stream` | string | Nombre del stream, `mediawiki.recentchange`. |
| `meta.topic` | string | Tópico de Kafka de origen, p. ej. `eqiad.mediawiki.recentchange`. |
| `meta.partition` / `meta.offset` | int | Partición y desplazamiento en Kafka; permiten reanudar el consumo sin perder eventos. |
| `meta.request_id` | string (UUID) | Identificador de la petición HTTP que originó el cambio. |

**Cambio**

| Atributo | Tipo | Descripción |
| --- | --- | --- |
| `id` (opcional) | int | Identificador del cambio en la tabla `recentchanges` de esa wiki. |
| `type` | string | `edit`, `new`, `log`, `categorize` o `external`. |
| `namespace` | int | Espacio de nombres: `0` artículo, `1` discusión, `2` usuario, `4` proyecto, `6` archivo, `14` categoría, etc. |
| `title` | string | Título de la página, con prefijo de espacio de nombres. |
| `title_url` | string | URL canónica de la página. |
| `comment` | string | Resumen de edición escrito por el editor (wikitexto). |
| `parsedcomment` | string | El mismo comentario convertido a HTML. |
| `timestamp` | int | Marca de tiempo **Unix en segundos** del cambio. |
| `user` | string | Nombre de usuario, cuenta temporal (`~2026-…`) o dirección IP del editor. |
| `bot` | bool | Indica si la cuenta tiene el permiso de bot. |
| `minor` (opcional) | bool | Edición marcada como menor. Solo en `edit` y `new`. |
| `patrolled` (opcional) | bool | Indica si el cambio fue revisado por un patrullero. Solo en wikis con patrullaje habilitado. |
| `length.old` / `length.new` (opcional) | int | Tamaño de la página en bytes antes y después. Solo en `edit` y `new`. |
| `revision.old` / `revision.new` (opcional) | int | Identificadores de la revisión anterior y la nueva. Solo en `edit` y `new`. |
| `notify_url` (opcional) | string | URL del *diff* del cambio. |
| `server_url`, `server_name`, `server_script_path` | string | Datos del servidor de la wiki. |
| `wiki` | string | Identificador de la base de datos de la wiki, p. ej. `eswiki`, `enwiki`, `wikidatawiki`. |

**Eventos `log` (opcionales)**

| Atributo | Tipo | Descripción |
| --- | --- | --- |
| `log_id` | int | Identificador de la entrada de registro. |
| `log_type` | string | Tipo de registro: `block`, `delete`, `protect`, `move`, `upload`, `newusers`, `abusefilter`, etc. |
| `log_action` | string | Acción específica dentro del tipo, p. ej. `delete`, `restore`, `create`. |
| `log_params` | object/array | Parámetros de la acción (duración de un bloqueo, página destino de un traslado, etc.). |
| `log_action_comment` | string | Descripción textual de la acción. |

### Clasificación de variables

| Categoría | Atributos |
| --- | --- |
| **Cuantitativas** | `length.old`, `length.new` y su diferencia derivada (bytes añadidos o eliminados), `timestamp`, `meta.offset`. Derivadas: ediciones por minuto, editores distintos por artículo. Los identificadores numéricos (`id`, `revision.*`, `log_id`, `namespace`) son nominales aunque sean enteros. |
| **Cualitativas** | `type`, `namespace`, `wiki`, `meta.domain`, `bot`, `minor`, `patrolled`, `log_type`, `log_action`, `user`, `title`. |
| **Texto no estructurado** | `comment`, `parsedcomment` y `log_action_comment`. En ellos aparecen indicios de reversiones (p. ej. «Revertidos los cambios de…», «Undid revision…»). |
| **Series temporales** | `meta.dt` y `timestamp` (segundos Unix); `revision.new` crece de forma monótona dentro de cada wiki. |

---

## Stream 3 · Mastodon

### Resumen

Mastodon es una red social federada: miles de servidores independientes (*instancias*) que intercambian publicaciones con el protocolo ActivityPub. Cada instancia expone un **timeline federado** con las publicaciones públicas que conoce, tanto de sus usuarios como de otras instancias.

Consultamos cada 5 segundos el timeline federado de cuatro instancias grandes que lo tienen abierto. Cada evento es una publicación (*status*) con su texto, idioma, autor, menciones, hashtags, archivos, encuestas y contadores de interacción. Una misma publicación puede llegar por varias instancias; se identifica por su `uri`, que es global.

### Origen y autoría

- **Contenido:** lo escriben los usuarios de cada instancia.
- **Publicación:** cada instancia es operada por un administrador o una organización distinta (por ejemplo, Vivaldi Technologies opera `social.vivaldi.net`). El software y la API los mantiene Mastodon gGmbH.

### Diccionario de datos

Guardamos la respuesta completa de la API dentro de `data.status`, más la instancia de donde vino en `data.instance`.

| Atributo | Tipo | Descripción |
| --- | --- | --- |
| `id` | string | Identificador local del post en la instancia que lo reporta. |
| `uri` | string | Identificador global (ActivityPub) del post. |
| `url` | string | Enlace público al post. |
| `created_at` | string (ISO 8601) | Fecha de publicación. |
| `edited_at` (opcional) | string | Fecha de la última edición. |
| `content` | string (HTML) | Texto del post. |
| `spoiler_text` | string | Advertencia de contenido escrita por el autor. |
| `sensitive` | bool | Marcado como sensible por el autor. |
| `visibility` | string | `public`, `unlisted`, `private` o `direct`; aquí siempre `public`. |
| `language` (opcional) | string | Idioma declarado (ISO 639-1). |
| `in_reply_to_id` / `in_reply_to_account_id` (opcional) | string | Post y cuenta a los que responde. |
| `replies_count`, `reblogs_count`, `favourites_count` | int | Respuestas, reblogs y favoritos al momento de la consulta. |
| `account.*` | object | Autor: `acct`, `display_name`, `bot`, `created_at`, `followers_count`, `following_count`, `statuses_count`, `note`, etc. |
| `mentions[]` | object[] | Cuentas mencionadas. |
| `tags[]` | object[] | Hashtags (`name`, `url`). |
| `media_attachments[]` | object[] | Imágenes, video o audio con `type`, `url` y `description` (texto alternativo). |
| `card` (opcional) | object | Vista previa de enlace: `url`, `title`, `description`, `provider_name`. |
| `poll` (opcional) | object | Encuesta con opciones y votos. |
| `reblog` (opcional) | object | Post original cuando el evento es un reblog. |

### Clasificación de variables

| Categoría | Atributos |
| --- | --- |
| **Cuantitativas** | `replies_count`, `reblogs_count`, `favourites_count`, `account.followers_count`, `account.following_count`, `account.statuses_count`. Derivadas: longitud del texto, número de menciones, hashtags y archivos. |
| **Cualitativas** | `visibility`, `language`, `sensitive`, `account.bot`, instancia de origen, hashtags, dominio de `card.url`. `id`, `uri` y `account.id` son nominales. |
| **Texto no estructurado** | `content`, `spoiler_text`, `account.note`, `card.title`, `card.description`, `media_attachments[].description`. |
| **Series temporales** | `created_at`, `edited_at`, `account.created_at`, `account.last_status_at`. |

---

## Stream 4 · GDELT

### Resumen

GDELT (*Global Database of Events, Language, and Tone*) monitorea noticias de radio, prensa y web en más de 100 idiomas y extrae de ellas **eventos**: quién hizo qué a quién, dónde y con qué tono. Cada 15 minutos publica un archivo nuevo con los eventos detectados en ese intervalo, codificados con la taxonomía CAMEO.

No es un stream continuo sino una serie de micro-lotes. Lo usamos como **línea base de noticias**: si un pico en Bluesky o Wikipedia coincide con muchos eventos de GDELT sobre el mismo tema, probablemente se explica por una noticia real y no por actividad coordinada.

### Origen y autoría

- **Proyecto:** The GDELT Project, creado por Kalev H. Leetaru, con apoyo de Google Jigsaw.
- **Contenido:** se genera automáticamente a partir de artículos de medios de comunicación; cada evento incluye la URL de la nota de origen.

### Diccionario de datos

El archivo es un CSV de 61 columnas sin encabezado; el consumidor les asigna nombre según el codebook. Los atributos de actor se repiten para `Actor1` y `Actor2`, y los geográficos para `Actor1Geo`, `Actor2Geo` y `ActionGeo`.

| Atributo | Tipo | Descripción |
| --- | --- | --- |
| `GLOBALEVENTID` | int | Identificador único del evento. |
| `SQLDATE`, `MonthYear`, `Year`, `FractionDate` | int / float | Fecha del evento en distintos formatos. |
| `DATEADDED` | int | Momento (UTC, `YYYYMMDDHHMMSS`) en que GDELT agregó el evento. |
| `Actor*Code`, `Actor*Name` | string | Código CAMEO y nombre del actor. |
| `Actor*CountryCode`, `Actor*KnownGroupCode`, `Actor*EthnicCode` | string | País, grupo conocido y etnia del actor. |
| `Actor*Religion1Code`, `Actor*Religion2Code` | string | Afiliación religiosa. |
| `Actor*Type1Code` … `Type3Code` | string | Tipo de actor (gobierno, militar, medios, etc.). |
| `IsRootEvent` | int | 1 si el evento aparece al inicio de la nota. |
| `EventCode`, `EventBaseCode`, `EventRootCode` | string | Acción CAMEO en tres niveles de detalle. |
| `QuadClass` | int | 1 cooperación verbal, 2 cooperación material, 3 conflicto verbal, 4 conflicto material. |
| `GoldsteinScale` | float | Impacto teórico en la estabilidad de un país (−10 a +10). |
| `NumMentions`, `NumSources`, `NumArticles` | int | Menciones, fuentes y artículos que reportan el evento. |
| `AvgTone` | float | Tono promedio de los artículos (−100 a +100). |
| `*Geo_Type`, `*Geo_FullName`, `*Geo_CountryCode`, `*Geo_ADM1Code`, `*Geo_ADM2Code` | int / string | Ubicación del actor o de la acción. |
| `*Geo_Lat`, `*Geo_Long`, `*Geo_FeatureID` | float / string | Coordenadas e identificador del lugar. |
| `SOURCEURL` | string | URL de la primera nota que reportó el evento. |

### Clasificación de variables

| Categoría | Atributos |
| --- | --- |
| **Cuantitativas** | `GoldsteinScale`, `NumMentions`, `NumSources`, `NumArticles`, `AvgTone`, `*Geo_Lat`, `*Geo_Long`. |
| **Cualitativas** | Códigos de actor, país, grupo, etnia, religión y tipo; `EventCode` y sus niveles; `QuadClass`; `IsRootEvent`; `*Geo_Type`. |
| **Texto no estructurado** | `Actor*Name`, `*Geo_FullName` y la nota enlazada en `SOURCEURL`. |
| **Series temporales** | `SQLDATE`, `MonthYear`, `Year`, `FractionDate`, `DATEADDED`. |

---

## Consideraciones éticas

**Datos personales y privacidad**

- Los dos streams son públicos, pero contienen identificadores de personas: *handles* en Bluesky, nombres de usuario y, en algunas ediciones anónimas, **direcciones IP** en Wikimedia.
- Para reducir riesgos aplicamos **minimización de datos**: en la capa analítica, los identificadores de usuario se seudonimizan (hash con sal) y solo se conservan los atributos necesarios para las preguntas de análisis. Ver [Seudonimización](#limpieza).

**Derecho al olvido**

- Jetstream emite eventos `delete` cuando un usuario borra una publicación, y eventos `account` cuando una cuenta se desactiva o es suspendida. **Respetamos esos borrados**: en cuanto llega el borrado, la capa de ingesta quita el texto de todas las versiones guardadas del post, y de todos los posts de una cuenta eliminada. Ver [Capa de ingesta](#capa-de-ingesta).
- Mastodon solo avisa de los borrados por streaming con una cuenta en cada instancia, y la consulta pública no los incluye. Como mitigación, los datos crudos de todas las fuentes **se eliminan automáticamente a los 7 días** (índice TTL en MongoDB), así que nada se conserva de forma indefinida.
- GDELT no contiene datos de personas usuarias: solo actores públicos mencionados en noticias y la URL del medio.

**Contenido sexual**

- Bluesky y Mastodon traen mucho spam porno, a menudo en grupos de cuentas que publican lo mismo. Técnicamente es coordinación, pero no es el objeto de TruthWatch y tapaba los temas relevantes en las alertas y en el dashboard.
- La capa analítica descarta los posts que su autor etiquetó en Bluesky como `porn`, `sexual` o `nudity`, y los que usan un hashtag de [`nsfw_tags.csv`](data/static/nsfw_tags.csv), una lista corta de hashtags inequívocos tomada de los datos. La lista también tiene fragmentos (`match = contiene`) para el spam que cambia una parte del hashtag en cada post, como los anuncios en tailandés que agregan una ciudad distinta a la misma palabra. Los posts siguen en `raw` y `curated`: solo dejan de contar en temas, grupos, grafo y alertas. En una muestra real se descartó el 1.2% de los posts.
- No se filtran `graphic-media` (violencia, donde cae material de guerra) ni la marca `sensitive` de Mastodon, que se usa mucho como aviso en posts de política. Tampoco hashtags ambiguos como `gay`, `sex` o `art`, para no borrar conversación legítima. Un post explícito sin etiqueta ni hashtag de la lista se cuela: las etiquetas del servicio de moderación de Bluesky no vienen en Jetstream.

**Sesgos**

- **Representatividad:** los usuarios de Bluesky no representan a la población general, en su mayoría los usuarios son de habla inglesa.
- **Idioma:** las técnicas de similitud de texto funcionan peor en idiomas con menos recursos, lo que puede dejar campañas sin detectar o generar falsos positivos.
- **Bots:** gran parte de los cambios de Wikimedia fueron hechos por bots autorizados. Es importante separarlos para no confundir mantenimiento automático con actividad coordinada.
- **Atribución de intención:** una coincidencia temporal entre plataformas puede deberse a una noticia, un evento en vivo o interés legítimo. El sistema produce **alertas para revisión humana** con la evidencia que las respalda, nunca etiquetará automáticamente a personas o cuentas como manipuladoras.

**Contenido sensible y licencias**

- Las publicaciones pueden contener discurso de odio, desinformación o contenido para adultos, las etiquetas de autoclasificación (`labels`) se conservarán para filtrarlo en la presentación de resultados.
- El contenido de Wikimedia se publica bajo **CC BY-SA**, cualquier fragmento mostrado se atribuirá a su fuente. El uso de datos de Bluesky se limitará a fines académicos.

---

## Arquitectura

Toda la infraestructura corre en contenedores con Docker Compose (28 contenedores, unos 12 GB de RAM con la configuración local).

```mermaid
flowchart LR
    subgraph Fuentes
        B[Bluesky<br/>WebSocket]
        W[Wikimedia<br/>SSE]
        M[Mastodon<br/>REST cada 5 s]
        G[GDELT<br/>lotes de 15 min]
    end
    subgraph Captura
        C[Consumidores<br/>Python]
        K[[Kafka<br/>3 brokers]]
        S[Sink<br/>Python]
    end
    subgraph Ingesta["Ingesta · verdad operativa"]
        R{{mongos}}
        S1[(Shard 1<br/>3 réplicas)]
        S2[(Shard 2<br/>3 réplicas)]
        CF[(Config servers<br/>3 réplicas)]
    end
    subgraph Analítica
        SP[Spark<br/>master + 2 workers]
        CA[(Cassandra<br/>3 nodos)]
        N[(Neo4j<br/>+ GDS)]
    end
    B & W & M & G --> C --> K --> S --> R
    R --> S1 & S2
    R -.-> CF
    R --> SP
    SP --> CA
    SP --> N
    R & CA & N --> V[Dashboard<br/>Streamlit]
```

| Capa | Tecnología | Configuración | Rol |
| --- | --- | --- | --- |
| Captura | Python 3.12 | Un contenedor por fuente | Se conecta a cada fuente y reintenta con espera exponencial. Al reiniciar, retoma desde el último evento que publicó en Kafka. |
| Buffer | Kafka 3.9 (KRaft) | 3 brokers, 3 particiones por tópico, factor de replicación 3, `min.insync.replicas=2` | Desacopla la captura de la base de datos: si MongoDB está eligiendo primario, los eventos esperan en Kafka. |
| Ingesta y operativa | MongoDB 7.0 | 2 shards × 3 réplicas, 3 config servers, 1 `mongos` | Guarda cada evento crudo tal como llegó, una colección por fuente en la base `raw`. |
| Procesamiento (OLAP) | Spark 3.5.7 | Master + 2 workers (4 cores, 4 GB) | Limpieza, deduplicación, enriquecimiento y agregación (Etapa 4). |
| Resultados | Cassandra 5.0 | 3 nodos, factor de replicación 3 | Series de tiempo de métricas y alertas que consulta el dashboard. |
| Grafo | Neo4j 5.26 + GDS | 1 nodo | Relaciones entre cuentas, temas y artículos; comunidades y centralidad. |

**Flujo de un evento.** El consumidor envuelve el evento crudo en un documento `{_id, source, received_at, data}` y lo publica en el tópico de su fuente. El `_id` es un identificador estable del evento: `did/rkey/rev` en Bluesky, `meta.id` en Wikimedia, `uri@fecha` en Mastodon y `GLOBALEVENTID` en GDELT. El sink lee los tópicos y escribe en lotes en `raw.<fuente>`. El offset de Kafka se confirma **solo después** de que MongoDB aceptó la escritura con `w: "majority"`, y un `_id` repetido se descarta. Así, si algo falla, el mensaje se vuelve a leer y no se pierde ni se duplica.

**Sharding.** Cada colección usa una shard key **hasheada sobre `_id`**. Los identificadores de las fuentes crecen con el tiempo; con una llave por rango, todas las escrituras recientes caerían en el mismo shard. El hash las reparte de forma pareja: en la prueba quedaron 539 / 461 documentos por shard. A cambio, las consultas por rango de fecha consultan los dos shards, lo cual no es un problema porque esas consultas las hace Spark en lote.

**Por qué Spark 3.5 y no 4.x.** Los conectores oficiales de MongoDB (10.5.0), Cassandra (3.5.1) y Neo4j (5.3.6) están publicados y probados para Spark 3.5.

```
.
├── docker-compose.yml      # toda la infraestructura
├── .env.example            # variables y contraseñas (copiar a .env)
├── mongo/                  # inicialización del clúster, colecciones y usuarios
├── cassandra/              # superusuario, keyspace, tablas y roles
├── spark/                  # imagen de Spark (la oficial con numpy), configuración y conectores
├── ingestion/              # consumidores de las 4 fuentes y sink a MongoDB
├── processing/             # jobs de Spark: curate, transform, graph, analysis y sus pruebas
├── data/                   # datasets estáticos de enriquecimiento y el script que los genera
├── dashboard/              # dashboard de Streamlit, gráficas, generador del reporte y contraseña (Caddyfile)
├── docs/resultados/        # gráficas, tablas y trazabilidad generadas por report.py
├── docs/presentacion/      # presentación final (PDF y HTML con notas)
└── tests/                  # pruebas de carga, fallos y consultas puntuales
```

## Justificación CAP

En un sistema distribuido, cuando hay una partición de red hay que elegir entre consistencia y disponibilidad. Elegimos distinto en cada capa según lo que necesita cada una.

| Componente | Prioridad | Por qué |
| --- | --- | --- |
| **MongoDB** (ingesta) | **CP** | Es la verdad operativa: no puede perder ni duplicar eventos, ni devolver un estado que después se revierta. Escribimos con `w: "majority"` y leemos del primario. Si un shard pierde a su primario, deja de aceptar escrituras durante la elección (≈ 1 s en nuestras pruebas) en lugar de arriesgar datos. |
| **Kafka** (buffer) | **CP**, compensa la disponibilidad de MongoDB | Con `acks=all` y `min.insync.replicas=2`, un mensaje solo se confirma cuando está en 2 de 3 brokers. Tolera la caída de un broker sin perder datos. Además, absorbe los segundos en que MongoDB no acepta escrituras, así que la captura nunca se detiene. |
| **Cassandra** (resultados) | **AP** | El dashboard debe responder aunque falle un nodo. Con 3 réplicas, las lecturas con consistencia `ONE` siguen funcionando con dos nodos caídos. Mostrar una métrica con unos segundos de retraso es aceptable; que el dashboard no cargue, no. La consistencia se puede ajustar por consulta (`QUORUM` cuando haga falta). |
| **Neo4j** (grafo) | No distribuido | La edición Community corre en un solo nodo. Es una capa analítica que se puede reconstruir desde Spark en cualquier momento, así que su caída no pierde información. |
| **Spark** | No aplica | Es un motor de cómputo, no de almacenamiento. Si cae un worker, el master reasigna sus tareas. |

En resumen, priorizamos consistencia donde se escribe la verdad (MongoDB y Kafka) y disponibilidad donde se lee el resultado (Cassandra). Las tres capas toleran particiones porque cada una replica sus datos en 3 nodos.

## Control de accesos

Todas las contraseñas viven en `.env`, que no se sube al repositorio; `.env.example` documenta qué variables hacen falta. Cada contenedor recibe **solo las contraseñas que usa**: los consumidores no ven ninguna, el sink solo la de `ingestor` y Spark solo las de sus usuarios. Si falta una variable, Docker Compose se niega a arrancar en lugar de usar un valor vacío. Los consumidores corren con un usuario sin privilegios (`nobody`).

Solo se publican hacia la máquina anfitriona, y únicamente en `127.0.0.1`, el router de MongoDB (27017), la consola de Spark (8080) y Neo4j (7474, 7687). Kafka, los shards, los config servers y Cassandra solo son accesibles dentro de la red interna de Docker.

**MongoDB**

- Autenticación interna entre nodos con **keyfile**; sin keyfile, un nodo no puede unirse al clúster.
- Autenticación de clientes con usuario y contraseña (SCRAM). Cada shard tiene además su propio administrador local, lo que cierra la *localhost exception*.

| Usuario | Permisos | Lo usa |
| --- | --- | --- |
| `admin` | `root` | Administración |
| `ingestor` | Rol propio `ingesta`: `find`, `insert` y `update` en `raw`. No puede borrar ni eliminar colecciones. | Sink |
| `spark` | Lectura en `raw`, lectura y escritura en `curated` | Jobs de Spark |
| `analyst` | Solo lectura en `curated` | Consultas de análisis |

**Cassandra**

- `PasswordAuthenticator` y `CassandraAuthorizer` activados.
- El usuario por defecto `cassandra` queda **sin login y sin superusuario**; se reemplaza por `admin`.
- `system_auth` se replica en los 3 nodos para que el login funcione aunque caiga uno.

| Rol | Permisos |
| --- | --- |
| `admin` | Superusuario |
| `spark_writer` | `SELECT` y `MODIFY` en el keyspace `truthwatch` |
| `web_reader` | Solo `SELECT` en `truthwatch` |

**Spark.** `spark.authenticate=true` con un secreto compartido (`SPARK_SECRET`). El master, los workers y cada job deben conocerlo para comunicarse.

**Neo4j.** Autenticación con contraseña. La edición Community no tiene roles, así que solo existe el usuario `neo4j`.

**Kafka.** Sin autenticación propia; está aislado en la red interna y ningún puerto se expone fuera de Docker.

## Despliegue

Requisitos: Docker con Compose y unos 12 GB de RAM asignados.

```bash
cp .env.example .env              # y cambiar cada "cambiar" por una contraseña (TW_SALT: openssl rand -hex 32)
./mongo/init.sh                   # levanta todo e inicializa MongoDB
./cassandra/init.sh               # superusuario, keyspace, tablas y roles
```

El contenedor `processing` corre la capa analítica cada 30 minutos (`INTERVAL` en segundos). Para una corrida manual o para ver su avance:

```bash
docker exec tw-processing bash /jobs/run.sh
docker logs -f tw-processing | grep -E "^\[(curate|transform|graph|analysis|run)\]"
```

Los dos scripts se pueden volver a correr sin romper nada. Después del primer arranque basta con `docker compose up -d`: los contenedores se reinician solos si fallan (`restart: unless-stopped`).

Para comprobar la conexión de Spark con las tres bases:

```bash
docker exec tw-spark-master /opt/spark/bin/spark-submit /jobs/check.py
```

| Servicio | Acceso local |
| --- | --- |
| MongoDB | `mongodb://<usuario>:<contraseña>@localhost:27017/?authSource=admin` |
| Spark UI | <http://localhost:8080> |
| Neo4j Browser | <http://localhost:7474> |
| Dashboard | <http://localhost:8501> (usuario y contraseña de `.env`) |

## Pruebas de la infraestructura

Pruebas hechas el 21 de noviembre de 2026 sobre el despliegue local.

**Permisos**

| Prueba | Resultado |
| --- | --- |
| `ingestor` inserta 1,000 documentos en `raw` | Permitido |
| `ingestor` intenta eliminar una colección | Rechazado (`not authorized`) |
| `ingestor` intenta leer `curated` | Rechazado |
| `analyst` intenta escribir en `raw` | Rechazado |
| Cliente sin credenciales consulta `raw` | Rechazado (`requires authentication`) |
| `web_reader` intenta truncar una tabla de Cassandra | Rechazado (`Unauthorized`) |
| Job de Spark con un secreto incorrecto | Rechazado (fallo de autenticación SASL) |

**Distribución y alta disponibilidad**

| Prueba | Resultado |
| --- | --- |
| Reparto de 1,000 documentos entre shards | 539 en `s1`, 461 en `s2` |
| Se detiene el primario del shard `s1` | Nuevo primario en ≈ 1 s; 200 escrituras exitosas con el nodo caído; el nodo regresó y recuperó el primario en 13 s |
| Se detiene un broker de Kafka durante la captura | En los siguientes 45 s entraron 3,708 eventos a MongoDB sin errores en el sink |
| Réplicas de un tópico | 3 particiones, réplicas `1,2,3`, todas en sincronía |

**Flujo completo.** `processing/check.py` lee las ediciones de Wikimedia desde MongoDB con el usuario `spark`, calcula las 5 wikis con más actividad en los workers y escribe el resultado en Cassandra (como `spark_writer`) y en Neo4j.

## Capa de ingesta

Pruebas hechas el 22 y 23 de noviembre de 2026 sobre el despliegue local, con la captura real corriendo al mismo tiempo.

### Garantía de entrega

Un evento se da por guardado solo cuando lo confirmó la mayoría de las réplicas de su shard. Hasta entonces sigue en Kafka, replicado en 3 brokers.

```mermaid
sequenceDiagram
    participant C as Consumidor
    participant K as Kafka
    participant S as Sink
    participant M as MongoDB
    C->>K: publica (acks=all, productor idempotente)
    S->>K: lee un lote
    S->>M: insert_many(w="majority", ordered=False)
    M-->>S: confirmado por 2 de 3 réplicas
    S->>M: quita el texto de los posts borrados (Bluesky)
    S->>K: confirma el offset
    Note over S,K: Si algo falla antes de confirmar, el sink se reinicia<br/>y vuelve a leer el lote; los _id repetidos se descartan.
```

Es entrega *al menos una vez* con escrituras idempotentes. Un evento puede llegar dos veces, pero el `_id` estable hace que se guarde una sola vez. Si MongoDB rechaza una escritura por cualquier otra razón, o no alcanza la mayoría, el sink se detiene sin avanzar el offset y Docker lo reinicia.

**Orden.** Kafka solo garantiza el orden dentro de una partición. En Bluesky, todas las versiones de un post (creación, ediciones y borrado) usan la misma llave de partición, `did/rkey`, así que el sink siempre ve el borrado después de la creación.

**Borrados.** Cuando llega el borrado de un post de Bluesky, el sink quita el texto (`commit.record`) de todas sus versiones anteriores. Hace lo mismo con todos los posts de una cuenta eliminada (`deleted`) o dada de baja por la plataforma (`takendown`). Se conservan los metadatos (quién y cuándo), pero no el contenido. El usuario `ingestor` lo hace con `update`, sin permiso para borrar documentos. En una revisión de 3,000 posts borrados, ninguna versión anterior al borrado conservaba su texto.

### Cursores: recuperación tras un reinicio

Al arrancar o reconectarse, cada consumidor lee en Kafka el último evento que publicó y le pide a la fuente que siga desde ahí. Kafka funciona como cursor, así que no hay que guardar estado en otro lado.

| Fuente | Cómo retoma |
| --- | --- |
| Bluesky | `cursor=time_us` del último evento; Jetstream reenvía lo que falte. |
| Wikimedia | `since=meta.dt` del último evento. |
| Mastodon | `min_id` del último post de cada instancia; la API pagina hacia adelante. |
| GDELT | Los archivos se llaman con su fecha (`YYYYMMDDHHMMSS`, cada 15 min), así que descarga todos los que falten desde el último `DATEADDED`. |

**Nunca más de 7 días atrás.** Kafka borra por segmentos y nunca el activo, así que el último evento sigue ahí aunque el sistema haya estado apagado semanas. Sin un límite, GDELT y Mastodon (que guardan todo su histórico) recuperarían todo ese tiempo, y como `received_at` es la hora de llegada, esos eventos viejos se quedarían 7 días más en `raw`. Por eso cada consumidor acota su cursor a la retención de `raw` (`RETENTION` en [`ingestion/common.py`](ingestion/common.py)).

**Límite de Mastodon.** Cada instancia permite 300 peticiones cada 5 minutos por IP. Al ponerse al día, el consumidor pide una página por segundo; si se acaba la cuota espera a `X-RateLimit-Reset` (o `Retry-After`) en lugar de reconectar.

`tests/cursor.sh` apaga los consumidores de Bluesky y Wikimedia 2 minutos y cuenta los eventos por minuto **según la hora del evento**. Los minutos en que estuvieron apagados quedan igual de llenos que los demás:

```
minuto (UTC)  bluesky  wikimedia
02:35            2340       1797
02:36            2354       2151
02:37            2195       1680
02:38            2098       1882  <- apagados
02:39            2118       1616  <- apagados
02:40            2301       1618  <- apagados
02:41            2138       1949
```

En un apagado real de ≈ 2.5 horas, al volver a encender Bluesky recuperó ≈ 370,000 eventos en un minuto (6,200 eventos/s) y Wikimedia ≈ 300,000 en dos. GDELT descargó los 10 lotes que se había perdido. El sink guardó ese atraso de ≈ 700,000 eventos reales en ≈ 6 minutos.

### Verdad operativa: consultas puntuales

`raw` responde consultas puntuales sobre el estado actual de los eventos usando índices. Además del `_id`, hay dos índices secundarios: `{data.title, received_at}` en Wikimedia y `{data.did, received_at}` en Bluesky. Resultados de `tests/consultas.js` con ≈ 3 millones de documentos por colección:

| Consulta | Latencia | Documentos revisados | Shards consultados |
| --- | --- | --- | --- |
| Evento de GDELT por id | 1 ms | 1 | 1 |
| Última edición de una página de Wikipedia | 3 ms | 1 | 2 |
| Últimos 10 posts de una cuenta de Bluesky | 1 ms | 11 | 2 |
| Estado actual de un post de Bluesky (todas sus versiones) | < 1 ms | 2 | 2 |

La búsqueda por `_id` va a un solo shard porque la shard key es el hash del `_id`. Las demás se envían a ambos shards, pero cada uno responde con su índice sin recorrer la colección. El estado de un post se obtiene con su prefijo `did/rkey/` sobre el índice de `_id`, ordenado por `rev`. Para un post borrado, la versión más reciente es el `delete` y la creación ya no tiene texto:

```
delete  2026-11-23T02:38:46Z  texto: no
create  2026-11-22T04:52:56Z  texto: no
```

### Garantía de caudal: pruebas de carga

`tests/carga.sh` manda N ediciones sintéticas, con la forma de las de Wikimedia, lo más rápido posible a un tópico aparte (`carga`). El sink lo guarda en `raw.carga`, con el mismo sharding y las mismas garantías que las fuentes reales. El script espera a que todas estén en MongoDB, cuenta las que llegaron y al final borra los eventos de prueba.

| Eventos | Tiempo total | Caudal de punta a punta | Perdidos |
| --- | --- | --- | --- |
| 100,000 | 12 s | ≈ 8,300 eventos/s | 0 |
| 1,000,000 | 54 s | ≈ 18,500 eventos/s | 0 |

La captura real promedia ≈ 75 eventos/s (≈ 6.5 millones al día). Con eventos reales, que pesan más (1 a 1.4 KB) y van a colecciones con más índices, el caudal baja a ≈ 2,000 eventos/s, como se vio al recuperar el apagado de 2.5 horas. Aun así es más de 25 veces el ritmo de llegada.

### Resiliencia: fallos durante la carga

La misma prueba con 300,000 eventos, con una falla a los 5 segundos. En las primeras cuatro, el proceso se mata desde fuera con `kill -9`, como si fallara solo, y la política `restart: unless-stopped` de Docker lo vuelve a levantar sin intervención.

| Falla | Recuperación | Resultado |
| --- | --- | --- |
| Primario del shard `s1` | Docker reinició el nodo en 1 s. Otro miembro asumió como primario a los 11 s (el tiempo de espera de elección de MongoDB es de 10 s) y `s1-1` lo recuperó después por su prioridad. | 300,000 de 300,000 en 39 s |
| Router `mongos` | Reiniciado en 1 s. El sink se reconectó solo. | 300,000 de 300,000 en 34 s |
| Broker `kafka-2` | Reiniciado al instante. Los productores y el sink siguieron con los otros dos brokers. | 300,000 de 300,000 en 48 s |
| Sink | Reiniciado al instante. Retomó desde el último offset confirmado. | 300,000 de 300,000 en 109 s |
| Shard `s1` sin mayoría (2 de 3 nodos apagados durante 60 s) | `s1` no puede elegir primario y rechaza escrituras (CP). El sink falla y Docker lo reinicia hasta que el shard vuelve. Mientras tanto, los eventos esperan en Kafka. | 300,000 de 300,000 en 150 s |

En ningún caso se perdió ni se duplicó un evento. La última prueba muestra en la práctica la justificación CAP: MongoDB prefiere dejar de escribir antes que aceptar datos inconsistentes, y Kafka absorbe esa falta de disponibilidad. La prueba con falla del sink tarda más porque el grupo de consumidores espera a que venza la sesión del miembro caído (45 s) antes de reasignar las particiones.

### Cómo correr las pruebas

`carga.sh` espera mientras sigan llegando eventos y solo da por perdidos los que faltan tras `ESPERA` segundos sin avance (tope total: `MAXIMO`, 3600 s). Siempre borra sus eventos de prueba, aunque falle, y avisa si el sink tiene atraso de eventos reales, porque entonces el caudal medido incluye ese atraso.

```bash
./tests/carga.sh 100000           # carga sin fallas
./tests/carga.sh 300000 mongo     # también: router, kafka, sink, shard
ESPERA=300 ./tests/carga.sh 100000   # segundos sin eventos nuevos antes de darlos por perdidos (180)
./tests/cursor.sh 120             # apaga los consumidores 2 minutos
docker exec tw-mongo-router mongosh -u admin -p <contraseña> --authenticationDatabase admin \
  --eval "$(cat tests/consultas.js)"
```

## Capa de procesamiento

La capa analítica convierte los eventos crudos de `raw` en datos limpios, enriquecidos y estructurados para consultas masivas. Tres jobs de Spark corren en cadena cada 30 minutos en el contenedor `processing`:

```mermaid
flowchart LR
    subgraph raw["MongoDB · raw (7 días)"]
        RB[(bluesky)]
        RM[(mastodon)]
        RW[(wikimedia)]
        RG[(gdelt)]
    end
    subgraph static["data/static"]
        E[entities.csv<br/>Wikidata]
        X[wikis · countries<br/>CAMEO · FIPS]
    end
    subgraph curated["MongoDB · curated"]
        P[(posts)]
        ED[(edits)]
        N[(news)]
        TW[(topic_windows)]
        AH[(article_hours)]
        CL[(clusters)]
        Q[(quality · job_state)]
    end
    subgraph cass["Cassandra"]
        M[(metrics_by_topic)]
        EA[(edits_by_article)]
        CD[(clusters_by_day)]
    end
    G[(Neo4j)]

    RB & RM -->|curate.py| P
    RW -->|curate.py| ED
    RG -->|curate.py| N
    E & X -.->|broadcast join| P & ED & N
    P & ED & N -->|transform.py| TW & AH & CL
    TW --> M
    AH --> EA
    CL --> CD
    P & ED & N & CL -->|graph.py| G
```

| Job | Entrada | Salida | Qué hace |
| --- | --- | --- | --- |
| [`curate.py`](processing/curate.py) | `raw.*` | `curated.posts`, `edits`, `news`, `quality` | Limpieza ([`clean.py`](processing/clean.py)) y enriquecimiento ([`enrich.py`](processing/enrich.py)) por tramos de una hora |
| [`transform.py`](processing/transform.py) | `curated.posts`, `edits`, `news` | `curated.topic_windows`, `article_hours`, `clusters`; Cassandra | Lógica de negocio: series de tiempo por tema con z-score, actividad por artículo, grupos de casi-duplicados |
| [`graph.py`](processing/graph.py) | `curated.*` | Neo4j | Grafo de cuentas, hashtags, entidades, editores, artículos y medios |

[`run.sh`](processing/run.sh) los encadena, y al final corre [`analysis.py`](processing/analysis.py) (ver [Análisis de resultados](#análisis-de-resultados)). Si uno falla, los siguientes no corren y la siguiente vuelta retoma desde el último tramo guardado.

### Procesamiento incremental e idempotente

- **Estado.** Cada job guarda en `curated.job_state` hasta qué `received_at` procesó, y en la siguiente corrida sigue desde ahí. Sin estado previo, empieza por lo más viejo que todavía guarda `raw` (7 días).
- **Tramos.** `curate` lee una hora de llegada a la vez, con un `$match` que MongoDB resuelve con el índice de `received_at`, así que nunca carga días completos en la memoria de los workers.
- **Tiempo del evento.** `transform` agrega por la hora del evento (`ts`), no por la de llegada. Cuando llegan eventos atrasados (por ejemplo, al recuperar un apagado), busca el evento más viejo del lote y recalcula todas las ventanas desde ahí.
- **Idempotencia.** Toda escritura es por llave: `replace` con upsert por `_id` en MongoDB y la llave primaria en Cassandra. Procesar dos veces el mismo tramo deja el mismo resultado.

### Limpieza

| Fuente | Duplicados y versiones | Tipos | Inconsistencias |
| --- | --- | --- | --- |
| Bluesky | Una fila por post (`did/rkey`): gana la `rev` más reciente. Si es un borrado, el post queda con `deleted = true` y sin texto. | `time_us` (µs) → timestamp; `createdAt` (texto) → timestamp | `createdAt` lo escribe el cliente: si se aleja más de 1 día de la hora del servidor, se descarta y se marca `clock_skew`. Idiomas `en-US` → `en`. Se descartan eventos `identity`. |
| Mastodon | Un post llega por varias instancias y con cada edición: una fila por `uri`, gana la última edición. `seen_on` guarda las instancias por las que llegó. | Fechas ISO → timestamp | El contenido es HTML: se quitan etiquetas y entidades (`&amp;`). |
| Wikimedia | Por `meta.id`. Se descartan `categorize` (repite cada edición) y los eventos `canary` de monitoreo. | `timestamp` (s) → timestamp; tamaños → `delta` | Detección de reversiones por el comentario en 12 idiomas (`Reverted`, `Deshecha`, `rückgängig`, `差し戻し`, ...). |
| GDELT | Por `GLOBALEVENTID`. | Todo llega como texto: `SQLDATE` → date, `DATEADDED` → timestamp, tono y escala de Goldstein → double, conteos → int | Vacíos → nulos; coordenadas fuera de rango o `(0, 0)` (error de geocodificación) → nulas. |

Los hashtags, títulos y nombres se normalizan a una **llave común**: minúsculas, sin acentos y solo letras y números. `#UnitedStates`, `United_States` y `UNITED STATES` dan `unitedstates`.

**Seudonimización.** Los identificadores de personas (DID de Bluesky, URL de la cuenta y del post en Mastodon, usuario o IP en Wikipedia) se reemplazan por `SHA-256(sal + id)` truncado a 20 caracteres. La sal (`TW_SALT`) solo la conoce Spark: sin ella no se puede revertir el seudónimo ni comprobar un identificador adivinado. El seudónimo es estable, así que se puede seguir la actividad de una cuenta sin saber quién es. De Wikipedia solo se conserva si la edición fue **anónima** (IP o cuenta temporal), no la IP.

**Derecho al olvido en curated.** Un borrado de Bluesky reemplaza al post en `curated.posts` sin su texto. Cuando una cuenta se elimina o es dada de baja, `curate` busca sus posts en `curated` y les quita el texto. Además, `curated.posts` caduca a los 7 días, igual que `raw`.

### Enriquecimiento

Los datasets estáticos viven en [`data/static/`](data/static) y se generan una sola vez con [`data/build_static.py`](data/build_static.py). Están en el repositorio, así que el procesamiento no necesita internet. Son tablas chicas (≈ 550 KB): Spark las manda completas a cada worker (*broadcast join*) en lugar de mover los datos grandes.

| Dataset | Origen | Filas | Contexto que agrega |
| --- | --- | --- | --- |
| `entities.csv` | Wikidata (SPARQL) | 9,903 nombres de 847 entidades | Países, capitales, jefes de Estado y de gobierno en funciones, organismos (ONU, OTAN, UE, FMI, ...) y empresas tecnológicas, con sus nombres en 7 idiomas. Es la **llave entre fuentes**: un hashtag `#ucrania`, el artículo `Ukraine` y el actor `UKRAINE` de GDELT quedan unidos en la entidad `Q212`. |
| `wikis.csv` | Sitematrix de Wikimedia | 1,073 | Idioma y proyecto de cada wiki (`eswiki` → español, Wikipedia). |
| `countries.csv` | Wikidata | 209 | Códigos FIPS (los que usa GDELT), ISO 3166, nombre en español y continente. |
| `cameo_events.csv`, `cameo_countries.csv`, `cameo_types.csv` | Codebook de GDELT | 310 / 261 / 39 | Descripción del tipo de evento (`190` → *Use conventional military force*), país y tipo de cada actor (`MIL` → *Military*). |
| `fips_countries.csv` | GDELT | 274 | Nombres de territorios FIPS que no están en Wikidata. |
| `nsfw_tags.csv` | Escrita a mano a partir de los datos (no la genera `build_static.py`) | 38 | Hashtags sexuales inequívocos y 2 fragmentos que la capa analítica descarta (ver [Consideraciones éticas](#consideraciones-éticas)). |

| Destino | Campos agregados |
| --- | --- |
| `posts` | `entities` (por hashtag o por n-gramas de 1 a 3 palabras del texto), `lang_name`, y en Mastodon `author_age_days` (antigüedad de la cuenta al publicar) |
| `edits` | `lang`, `project`, `entities` (el artículo trata de la entidad) |
| `news` | `event_desc`, `root_desc`, `quad_label` (cooperación o conflicto, verbal o material), `place_country`, `place_iso2`, `continent`, nombres de país y tipo de los actores, `entities` (actores y país del lugar) |

Para evitar falsos positivos, en el texto libre no se buscan nombres de menos de 4 letras ni nombres ambiguos (`Chad`, `Jordan`, `Georgia`, `Turkey`, `Apple`, ...); esos solo cuentan como hashtag o título.

### Transformación

**1. Temas por ventana (`curated.topic_windows` → Cassandra `metrics_by_topic`).** Un tema es un hashtag (`#ukraine`) o una entidad (`Ukraine`). Por cada tema, fuente y ventana de 15 minutos se cuentan los eventos y los autores distintos. Para Wikipedia solo cuentan las ediciones humanas a artículos. Después se calcula el **z-score** de cada ventana contra las 96 anteriores (24 h) del mismo tema y fuente, más una fuente `all` que suma las cuatro:

```
z = (eventos − media) / max(desviación, √media, 1)
```

Las ventanas sin eventos cuentan como cero, así que la media y la varianza se calculan con sumas entre 96 y no con un promedio de las ventanas guardadas. El piso de la desviación evita que un tema nuevo con 3 menciones dé un z-score infinito.

**2. Artículos por hora (`curated.article_hours` → Cassandra `edits_by_article`).** Por artículo y hora: ediciones humanas y de bots, editores distintos, ediciones anónimas, reversiones y bytes cambiados. Es la base para detectar guerras de ediciones.

**3. Grupos de casi-duplicados (`curated.clusters` → Cassandra `clusters_by_day`).** Detecta textos casi idénticos publicados por cuentas distintas en la misma hora, una de las señales clásicas de comportamiento coordinado:

1. Se normaliza el texto (sin URLs, menciones, signos ni acentos) y se descartan los posts de menos de 40 caracteres.
2. Las copias exactas se agrupan por el hash del texto. LSH solo compara un representante por texto: una cadena copiada 10,000 veces no genera 10⁸ pares.
3. **MinHash + LSH** (Spark ML) sobre trigramas de palabras encuentra pares con similitud de Jaccard ≥ 0.7 publicados con menos de 10 minutos de diferencia.
4. Los pares se unen en grupos (componentes conexas por propagación de la etiqueta mínima).
5. Se guardan los grupos con 3 o más posts de 2 o más cuentas, con su tamaño, número de cuentas, variantes del texto, duración, fuentes, idiomas y hashtags.

**4. Grafo (Neo4j).**

```mermaid
flowchart LR
    A((Account)) -->|USED n| H((Hashtag))
    H -->|CO_OCCURS n| H
    A -->|MENTIONS n| EN((Entity))
    H -->|REFERS_TO| EN
    A -->|SIMILAR clusters| A
    U((Editor)) -->|EDITED n, reverts| AR((Article))
    AR -->|ABOUT| EN
    D((Domain)) -->|COVERS n, tone| EN
```

Es la base para los algoritmos de la Etapa 5: comunidades de cuentas que publican lo mismo (`SIMILAR`), centralidad de hashtags (`CO_OCCURS`) y qué medios cubren qué entidades y con qué tono (`COVERS`). Las cuentas y los editores son seudónimos.

### Esquema de `curated`

| Colección | Llave | Caduca | Campos principales |
| --- | --- | --- | --- |
| `posts` | seudónimo del post | 7 días | `raw_id`, `source`, `author`, `ts`, `text`, `lang`, `hashtags`, `mentions`, `domains`, `entities`, `deleted`, `versions` |
| `edits` | `meta.id` | 30 días | `raw_id`, `wiki`, `lang`, `title`, `ts`, `editor`, `anon`, `bot`, `delta`, `is_revert`, `entities` |
| `news` | `GLOBALEVENTID` | No | `raw_id`, `event_date`, `ts`, códigos y descripciones CAMEO, `goldstein`, `avg_tone`, actores, lugar, `domain`, `entities` |
| `topic_windows` | tema, fuente y ventana | No | `events`, `authors`, `kind`, `qid` |
| `article_hours` | wiki, título y hora | No | `edits`, `bot_edits`, `editors`, `anon_edits`, `reverts`, `bytes_changed` |
| `clusters` | id del grupo | No | `size`, `authors`, `variants`, `first_seen`, `last_seen`, `members`, `posts` |
| `quality` | fuente y tramo | No | `raw`, `curated`, `discarded`, `with_entities`, nulos por campo |

Cada documento limpio conserva el **`raw_id`** del evento del que salió: es la liga para rastrear un dato desde la ingesta hasta el análisis (Etapa 5). `posts`, `edits` y `news` están repartidas entre los shards por hash del `_id`, como `raw`.

### Calidad de datos

`curate` guarda en `curated.quality`, por fuente y tramo, cuántos eventos crudos entraron, cuántos documentos limpios salieron, cuántos se descartaron (duplicados, versiones anteriores, eventos sin interés), cuántos quedaron ligados a alguna entidad y los nulos por campo. Resumen:

```bash
docker exec tw-mongo-router mongosh -u analyst -p <contraseña> --authenticationDatabase admin --quiet --eval '
  db.getSiblingDB("curated").quality.aggregate([{ $group: { _id: "$source",
    raw: { $sum: "$raw" }, curated: { $sum: "$curated" }, discarded: { $sum: "$discarded" },
    with_entities: { $sum: "$with_entities" } } }]).forEach(printjson)'
```

### Pruebas

| Archivo | Qué comprueba |
| --- | --- |
| [`processing/tests/test_processing.py`](processing/tests/test_processing.py) | 11 pruebas de las funciones de limpieza, enriquecimiento y transformación con eventos de ejemplo: versiones y borrados de Bluesky, fechas inconsistentes, duplicados de Mastodon entre instancias, reversiones y ediciones anónimas o sin usuario, tipos y coordenadas de GDELT, filtro de contenido sexual, entidades por hashtag y por texto (y que un nombre ambiguo no cuente), z-score con línea base plana y pico, componentes conexas y grupos de casi-duplicados. |
| [`processing/tests/test_pipeline.py`](processing/tests/test_pipeline.py) | Los tres jobs de punta a punta con las bases cambiadas por un almacén en memoria: estado incremental, que el post borrado no cuente, métricas, artículos, grupos y aristas del grafo. |

Las dos suites pasan en Spark 3.5.7 local (19 pruebas). Corren sin bases de datos, con la imagen de [`spark/Dockerfile`](spark/Dockerfile): la oficial no trae `numpy`, y sin él `pyspark.ml` (n-gramas y MinHash) no importa:

```bash
docker compose run --rm --no-deps processing /opt/spark/bin/spark-submit --master "local[2]" /jobs/tests/test_processing.py
docker compose run --rm --no-deps processing /opt/spark/bin/spark-submit --master "local[2]" /jobs/tests/test_pipeline.py
```

## Preguntas de análisis

1. ¿Qué narrativas registran aumentos extraordinarios de publicaciones?
2. ¿Existen grupos de publicaciones similares realizadas en intervalos muy cortos?
3. ¿Qué artículos presentan picos de ediciones y posibles reversiones?
4. ¿Coinciden temporalmente las anomalías de Bluesky y Wikipedia?
5. ¿Qué temas y patrones merecen una alerta para revisión humana?

Cada pregunta se responde con una consulta de [Análisis de resultados](#análisis-de-resultados) y una pestaña del dashboard. Además se analizan el tono de la cobertura por país (GDELT) y la centralidad de hashtags en el grafo (Neo4j GDS).

## Análisis de resultados

La Etapa 5 convierte los datos procesados en respuestas a las [preguntas de análisis](#preguntas-de-análisis). El job [`analysis.py`](processing/analysis.py) corre al final de cada vuelta de `processing` (cada 30 minutos) sobre la ventana de los últimos 7 días y escribe sus resultados en `curated.insight_*`, `curated.alerts` y la tabla `alerts_by_day` de Cassandra. El [dashboard](#dashboard) los muestra en vivo y [`report.py`](dashboard/report.py) los documenta en este README.

```mermaid
flowchart LR
    subgraph curated["MongoDB · curated"]
        TW[(topic_windows)]
        AH[(article_hours)]
        CL[(clusters)]
        N[(news)]
    end
    M[(Cassandra<br/>metrics_by_topic)]
    A[analysis.py<br/>Spark]
    subgraph out["Resultados"]
        I[(curated.insight_*)]
        AL[(curated.alerts<br/>Cassandra alerts_by_day)]
        L[(curated.lineage)]
    end
    G[(Neo4j<br/>GDS)]
    D[Dashboard<br/>Streamlit]
    R[report.py<br/>docs/resultados · README]

    TW & AH & CL & N & M --> A --> I & AL & L
    I & AL & L --> D & R
    G --> D & R
```

### Consultas analíticas

| # | Pregunta | Técnica | Dónde corre | Resultado |
| --- | --- | --- | --- | --- |
| 1 | ¿Qué narrativas registran aumentos extraordinarios? | z-score contra las 24 h anteriores del mismo tema y agrupación de ventanas consecutivas en episodios (*gaps and islands*) | Spark · [`spikes`](processing/analysis.py) | `insight_spikes` |
| 2 | ¿Hay grupos de publicaciones similares en intervalos muy cortos? | MinHash + LSH (Etapa 4), puntuación por cuentas, tamaño y rapidez; cuentas que reaparecen en varios grupos | Spark · [`cluster_ranking`, `recurrent_accounts`](processing/analysis.py) | `insight_clusters`, `insight_accounts` |
| 3 | ¿Qué artículos presentan picos de ediciones y reversiones? | Ediciones humanas por artículo y hora: tasa de reversión, ediciones anónimas, concentración en la hora pico | Spark · [`edit_wars`](processing/analysis.py) | `insight_edit_wars` |
| 4 | ¿Coinciden temporalmente las anomalías de las redes y de Wikipedia? | Correlación de Pearson con desfases de −6 a +6 h entre series horarias por entidad; las noticias de GDELT como control | Spark · [`cross_platform`](processing/analysis.py) | `insight_cross` |
| 5 | ¿Cómo cambia la cobertura de cada país? | Tono diario ponderado por menciones y pendiente de una regresión lineal (`regr_slope`) | Spark · [`news_tone`](processing/analysis.py) | `insight_news_tone`, `insight_news_trend` |
| 6 | ¿Qué hashtags conectan más conversaciones y qué narrativas forman? | PageRank ponderado y Louvain sobre `CO_OCCURS`; componentes conexas (WCC) sobre `SIMILAR` | Neo4j GDS · [`data.py`](dashboard/data.py) | Pestaña *Grafo* |
| 7 | ¿Qué temas merecen una alerta para revisión humana? | Combinación ponderada de las señales anteriores por tema y día | Spark · [`alerts`](processing/analysis.py) | `alerts`, `alerts_by_day` |

**1. Episodios de pico.** Una ventana de 15 minutos es pico si su z-score es ≥ 4 y tiene al menos 20 eventos. Las ventanas pico consecutivas de un tema forman un episodio: dentro de un tema, su número de ventana menos su posición en la lista es constante.

```python
n = (F.unix_timestamp("window_start") / 900).cast("long")
hot = z.where((F.col("zscore") >= 4) & (F.col("events") >= 20)).withColumn("n", n)
episodes = (hot.withColumn("island", F.col("n") - F.row_number().over(Window.partitionBy("topic", "source").orderBy("n")))
               .groupBy("topic", "source", "island")
               .agg(F.min("window_start").alias("start"), F.max("zscore").alias("peak_z"), F.max_by("baseline", "zscore"), ...))
```

Para cada episodio también se guarda qué fuentes subieron a la vez (z ≥ 3 en Bluesky, Mastodon, Wikipedia o GDELT por separado): un pico que aparece en una sola red es más sospechoso que uno que aparece en todas.

**2. Coordinación.** Cada grupo de casi-duplicados recibe una puntuación que crece con las cuentas y las publicaciones y decrece con la duración: `log2(1 + cuentas) · log2(1 + posts) / log2(2 + minutos)`. Que una cuenta aparezca en varios grupos no prueba nada por sí solo, pero es la pista que un analista revisaría primero.

**3. Disputas en Wikipedia.** `puntuación = reversiones × tasa de reversión × log2(1 + editores-hora)`. La tasa premia el conflicto y no solo el volumen; los editores-hora distinguen una disputa entre muchas personas del vandalismo de una sola.

**4. Entre plataformas.** Para cada entidad se toma el desfase con la correlación más alta. Un desfase positivo en *redes → Wikipedia* quiere decir que Wikipedia reacciona después de las redes; en *noticias → redes*, que las redes reaccionan a las noticias. La correlación se calcula con un *self-join* por segundos Unix desplazados:

```python
pairs = a.crossJoin(lags).join(b, (F.col("qid") == F.col("qb")) & (F.col("tb") == F.col("t") + F.col("lag") * 3600))
best = pairs.groupBy("qid", "lag").agg(F.corr("x", "y").alias("r"))   # y la fila con mayor r por entidad
```

**6. Grafo.** Se proyecta el grafo en memoria con Cypher, se corren los algoritmos y se libera la proyección:

```cypher
MATCH (a:Hashtag)-[r:CO_OCCURS]->(b:Hashtag) WHERE r.n >= $min_n
WITH gds.graph.project('tw_tags', a, b, {relationshipType: 'CO_OCCURS', relationshipProperties: r {.n}},
                       {undirectedRelationshipTypes: ['CO_OCCURS']}) AS g
RETURN g.nodeCount, g.relationshipCount;

CALL gds.pageRank.stream('tw_tags', {relationshipWeightProperty: 'n'}) YIELD nodeId, score
RETURN gds.util.asNode(nodeId).tag AS hashtag, score ORDER BY score DESC LIMIT 25;
```

**7. Alertas.** Cada señal se normaliza de 0 a 1 y se pondera:

| Señal | Peso | Valor |
| --- | --- | --- |
| Pico | 0.4 | z-score máximo del día ÷ 20, saturado en 1 |
| Coordinación | 0.3 | Mejor grupo de casi-duplicados con el hashtag del tema o con un alias de su entidad ÷ 8 |
| Wikipedia | 0.2 | Disputa en un artículo ligado a la entidad ÷ 10 |
| Sin noticias | 0.1 | 1 si la entidad sube en redes sin correlación (r < 0.3) con las noticias |

Una alerta se emite con puntuación ≥ 0.35 y al menos dos señales (o un pico con z ≥ 8). Su sujeto es siempre un **tema**, nunca una persona, y guarda la evidencia que la explica en formato JSON. Su `_id` se deriva del tema y el día, así que recalcular no la duplica. Cassandra la sirve por día, la consulta del tablero:

```sql
SELECT topic, kind, score, evidence FROM truthwatch.alerts_by_day WHERE day = '2026-12-14';
```

### Trazabilidad: del evento crudo a la alerta

Cada documento limpio conserva el `raw_id` del evento del que salió, y cada agregado se puede reconstruir desde las capas anteriores. En cada corrida, `analysis.py` toma la alerta más alta y sigue un post real hacia atrás hasta `raw`. Guarda la cadena completa en `curated.lineage`, igual que una edición de Wikipedia hasta su disputa y una noticia de GDELT hasta el tono de su país.

```mermaid
flowchart LR
    R["raw.bluesky<br/>evento del firehose<br/><code>_id = did/colección/rkey</code>"]
    C["curated.posts<br/>limpio, seudónimo, entidades<br/><code>raw_id</code>"]
    T["curated.topic_windows<br/>tema × fuente × 15 min"]
    M["Cassandra metrics_by_topic<br/>línea base y z-score"]
    S["curated.insight_spikes<br/>episodio de pico"]
    A["alerts · alerts_by_day<br/>tema, puntuación, evidencia"]
    R -->|curate.py| C -->|transform.py| T -->|transform.py| M -->|analysis.py| S -->|analysis.py| A
```

La pestaña *Datos y trazabilidad* del dashboard muestra la cadena documento por documento, y [`docs/resultados/trazabilidad.md`](docs/resultados/trazabilidad.md) guarda una copia. En todas las etapas, el identificador de la cuenta se cambia por el mismo seudónimo que usa `curated` (también dentro del `raw_id`), y en la cruda se omiten además los comentarios y los nombres de usuario. La copia del repositorio tampoco incluye el texto de los posts, y `report.py` revisa antes de escribir que no quede ningún identificador de Bluesky.

### Ciclo de vida del dato

| Etapa | Dónde | Granularidad | Retención | Quién lo lee |
| --- | --- | --- | --- | --- |
| Crudo | MongoDB `raw.*` | Un documento por evento, tal como llegó | 7 días (TTL) | Spark (`curate.py`) |
| Limpio y enriquecido | MongoDB `curated.posts`, `edits`, `news` | Un documento por evento, sin duplicados y con seudónimos | 7 días los posts y 30 días las ediciones (TTL); GDELT sin TTL | Spark |
| Agregado | `curated.topic_windows`, `article_hours`, `clusters`; Cassandra | Tema × 15 min, artículo × hora, grupo | Lo que dure la fuente | Spark, dashboard |
| Grafo | Neo4j | Cuentas, hashtags, entidades, artículos, medios | Acumulativo | GDS, dashboard |
| Información estratégica | `curated.insight_*`, `alerts`, `lineage`; Cassandra `alerts_by_day` | Episodio, grupo, artículo, entidad, país, alerta | Se recalcula cada 30 min sobre 7 días | Dashboard, reporte |

Cada etapa resume la anterior. Millones de eventos crudos se reducen a unas cuantas decenas de alertas, y cada una se puede rastrear de regreso. Los borrados de Bluesky se propagan a `curated` y, en la siguiente corrida, desaparecen también de los agregados y de los resultados.

### Dashboard

[`dashboard/app.py`](dashboard/app.py) (Streamlit + Altair) lee las tres bases con usuarios de solo lectura: `analyst` en MongoDB y `web_reader` en Cassandra, este con consistencia `ONE` para seguir respondiendo aunque caigan dos nodos. Arriba de las pestañas, un tablero de evidencias une los temas con más evidencia con las señales que los pusieron en revisión. Cada pestaña responde una pregunta y pone la tabla con los datos junto a la gráfica:

| Pestaña | Contenido |
| --- | --- |
| Inicio | Para qué existe el tablero, cifras de la semana, las alertas principales, la serie del tema con la alerta más alta y cómo funciona el sistema |
| Alertas | Temas para revisión humana con sus señales y la serie del tema |
| Narrativas | Episodios de pico y la serie de cada tema contra su línea base |
| Coordinación | Grupos de casi-duplicados, cuentas que reaparecen y comunidades del grafo (WCC) |
| Wikipedia | Artículos en disputa |
| Entre plataformas | Patrón dominante por entidad y sus tres series superpuestas |
| Noticias | Cambio del tono por país y medios con más cobertura |
| Grafo | PageRank y comunidades de hashtags (Louvain) |
| Datos y trazabilidad | Volumen por fuente, eventos descartados, el embudo del ciclo de vida y las tres cadenas, documento por documento |

Las secciones son independientes: si una base no responde, esa sección lo avisa y las demás siguen funcionando. Las gráficas y sus librerías van incluidas en el contenedor, así que el tablero no necesita internet: basta con la red entre el navegador y el servidor.

```bash
docker compose up -d --build dashboard proxy    # http://localhost:8501 en el servidor
tailscale funnel --bg 8501                      # https://<servidor>.<tailnet>.ts.net en internet
```

El dashboard no publica ningún puerto: delante tiene `proxy`, un Caddy que pide el usuario y la contraseña de `DASHBOARD_USER` y `DASHBOARD_PASSWORD` ([`dashboard/Caddyfile`](dashboard/Caddyfile)). Ese proxy escucha solo en `127.0.0.1:8501`, y Tailscale Funnel lo publica por HTTPS, así que se puede ver desde cualquier red sin instalar Tailscale. La conexión sale del servidor, así que no hay que abrir puertos en el router. Las bases de datos y Spark nunca se exponen. Funnel requiere activar MagicDNS y los certificados HTTPS en la consola de Tailscale. Para limitarlo solo al equipo, `tailscale serve --bg 8501` en lugar de `funnel`. Para probar la interfaz sin el clúster existe un modo con datos sintéticos, que el tablero anuncia en rojo arriba de todo:

```bash
cd dashboard && pip install -r requirements.txt && TW_SAMPLE=1 streamlit run app.py
```

### Resultados

Las cifras, tablas y gráficas de esta sección las genera [`report.py`](dashboard/report.py) con los datos del clúster. Cada gráfica tiene al lado su CSV en [`docs/resultados/`](docs/resultados/). Para actualizarlas:

```bash
docker compose run --rm dashboard python report.py
```

<!-- resultados:inicio -->

<sub>Generado el 18 dic 2026 a las 04:03 UTC con `dashboard/report.py` sobre la ventana de 7 días del clúster.</sub>

#### Resumen

La capa de ingesta guardó **18,407,897 eventos crudos**, que la capa analítica convirtió en **11,595,648 documentos limpios**
(63.0 %) y descartó 6,812,249 entre duplicados, versiones anteriores y eventos sin interés analítico. Datos capturados del 16 dic 2026 al 18 dic 2026.

| Fuente | Crudos | Limpios | Descartados | Ligados a una entidad |
| --- | --- | --- | --- | --- |
| GDELT (noticias) | 223,662 | 223,662 | 0 | 96.3 % |
| Mastodon | 603,157 | 592,651 | 10,506 | 22.6 % |
| Wikipedia | 6,431,190 | 3,861,460 | 2,569,730 | 0.1 % |
| Bluesky | 11,149,888 | 6,917,875 | 4,232,013 | 5.8 % |

![Eventos crudos limpios y descartados por fuente](docs/resultados/00_calidad.png)

<sub>Datos: [`docs/resultados/00_calidad.csv`](docs/resultados/00_calidad.csv)</sub>

![Volumen en cada etapa del ciclo de vida del dato](docs/resultados/00_ciclo_de_vida.png)

<sub>Datos: [`docs/resultados/00_ciclo_de_vida.csv`](docs/resultados/00_ciclo_de_vida.csv)</sub>

#### 1. Narrativas con aumentos extraordinarios

Se detectaron **2,139 episodios de pico** en la semana (600 de entidades y 1,539 de hashtags).
El más fuerte fue **#epetitionstatus**, con un z-score de **294.0** el 17 de diciembre a las 04:15 UTC:
294 eventos en 15 minutos contra una línea base de 0.0. 6 de los 10 picos principales subieron en más de una fuente a la vez.

![Picos más extraordinarios](docs/resultados/01_picos.png)

<sub>Datos: [`docs/resultados/01_picos.csv`](docs/resultados/01_picos.csv)</sub>

| Tema | Inicio (UTC) | Ventanas de 15 min | z máx. | Eventos en el pico | Fuentes |
| --- | --- | --- | --- | --- | --- |
| #epetitionstatus | 17 dic 04:15 | 1 | 294.0 | 294 | Bluesky, Mastodon |
| #d19 | 17 dic 04:15 | 1 | 258.0 | 258 | Bluesky, Mastodon |
| #schneckyirl | 16 dic 23:00 | 1 | 180.9 | 181 | Bluesky |
| #てつりょー | 17 dic 15:00 | 2 | 171.9 | 172 | Bluesky |
| #tetsuryo | 17 dic 15:00 | 2 | 164.0 | 164 | Bluesky, Mastodon |
| #sekamajo | 16 dic 13:00 | 2 | 159.0 | 159 | Bluesky, Mastodon |
| #せかまじょ | 16 dic 13:00 | 2 | 149.0 | 149 | Bluesky |
| #kaarst | 17 dic 05:00 | 1 | 144.0 | 144 | Mastodon |
| #ukfuel | 16 dic 10:00 | 1 | 136.9 | 137 | Bluesky, Mastodon |
| #pumpr | 16 dic 10:00 | 1 | 136.9 | 137 | Bluesky, Mastodon |

![Serie de #epetitionstatus contra su línea base](docs/resultados/01_pico_principal.png)

<sub>Datos: [`docs/resultados/01_pico_principal.csv`](docs/resultados/01_pico_principal.csv)</sub>

#### 2. Publicaciones casi idénticas en intervalos cortos

Entre los **500 grupos con mayor puntuación** de 3 o más publicaciones casi idénticas de 2 o más cuentas, **72** reúnen a 10 cuentas o más.
El 44 % son copias exactas del mismo texto y la mitad de los grupos duró menos de 0.1 minutos.
El grupo más fuerte juntó a **25 cuentas** con 25 publicaciones en 0.1 minutos.
500 seudónimos aparecen en dos o más grupos.

![Grupos de casi-duplicados](docs/resultados/02_coordinacion.png)

<sub>Datos: [`docs/resultados/02_coordinacion.csv`](docs/resultados/02_coordinacion.csv)</sub>

| Primer post (UTC) | Cuentas | Posts | Variantes | Duración | Hashtags |
| --- | --- | --- | --- | --- | --- |
| 17 dic 19:45 | 25 | 25 | 1 | 0.1 min | — |
| 17 dic 05:34 | 96 | 96 | 96 | 3.0 min | #aichachfriedberg #amberg #ambergsulzbach #ansbach #aschaffenburg |
| 17 dic 13:38 | 23 | 23 | 23 | 0.3 min | #altenburgerland #eisenach #erfurt #gera #ilmkreis |
| 17 dic 12:54 | 23 | 23 | 23 | 0.4 min | #altenburgerland #eisenach #erfurt #gera #ilmkreis |
| 16 dic 14:10 | 12 | 12 | 12 | 0.0 min | #afc #avfc #bhafc #cfc #coys |
| 17 dic 23:16 | 16 | 17 | 1 | 0.6 min | #ajthehacker #scifianimation |
| 17 dic 18:00 | 156 | 916 | 1 | 59.1 min | #outage #outage2885319 #outage2885358 #outage2885368 #outage2885373 |
| 16 dic 20:00 | 157 | 912 | 1 | 59.8 min | #outage #outage2885022 #outage2885056 #outage2885066 #outage2885117 |
| 16 dic 11:10 | 12 | 12 | 12 | 0.2 min | #chemnitz #dresden #erzgebirgskreis #hochwasser #landkreisbautzen |
| 16 dic 18:00 | 157 | 897 | 1 | 60.0 min | #outage #outage2885019 #outage2885047 #outage2885049 #outage2885078 |

En el grafo, las cuentas que comparten grupos forman **15 componentes** de 3 o más cuentas (WCC); el mayor tiene 10,271 cuentas.

#### 3. Artículos con picos de ediciones y reversiones

**219 artículos** tuvieron al menos 10 ediciones humanas y 2 reversiones en la semana. El más disputado fue **Header (association football)** (enwiki):
35 de 90 ediciones fueron reversiones (39 %), con 35 ediciones en su hora pico
y 46 % de ediciones anónimas.

![Artículos de Wikipedia en disputa](docs/resultados/03_wikipedia.png)

<sub>Datos: [`docs/resultados/03_wikipedia.csv`](docs/resultados/03_wikipedia.csv)</sub>

| Wiki | Artículo | Ediciones | Reversiones | Tasa | Anónimas | Puntuación |
| --- | --- | --- | --- | --- | --- | --- |
| enwiki | Header (association football) | 90 | 35 | 39 % | 46 % | 78.7 |
| enwiki | Avengers: Doomsday | 362 | 51 | 14 % | 0 % | 56.4 |
| eswiki | Avengers: Doomsday | 83 | 26 | 31 % | 24 % | 46.2 |
| eswiki | Supernanny | 16 | 11 | 69 % | 50 % | 17.6 |
| wikidatawiki | Q1754579 | 44 | 22 | 50 % | 0 % | 17.4 |
| enwiki | Millennium Prize Problems | 13 | 8 | 62 % | 46 % | 16.4 |
| enwiki | Hawaiian pizza | 10 | 9 | 90 % | 50 % | 16.2 |
| simplewiki | Identitarian movement | 18 | 9 | 50 % | 22 % | 16.1 |
| enwiki | Bucky Irving | 118 | 17 | 14 % | 28 % | 15.1 |
| enwiki | Melanie Maher | 11 | 9 | 82 % | 55 % | 14.7 |

#### 4. Coincidencia entre plataformas

Se correlacionaron las series horarias de **303 entidades** con actividad en redes durante al menos 12 horas.
En el 22 % las noticias anteceden a las redes (una explicación orgánica); en el 1 %
Wikipedia reacciona después de las redes, y en el 77 % no hay una relación clara.

![Patrón dominante por entidad](docs/resultados/04_entre_plataformas.png)

<sub>Datos: [`docs/resultados/04_entre_plataformas.csv`](docs/resultados/04_entre_plataformas.csv)</sub>

Entidades donde Wikipedia sigue más de cerca a las redes:

| Entidad | r redes→wiki | Desfase (h) | r noticias→redes | Eventos en redes | Ediciones |
| --- | --- | --- | --- | --- | --- |
| Bart De Wever | 0.64 | 2.0 | — | 154 | 13 |
| Panama | 0.56 | 2.0 | 0.37 | 329 | 2 |

![Series de Bart De Wever](docs/resultados/04_entidad.png)

<sub>Datos: [`docs/resultados/04_entidad.csv`](docs/resultados/04_entidad.csv)</sub>

#### 5. Tono de la cobertura por país

Se midió la tendencia del tono en **89 países** con al menos 200 eventos y 3 días de datos. El mayor deterioro fue en
**Baréin**: el tono promedio cambió -5.01 puntos por día (promedio de la semana -2.19;
45 % de los eventos fueron de conflicto material).

![Cambio del tono de la cobertura por país](docs/resultados/05_noticias.png)

<sub>Datos: [`docs/resultados/05_noticias.csv`](docs/resultados/05_noticias.csv)</sub>

Medios que cubren más entidades (Neo4j):

| Medio | Entidades | Eventos | Tono |
| --- | --- | --- | --- |
| riotimesonline.com | 116 | 2,219 | -1.35 |
| allafrica.com | 104 | 2,291 | -1.49 |
| bignewsnetwork.com | 96 | 1,528 | 0.34 |
| aa.com.tr | 93 | 1,986 | -2.24 |
| arabnews.com | 93 | 1,668 | -2.63 |
| aljazeera.com | 92 | 1,750 | -3.78 |
| dailymail.com | 85 | 3,103 | -3.26 |
| freemalaysiatoday.com | 84 | 1,101 | -3.88 |
| timesofindia.indiatimes.com | 78 | 2,073 | -2.42 |
| winnipegfreepress.com | 77 | 1,451 | -1.41 |

#### 6. Centralidad y comunidades de hashtags

Sobre el grafo de co-ocurrencia de hashtags (aristas con 3 o más posts), PageRank ubica a **#news** como el hashtag que conecta más conversaciones.
Louvain separa **15 comunidades** de 3 o más hashtags, cada una una narrativa distinta.

![Hashtags más centrales](docs/resultados/06_grafo.png)

<sub>Datos: [`docs/resultados/06_grafo.csv`](docs/resultados/06_grafo.csv)</sub>

| Comunidad | Hashtags | Ejemplos |
| --- | --- | --- |
| 26 | 5628 | #europa #trump #news #estadosunidos #tennis #health #venezuela #madrid |
| 5471 | 3993 | #navidad #ttrpg #worldbuilding #ttrpgrising #ttrpgpodcast #worldanvil #ttrpgart #ttrpgdesign |
| 2713 | 3052 | #phishing #inteligenciaartificial #smallbusiness #training #privacy #nft #kunstlicheintelligenz #funding |
| 3291 | 2734 | #twitch #vtuber #youtube #nsfwgames #steam #statistics #ram #valencia |
| 3678 | 2570 | #music #tickets #first #is #women #review #omaha #school |
| 5589 | 2528 | #espana #historia #trending #tendencias #gripe #sociedad #prestaciones #trabajo |
| 631 | 2363 | #photography #weather #shipping #outdoorlife #getoutside #winter #outdoors #meteo |
| 79 | 2216 | #realmadrid #randomplace #soccer #football #streetview #losangeles #premierleague #sanjose |

#### 7. Temas para revisión humana

La combinación de señales produjo **715 alertas** en la semana: 620 de pico, 71 de coordinación, 24 de pico sin noticias.

![Temas para revisión humana](docs/resultados/07_alertas.png)

<sub>Datos: [`docs/resultados/07_alertas.csv`](docs/resultados/07_alertas.csv)</sub>

| Día | Tema | Señal principal | Puntuación | Señales | z máx. | Cuentas en el grupo | Artículo en disputa |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 16 dic | #lfc | Coordinación | 0.70 | 2 | 27.9 | 12 | — |
| 16 dic | #ynwa | Coordinación | 0.70 | 2 | 27.4 | 12 | — |
| 16 dic | #nufc | Coordinación | 0.70 | 2 | 24.8 | 12 | — |
| 17 dic | #mow3 | Coordinación | 0.70 | 2 | 23.0 | 23 | — |
| 17 dic | #cl67569326 | Coordinación | 0.67 | 2 | 20.0 | 4 | — |
| 17 dic | #proverbs | Coordinación | 0.66 | 2 | 24.9 | 48 | — |
| 17 dic | #trust | Coordinación | 0.66 | 2 | 22.0 | 48 | — |
| 16 dic | Meta Platforms | Pico sin noticias | 0.64 | 3 | 23.0 | 4 | — |
| 17 dic | #goavsgo | Coordinación | 0.63 | 2 | 24.8 | 15 | — |
| 16 dic | Ukraine | Coordinación | 0.60 | 2 | 20.4 | 5 | — |

#### Trazabilidad

Las cadenas completas, etapa por etapa, están en [`docs/resultados/trazabilidad.md`](docs/resultados/trazabilidad.md).

<!-- resultados:fin -->

### Impacto para el negocio

TruthWatch está pensado para equipos de verificación de datos, redacciones y equipos de integridad de plataformas. Su valor es **ordenar la atención**: de millones de eventos por semana saca una lista corta de temas con la evidencia necesaria para decidir si vale la pena investigarlos.

- **Detección temprana.** Un episodio de pico se detecta en la siguiente vuelta de procesamiento (≤ 30 min) y viene con la línea base contra la que se compara. Un verificador sabe *cuánto* más de lo normal se está hablando de un tema, no solo que se habla.
- **Separar lo orgánico de lo sospechoso.** La correlación con las noticias distingue un tema que sube porque pasó algo (las redes reaccionan a GDELT) de uno que sube sin explicación aparente. La segunda es la firma típica de una campaña.
- **Coordinación medible.** Los grupos de casi-duplicados cuantifican cuántas cuentas publicaron lo mismo y en cuánto tiempo. Es una señal más objetiva que revisar publicaciones a mano y se puede auditar: cada grupo guarda sus miembros.
- **Wikipedia como termómetro.** Las disputas de edición muestran qué temas están en conflicto en una fuente de referencia, y el desfase con las redes dice si Wikipedia va detrás de la conversación o delante.
- **Contexto de cobertura.** El tono de GDELT por país y los medios que más cubren cada entidad ayudan a decidir dónde enfocar la verificación.
- **Responsabilidad.** Ninguna alerta acusa a una persona. El sistema señala temas y patrones, guarda la evidencia y la decisión final queda en manos de una persona.

### Pruebas del análisis

| Archivo | Qué comprueba |
| --- | --- |
| [`processing/tests/test_analysis.py`](processing/tests/test_analysis.py) | 5 pruebas de las consultas con datos construidos a mano: episodios de pico y sus fuentes, desfase de la correlación cruzada, disputas de Wikipedia, pendiente del tono y grupos con cuentas recurrentes. |
| [`processing/tests/test_pipeline.py`](processing/tests/test_pipeline.py) | Los cuatro jobs de punta a punta: una campaña sintética de 30 cuentas con el mismo texto genera un pico, un grupo y una alerta de coordinación. Una disputa de Wikipedia y noticias de GDELT completan las cadenas de trazabilidad, sin datos personales en la etapa cruda. |
| [`dashboard/tests/test_dashboard.py`](dashboard/tests/test_dashboard.py) | Las gráficas son Vega-Lite válido, con colores fijos por entidad y sin doble eje. Las nueve pestañas se dibujan sin errores y, sin bases de datos, cada sección avisa en lugar de romper la página. El reporte escribe sus PNG, CSV y el bloque del README sin texto de publicaciones. |

```bash
docker compose run --rm --no-deps processing /opt/spark/bin/spark-submit --master "local[2]" /jobs/tests/test_analysis.py
docker compose run --rm --no-deps dashboard python -m unittest discover tests
```

## Limitaciones

- **Una sola máquina física.** Las réplicas protegen contra la caída de procesos o nodos, no contra el apagado del equipo. Las pruebas de fallo se hacen a nivel de contenedor. El despliegue de referencia corre en una laptop que no está encendida 24/7. Al volver a encenderla, los consumidores recuperan lo que se perdió (ver la siguiente limitación).
- **Mastodon sin borrados.** Ver [Consideraciones éticas](#consideraciones-éticas); se mitiga con el TTL de 7 días.
- **GDELT llega por lotes** cada 15 minutos, no evento por evento.
- **Neo4j Community** no tiene alta disponibilidad ni roles.
- **Kafka sin autenticación**, protegido solo por el aislamiento de red.
- **Sin TLS.** Las conexiones no van cifradas: todo corre en la red interna de Docker o en `127.0.0.1`. Habría que agregarlo antes de exponer cualquier servicio.
- **Interfaz de Spark sin login.** El puerto 8080 solo se abre en `127.0.0.1`.
- **Espacio en disco.** Con el TTL de 7 días, el oplog limitado a 2 GB por nodo y Kafka con 24 h de retención, el proyecto se estabiliza en unos 120 GB.
- **Diccionario de entidades acotado.** Solo se reconocen las ≈ 850 entidades de `entities.csv`; los temas fuera de él se siguen por hashtag, pero no se cruzan entre fuentes. El texto en idiomas sin espacios (japonés, chino) solo se liga por hashtag.
- **Eventos muy atrasados.** Cuando llega un evento con fecha vieja (un post de Mastodon federado días después, una edición con fecha mal puesta), se recalcula solo la hora a la que pertenece, y como máximo 48 h antes de lo ya procesado. Un evento más viejo se guarda en `curated`, pero no cambia sus ventanas. Antes, un solo evento viejo obligaba a recalcular en bloque todo desde su fecha, hasta 7 días, en cada corrida.
- **Grupos por hora.** Los casi-duplicados se buscan dentro de cada hora: dos copias publicadas a las 10:59 y a las 11:01 quedan en grupos distintos.
- **Conteos del grafo.** Los contadores de Neo4j se suman en cada corrida. Si un job se interrumpe después de escribir en Neo4j y antes de guardar su estado, ese tramo se cuenta dos veces. `SIMILAR` no tiene este problema porque guarda conjuntos.
- **Correlación no es causalidad.** Que Wikipedia se mueva una hora después de las redes no prueba que las redes la movieran. El patrón entre plataformas es una pista para el analista, no una conclusión.
- **Umbrales sin calibrar.** Los umbrales (z ≥ 4, Jaccard ≥ 0.7, puntuación ≥ 0.35) y los pesos de las alertas se eligieron con criterio, no con datos etiquetados de campañas reales. Con casos verificados se podrían ajustar y medir la precisión.
- **Una sola contraseña compartida.** Streamlit no tiene autenticación propia: el dashboard queda en internet detrás de un usuario y contraseña comunes (basic auth), sin cuentas por persona ni registro de quién entra. Por eso el tablero solo muestra seudónimos.
- **Recuperación limitada.** Tras un apagado, cada fuente solo reenvía lo que todavía guarda su servicio (Jetstream, unas horas o días; Wikimedia, unos 7 días) y ningún consumidor pide más de 7 días atrás. Si Kafka pierde el último evento de una fuente (por ejemplo, al borrar sus volúmenes), la captura retoma desde el momento actual.
