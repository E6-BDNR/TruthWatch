#!/usr/bin/env bash
# Crea el superusuario propio, el keyspace, las tablas y los roles de Cassandra.
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a

docker compose up -d --wait cassandra-1 cassandra-2 cassandra-3

# Timeout de 60 s: un CREATE TABLE puede tardar más de los 10 s por omisión mientras los nodos acuerdan el esquema
cql() { docker exec -i tw-cassandra-1 cqlsh --request-timeout=60 -u "$1" -p "$2" "${@:3}" 2>&1 | { grep -v -E "^(Warning|Recommendation)" || true; }; }
# Copia los usuarios a los 3 nodos; sin esto, un nodo puede no reconocer a admin
repair_auth() { for n in 1 2 3; do docker exec tw-cassandra-$n nodetool repair --full system_auth &>/dev/null; done; }
# Un fallo aislado de login no significa que admin no exista: se reintenta antes de decidir
admin_ok() {
  for _ in $(seq 1 10); do
    docker exec tw-cassandra-1 cqlsh -u admin -p "$CASSANDRA_SUPERUSER_PASSWORD" -e "SELECT now() FROM system.local" &>/dev/null && return 0
    sleep 3
  done
  return 1
}

# La primera vez: replicar system_auth en los 3 nodos ANTES de crear admin, luego desactivar el usuario por defecto
if ! admin_ok; then
  cql cassandra cassandra -e "ALTER KEYSPACE system_auth WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}"
  repair_auth
  cql cassandra cassandra -e "CREATE ROLE IF NOT EXISTS admin WITH PASSWORD = '$CASSANDRA_SUPERUSER_PASSWORD' AND SUPERUSER = true AND LOGIN = true"
  repair_auth
  admin_ok || { echo "admin no pudo entrar después de crearlo" >&2; exit 1; }
  cql admin "$CASSANDRA_SUPERUSER_PASSWORD" -e "ALTER ROLE cassandra WITH SUPERUSER = false AND LOGIN = false"
fi

cql admin "$CASSANDRA_SUPERUSER_PASSWORD" <<CQL
  ALTER KEYSPACE system_auth WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

  CREATE KEYSPACE IF NOT EXISTS truthwatch
    WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

  -- Métricas por tema y ventana de tiempo, partidas por día para que ninguna partición crezca sin límite
  CREATE TABLE IF NOT EXISTS truthwatch.metrics_by_topic (
    topic text, day date, window_start timestamp, source text,
    events int, zscore double,
    PRIMARY KEY ((topic, day), window_start, source)
  ) WITH CLUSTERING ORDER BY (window_start DESC, source ASC);

  -- Alertas del día, las más recientes primero
  CREATE TABLE IF NOT EXISTS truthwatch.alerts_by_day (
    day date, created_at timestamp, alert_id uuid,
    topic text, kind text, score double, evidence text,
    PRIMARY KEY (day, created_at, alert_id)
  ) WITH CLUSTERING ORDER BY (created_at DESC, alert_id ASC);

  -- Etapa 4: columnas de la línea base y tablas de la capa analítica
  ALTER TABLE truthwatch.metrics_by_topic ADD IF NOT EXISTS authors int;
  ALTER TABLE truthwatch.metrics_by_topic ADD IF NOT EXISTS baseline double;
  ALTER TABLE truthwatch.metrics_by_topic ADD IF NOT EXISTS kind text;

  -- Actividad humana por artículo de Wikipedia y hora, la más reciente primero
  CREATE TABLE IF NOT EXISTS truthwatch.edits_by_article (
    wiki text, title text, hour timestamp,
    edits int, bot_edits int, editors int, anon_edits int, reverts int, bytes_changed bigint,
    PRIMARY KEY ((wiki, title), hour)
  ) WITH CLUSTERING ORDER BY (hour DESC);

  -- Grupos de posts casi idénticos de cuentas distintas, por día
  CREATE TABLE IF NOT EXISTS truthwatch.clusters_by_day (
    day date, first_seen timestamp, cluster_id text,
    size int, authors int, variants int, span_s bigint,
    sources list<text>, hashtags list<text>, example_post text,
    PRIMARY KEY (day, first_seen, cluster_id)
  ) WITH CLUSTERING ORDER BY (first_seen DESC, cluster_id ASC);

  CREATE ROLE IF NOT EXISTS spark_writer WITH LOGIN = true AND PASSWORD = '$CASSANDRA_SPARK_PASSWORD';
  CREATE ROLE IF NOT EXISTS web_reader WITH LOGIN = true AND PASSWORD = '$CASSANDRA_WEB_PASSWORD';
  GRANT SELECT ON KEYSPACE truthwatch TO spark_writer;
  GRANT MODIFY ON KEYSPACE truthwatch TO spark_writer;
  GRANT SELECT ON KEYSPACE truthwatch TO web_reader;
CQL

# Replica los roles nuevos en los 3 nodos
repair_auth
cql admin "$CASSANDRA_SUPERUSER_PASSWORD" -e "LIST ROLES"
