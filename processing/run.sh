#!/usr/bin/env bash
# Flujo de la capa analítica: raw -> curated -> métricas (Cassandra) y grafo (Neo4j).
#   run.sh        una corrida
#   run.sh loop   cada INTERVAL segundos (30 min por defecto); lo usa el contenedor processing
set -uo pipefail

submit() { /opt/spark/bin/spark-submit --conf "spark.driver.host=$(hostname)" "/jobs/$1"; }
once() { submit curate.py && submit transform.py && submit graph.py && submit analysis.py; }

[ "${1:-}" = loop ] || { once; exit; }

interval=${INTERVAL:-1800}
while true; do
  start=$(date +%s)
  once || echo "[run] la corrida falló; el estado guardado permite retomarla en la siguiente"
  elapsed=$(( $(date +%s) - start ))
  sleep $(( elapsed < interval ? interval - elapsed : 60 ))
done
