#!/usr/bin/env bash
# Prueba de carga: manda N eventos por Kafka y comprueba que todos llegan a MongoDB.
# Con un segundo argumento provoca una falla a media prueba: mongo, router, kafka, sink o shard.
#   ./tests/carga.sh 100000 mongo
# Variables opcionales:
#   ESPERA=180   segundos sin que llegue ningún evento nuevo antes de darlos por perdidos
#   MAXIMO=3600  tope de la espera total, aunque sigan llegando
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; source .env; set +a
n=${1:-100000} falla=${2:-} run=$(date +%s)
espera=${ESPERA:-180} maximo=${MAXIMO:-3600}

mongo() { docker exec tw-mongo-router mongosh --quiet -u "$MONGO_ROOT_USER" -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin --eval "$1"; }
# Vacío si MongoDB no responde (p. ej. con el shard sin mayoría): no es lo mismo que 0
count() { mongo "db.getSiblingDB('raw').carga.countDocuments({_id: /^carga-$run-/})" 2>/dev/null | tail -1 | grep -E '^[0-9]+$' || true; }

# Eventos reales que el sink tiene pendientes en Kafka. Si son muchos, la prueba mide también ese atraso.
lag() { docker exec tw-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --describe --group mongo-sink 2>/dev/null \
  | awk '$2 != "carga" && $6 ~ /^[0-9]+$/ { s += $6 } END { print s + 0 }'; }

# Pase lo que pase, deja el shard completo y borra los eventos de prueba (con reintentos)
limpiar() {
  [ "$falla" = shard ] && docker start tw-mongo-s1-1 tw-mongo-s1-2 >/dev/null 2>&1 || true
  for intento in 1 2 3 4 5 6 7 8 9 10; do
    mongo "db.getSiblingDB('raw').carga.deleteMany({_id: /^carga-$run-/})" >/dev/null 2>&1 && \
      [ "$(count)" = 0 ] && return
    sleep $(( intento * 3 ))
  done
  echo "AVISO: no se pudieron borrar los eventos de prueba; bórralos con deleteMany({_id: /^carga-$run-/}) en raw.carga" >&2
}
trap limpiar EXIT

pendientes=$(lag)
[ "$pendientes" -gt 100000 ] && echo "AVISO: el sink tiene $pendientes eventos reales pendientes; el caudal medido incluye ese atraso"

docker exec tw-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --create --if-not-exists --topic carga >/dev/null
docker compose run --rm --no-deps -T -v ./tests:/tests -e PYTHONPATH=/app wikimedia python /tests/carga.py "$n" "$run" &
productor=$!
start=$(date +%s)

# Término de elección del shard s1 si tiene primario, 0 si no
term() { docker exec tw-mongo-s1-2 mongosh --quiet -u "$MONGO_ROOT_USER" -p "$MONGO_ROOT_PASSWORD" --authenticationDatabase admin \
  --eval "const s = rs.status(); s.members.some((m) => m.stateStr == 'PRIMARY') ? Number(s.term) : 0" 2>/dev/null || echo 0; }

# Mata el proceso desde fuera, como si fallara solo: Docker lo reinicia por su política de reinicio
crash() {
  sleep 5
  local term0=$(term)
  docker run --rm --pid=host -u root truthwatch-sink sh -c "kill -9 $(docker inspect -f '{{.State.Pid}}' "$1")"
  local t=$(date +%s)
  until [ "$(docker inspect -f '{{.State.Running}}' "$1")" = true ]; do sleep 0.5; done
  echo "$1 reiniciado solo en $(( $(date +%s) - t )) s"
  if [ "$1" = tw-mongo-s1-1 ]; then
    until [ "$(term)" -gt "$term0" ]; do sleep 0.5; done
    echo "s1 eligió un nuevo primario en $(( $(date +%s) - t )) s"
  fi
}

case $falla in
  mongo) crash tw-mongo-s1-1 ;;
  router) crash tw-mongo-router ;;
  kafka) crash tw-kafka-2 ;;
  sink) crash tw-sink ;;
  shard)  # s1 sin mayoría: no puede elegir primario y deja de aceptar escrituras
    sleep 5; docker stop tw-mongo-s1-1 tw-mongo-s1-2 >/dev/null
    echo "s1 sin mayoría durante 60 s"; sleep 60
    docker start tw-mongo-s1-1 tw-mongo-s1-2 >/dev/null ;;
  "") ;;
  *) echo "falla desconocida: $falla (mongo, router, kafka, sink o shard)" >&2; exit 2 ;;
esac

wait "$productor"

# Se espera mientras sigan llegando eventos: solo se dan por perdidos tras $espera s sin avance
got=0 avance=$(date +%s)
while :; do
  c=$(count)
  if [ -n "$c" ] && [ "$c" -gt "$got" ]; then got=$c avance=$(date +%s); fi
  [ "$got" -ge "$n" ] && break
  ahora=$(date +%s)
  if [ $(( ahora - avance )) -gt "$espera" ]; then echo "sin eventos nuevos en $espera s"; break; fi
  if [ $(( ahora - start )) -gt "$maximo" ]; then echo "se alcanzó el tope de $maximo s"; break; fi
  sleep 2
done

total=$(( $(date +%s) - start ))
echo "en MongoDB: $got de $n en $total s (~$(( got / (total > 0 ? total : 1) )) eventos/s), perdidos: $(( n - got ))"
[ "$got" -ge "$n" ]
