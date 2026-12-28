#!/usr/bin/env bash
# Создаёт прикладные топики Kafka. Идемпотентен — повторный запуск безопасен.
set -euo pipefail
export MSYS_NO_PATHCONV=1

if [[ -z ${COMPOSE_FILE:-} ]]; then cd -- "$(dirname -- "$0")/.."; fi

# Переопределения берутся из окружения запуска или окружения kafka-operator.
tr -d '\r' <<'KAFKA_TOPICS' | docker compose run --rm --no-deps -T kafka-operator bash -se -- \
  "${KAFKA_RETENTION_MS:-}" "${KAFKA_RETENTION_BYTES:-}" "${KAFKA_DLQ_RETENTION_MS:-}"
ret_ms=${1:-${KAFKA_RETENTION_MS:-604800000}}
ret_bytes=${2:-${KAFKA_RETENTION_BYTES:-2147483648}}
dlq_ret_ms=${3:-${KAFKA_DLQ_RETENTION_MS:-2592000000}}
connection=(--bootstrap-server kafka:29092 --command-config /run/bl-kafka/client.properties)

create() {
  echo "  топик $1 (партиций: $2)"
  kafka-topics "${connection[@]}" --create --if-not-exists --topic "$1" \
    --partitions "$2" --replication-factor 1 \
    --config "retention.ms=$3" --config "retention.bytes=$ret_bytes" \
    --config compression.type=zstd >/dev/null
}

echo "Создаю топики..."
create graphrag.ingest.v1           3 "$ret_ms" # ключ = source_id, порядок чанков в документе
create graphrag.query.neo4j.v1      1 "$ret_ms"
create graphrag.query.clickhouse.v1 1 "$ret_ms"
create graphrag.reply.v1            1 "$ret_ms"
create graphrag.dlq.v1              1 "$dlq_ret_ms"
# Срок хранения DLQ также обновляется у уже существующего топика (аудит A12).
kafka-configs "${connection[@]}" --alter --entity-type topics --entity-name graphrag.dlq.v1 \
  --add-config "retention.ms=$dlq_ret_ms" >/dev/null

echo "Готово."
KAFKA_TOPICS
