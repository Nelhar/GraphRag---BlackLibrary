#!/usr/bin/env bash
# Создаёт топики Kafka. Идемпотентен — повторный запуск безопасен.
set -euo pipefail

cd "$(dirname "$0")/.."
[[ -f .env ]] && set -a && source .env && set +a

RET_MS="${KAFKA_RETENTION_MS:-604800000}"
RET_B="${KAFKA_RETENTION_BYTES:-2147483648}"

kt() { docker compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 "$@"; }

if ! kt --list >/dev/null 2>&1; then
  echo "Kafka не отвечает. Проверь: docker compose ps kafka" >&2
  exit 1
fi

create() {
  echo "  топик $1 (партиций: $2)"
  kt --create --if-not-exists --topic "$1" \
     --partitions "$2" --replication-factor 1 \
     --config "retention.ms=$RET_MS" \
     --config "retention.bytes=$RET_B" \
     --config compression.type=zstd >/dev/null
}

echo "Создаю топики..."
create graphrag.ingest.v1           3   # ключ = source_id, порядок чанков в документе
create graphrag.query.neo4j.v1      1
create graphrag.query.clickhouse.v1 1
create graphrag.reply.v1            1
create graphrag.dlq.v1              1
# DLQ разбирается руками и не должен удаляться непрочитанным за неделю, как
# шина (аудит A12). --alter идемпотентен и для уже существующего топика.
docker compose exec -T kafka kafka-configs --bootstrap-server localhost:9092 --alter   --entity-type topics --entity-name graphrag.dlq.v1   --add-config "retention.ms=${KAFKA_DLQ_RETENTION_MS:-2592000000}" >/dev/null

echo
echo "Готово. Текущий список:"
kt --list | grep -v '^__' | sort

# __consumer_offsets должен существовать — без него воркеры не коммитят оффсеты.
if ! kt --list | grep -q '^__consumer_offsets$'; then
  echo
  echo "ВНИМАНИЕ: __consumer_offsets отсутствует." >&2
  echo "Обычно это RF=3 по умолчанию на одноброкерной установке." >&2
  echo "См. README.md" >&2
fi
