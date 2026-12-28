#!/usr/bin/env bash
# Добавляет минимальные ACL; повторный запуск не удаляет существующие правила.
set -euo pipefail
export MSYS_NO_PATHCONV=1

case "$#:${1:-}" in
  0:) test_reader=0 ;;
  1:--test-reader) test_reader=1 ;;
  *) printf 'Использование: bash scripts/kafka_acl.sh [--test-reader]\n' >&2; exit 2 ;;
esac

# При явном COMPOSE_FILE относительные пути считаются от каталога вызова.
if [[ -z ${COMPOSE_FILE:-} ]]; then cd -- "$(dirname -- "$0")/.."; fi

# Один tools-контейнер, только фиксированные команды; нормализуем stdin для bash.
tr -d '\r' <<'KAFKA_ACLS' | docker compose run --rm --no-deps -T kafka-admin bash -se -- "$test_reader"
acl() {
  local pattern=$1
  shift
  kafka-acls --bootstrap-server kafka:29092 \
    --command-config /run/bl-kafka/client.properties --add \
    --resource-pattern-type "$pattern" "$@"
}

acl literal --allow-principal User:CN=operator --operation Create --operation Describe \
  --topic graphrag.ingest.v1 --topic graphrag.query.neo4j.v1 --topic graphrag.query.clickhouse.v1 \
  --topic graphrag.reply.v1 --topic graphrag.dlq.v1
acl literal --allow-principal User:CN=operator --operation AlterConfigs --topic graphrag.dlq.v1

monitor_groups=(
  --group graphrag-mcp-dlq --group graphrag-neo4j --group graphrag-neo4j-query
  --group graphrag-clickhouse --group graphrag-clickhouse-query --group graphrag-enrich
)
if [[ $1 == 1 ]]; then monitor_groups+=(--group graphrag-t01-reader); fi
acl literal --allow-principal User:CN=monitor --operation Describe \
  --topic graphrag.ingest.v1 --topic graphrag.query.neo4j.v1 --topic graphrag.query.clickhouse.v1 \
  --topic graphrag.reply.v1 --topic graphrag.dlq.v1 --topic __consumer_offsets "${monitor_groups[@]}"
acl prefixed --allow-principal User:CN=monitor --operation Describe --group graphrag-mcp-reply-

acl literal --allow-principal User:CN=publisher --allow-principal User:CN=mcp \
  --allow-principal User:CN=enrich --operation Write --topic graphrag.ingest.v1
acl literal --allow-principal User:CN=mcp --operation Write \
  --topic graphrag.query.neo4j.v1 --topic graphrag.query.clickhouse.v1
acl literal --allow-principal User:CN=mcp --operation Read \
  --topic graphrag.reply.v1 --topic graphrag.dlq.v1 --group graphrag-mcp-dlq
acl prefixed --allow-principal User:CN=mcp --operation Read --group graphrag-mcp-reply-

acl literal --allow-principal User:CN=neo4j --allow-principal User:CN=clickhouse \
  --operation Write --topic graphrag.reply.v1 --topic graphrag.dlq.v1
acl literal --allow-principal User:CN=neo4j --operation Read \
  --topic graphrag.ingest.v1 --topic graphrag.query.neo4j.v1 \
  --group graphrag-neo4j --group graphrag-neo4j-query
acl literal --allow-principal User:CN=clickhouse --operation Read \
  --topic graphrag.ingest.v1 --topic graphrag.query.clickhouse.v1 \
  --group graphrag-clickhouse --group graphrag-clickhouse-query
acl literal --allow-principal User:CN=enrich --operation Read \
  --topic graphrag.ingest.v1 --group graphrag-enrich
acl literal --allow-principal User:CN=enrich --operation Write --topic graphrag.dlq.v1

if [[ $1 == 1 ]]; then
  acl literal --allow-principal User:CN=reader --operation Read \
    --topic graphrag.ingest.v1 --group graphrag-t01-reader
fi
KAFKA_ACLS
