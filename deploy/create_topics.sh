#!/usr/bin/env bash
# Run inside kafka-operator after the ACLs are installed on the new isolated cluster.
set -euo pipefail

ret_ms=${KAFKA_RETENTION_MS:-604800000}
ret_bytes=${KAFKA_RETENTION_BYTES:-2147483648}
dlq_ret_ms=${KAFKA_DLQ_RETENTION_MS:-2592000000}
connection=(--bootstrap-server kafka:29092 --command-config /run/bl-kafka/client.properties)

create() {
  kafka-topics "${connection[@]}" --create --if-not-exists --topic "$1" \
    --partitions "$2" --replication-factor 1 \
    --config "retention.ms=$3" --config "retention.bytes=$ret_bytes" \
    --config compression.type=zstd
}

create graphrag.ingest.v1           3 "$ret_ms" # key = source_id, preserving chunk order
create graphrag.query.neo4j.v1      1 "$ret_ms"
create graphrag.query.clickhouse.v1 1 "$ret_ms"
create graphrag.reply.v1            1 "$ret_ms"
create graphrag.dlq.v1              1 "$dlq_ret_ms"
kafka-configs "${connection[@]}" --alter --entity-type topics --entity-name graphrag.dlq.v1 \
  --add-config "retention.ms=$dlq_ret_ms"
