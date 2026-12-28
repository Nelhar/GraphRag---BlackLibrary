#!/usr/bin/env bash
# Run inside kafka-admin, only on the new isolated cluster with no existing ACLs.
# This script only adds grants; a CLI failure does not roll back earlier grants.
set -euo pipefail

acl() {
  local pattern=$1
  shift
  kafka-acls --bootstrap-server kafka:29092 \
    --command-config /run/bl-kafka/client.properties --add \
    --resource-pattern-type "$pattern" "$@"
}

topics=(
  --topic graphrag.ingest.v1
  --topic graphrag.query.neo4j.v1
  --topic graphrag.query.clickhouse.v1
  --topic graphrag.reply.v1
  --topic graphrag.dlq.v1
)

acl literal --allow-principal User:CN=operator --operation Create --operation Describe "${topics[@]}"
acl literal --allow-principal User:CN=operator --operation AlterConfigs --topic graphrag.dlq.v1

acl literal --allow-principal User:CN=monitor --operation Describe \
  "${topics[@]}" --topic __consumer_offsets \
  --group graphrag-mcp-dlq --group graphrag-neo4j --group graphrag-neo4j-query \
  --group graphrag-clickhouse --group graphrag-clickhouse-query --group graphrag-enrich
acl prefixed --allow-principal User:CN=monitor --operation Describe --group graphrag-mcp-reply-

acl literal --allow-principal User:CN=mcp --operation Read --topic graphrag.reply.v1
acl literal --allow-principal User:CN=mcp --operation Write \
  --topic graphrag.query.neo4j.v1 --topic graphrag.query.clickhouse.v1
acl prefixed --allow-principal User:CN=mcp --operation Read --group graphrag-mcp-reply-

# The approval service owns ingest publication on behalf of MCP and consumes the DLQ.
acl literal --allow-principal User:CN=approve --operation Read \
  --topic graphrag.dlq.v1 --group graphrag-mcp-dlq
acl literal --allow-principal User:CN=approve --allow-principal User:CN=publisher \
  --allow-principal User:CN=enrich --operation Write --topic graphrag.ingest.v1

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
