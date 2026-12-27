#!/usr/bin/env bash
# Обогащение графа по scripts/data/graph_v2.yaml. Считает внутри контейнера mcp
# (там драйверы, numpy и конфиг), пишет только через Kafka (кроме repack).
#
#   bash scripts/enrich.sh plan                   # посчитать, ничего не писать
#   bash scripts/enrich.sh apply                  # опубликовать
#   bash scripts/enrich.sh plan --steps mentions --show-hits
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: не переписывать /tmp/... в аргументах
cd "$(dirname "$0")/.."
[[ -f .env ]] && set -a && source .env && set +a

docker compose exec -T mcp mkdir -p /tmp/enrich
docker compose exec -T mcp sh -c 'cat > /tmp/enrich/enrich_graph.py' < scripts/enrich_graph.py
docker compose exec -T mcp sh -c 'cat > /tmp/enrich/graph_v2.yaml' < "${ENRICH_SPEC_FILE:-scripts/data/graph_v2.yaml}"
docker compose exec -T -w /app -e PYTHONPATH=/app mcp python /tmp/enrich/enrich_graph.py "$@"
