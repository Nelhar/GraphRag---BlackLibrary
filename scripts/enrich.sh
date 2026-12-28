#!/usr/bin/env bash
# Обогащение графа в отдельном bl-maint. Запись через Kafka, кроме repack.
#
#   bash scripts/enrich.sh plan                   # посчитать, ничего не писать
#   bash scripts/enrich.sh apply                  # опубликовать
#   bash scripts/enrich.sh plan --steps mentions --show-hits
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: не переписывать /tmp/... в аргументах
: "${COMPOSE_PROJECT_NAME:?export the intended Compose project name}"
: "${COMPOSE_FILE:?export the full Compose file list including overrides}"
export COMPOSE_PATH_SEPARATOR=${COMPOSE_PATH_SEPARATOR:-:}
export COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.yml}${COMPOSE_PATH_SEPARATOR}compose.tools.yaml"
docker compose run --rm --no-deps -T bl-maint /tools/enrich_graph.py "$@"
