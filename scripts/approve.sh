#!/usr/bin/env bash
# Очередь подтверждений записей агентов. Справка: bash scripts/approve.sh help
#   bash scripts/approve.sh list | show <id> | approve <id> | reject <id> "<причина>"
# approve — ЗАПИСЬ в базу (через шину): решает человек.
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: сохранить /app и аргументы CLI без изменений
: "${COMPOSE_PROJECT_NAME:?export the intended Compose project name}"
: "${COMPOSE_FILE:?export the full Compose file list including overrides}"
export COMPOSE_PATH_SEPARATOR=${COMPOSE_PATH_SEPARATOR:-:}
export COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.yml}${COMPOSE_PATH_SEPARATOR}compose.tools.yaml"
docker compose run --rm --no-deps -T bl-approve /tools/approve.py "$@"
