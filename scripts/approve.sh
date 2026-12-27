#!/usr/bin/env bash
# Очередь подтверждений записей агентов. Справка: bash scripts/approve.sh help
#   bash scripts/approve.sh list | show <id> | approve <id> | reject <id> "<причина>"
# approve — ЗАПИСЬ в базу (через шину): решает человек.
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: не переписывать /tmp/... в аргументах
cd "$(dirname "$0")/.."

docker compose exec -T mcp sh -c 'cat > /tmp/approve.py' < scripts/approve.py
docker compose exec -T -w /app -e PYTHONPATH=/app mcp python /tmp/approve.py "$@"
