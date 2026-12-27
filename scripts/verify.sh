#!/usr/bin/env bash
# Сквозная проверка стека. Запускать после разворачивания и при любых сомнениях.
# Ничего не чинит — только показывает, что сломано и куда смотреть.
set -uo pipefail
# Git Bash (MSYS) переписывает абсолютные POSIX-пути в аргументах:
# /var/lib/kafka/data превращался в C:/Program Files/Git/var/lib/..., и проверка
# тома Kafka давала ложный FAIL. На Linux/macOS переменная ни на что не влияет.
export MSYS_NO_PATHCONV=1

cd "$(dirname "$0")/.."
[[ -f .env ]] && set -a && source .env && set +a

FAIL=0
ok()   { echo "  [ ok ] $1"; }
bad()  { echo "  [FAIL] $1"; [[ -n "${2:-}" ]] && echo "         → $2"; FAIL=1; }

echo "== Контейнеры =="
for s in kafka neo4j clickhouse ollama mcp worker-neo4j worker-clickhouse; do
  st=$(docker compose ps --status running --format '{{.Status}}' "$s" 2>/dev/null || true)
  if [[ -z "$st" ]]; then bad "$s не запущен" "docker compose up -d $s"
  elif [[ "$st" == *unhealthy* ]]; then bad "$s unhealthy" "docker compose logs $s | tail -30"
  else ok "$s"; fi
done

echo "== Kafka =="
if docker compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list >/dev/null 2>&1; then
  for t in graphrag.ingest.v1 graphrag.query.neo4j.v1 graphrag.query.clickhouse.v1 graphrag.reply.v1 graphrag.dlq.v1; do
    docker compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null \
      | grep -qx "$t" && ok "топик $t" || bad "топик $t отсутствует" "bash scripts/create_topics.sh"
  done
  docker compose exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null \
    | grep -qx "__consumer_offsets" \
    && ok "__consumer_offsets" \
    || bad "__consumer_offsets отсутствует — воркеры не смогут коммитить" \
           "README.md"

  # Лог должен лежать на томе, а не внутри контейнера
  docker compose exec -T kafka test -d /var/lib/kafka/data/graphrag.ingest.v1-0 2>/dev/null \
    && ok "лог на персистентном томе" \
    || bad "данные шины не на томе" "проверь KAFKA_LOG_DIRS в compose"

  echo "  -- лаг консьюмеров --"
  docker compose exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
    --describe --all-groups 2>/dev/null | awk 'NR==1||$6>0 {print "         "$0}' | head -10
else
  bad "Kafka не отвечает"
fi

echo "== Neo4j =="
if docker compose exec -T neo4j cypher-shell -u neo4j -p "$NEO4J_PASSWORD" \
     --format plain "RETURN 1" >/dev/null 2>&1; then
  ok "соединение"
  dims=$(docker compose exec -T neo4j cypher-shell -u neo4j -p "$NEO4J_PASSWORD" --format plain \
    "SHOW INDEXES YIELD name, type WHERE type='VECTOR' RETURN count(*)" 2>/dev/null | tail -1)
  [[ "$dims" == "2" ]] && ok "векторные индексы (2)" || bad "векторных индексов: ${dims:-0}, ожидалось 2" "bash scripts/init_schemas.sh"
else
  bad "Neo4j не отвечает" "docker compose logs neo4j | tail -30"
fi

echo "== ClickHouse =="
CH=(docker compose exec -T clickhouse clickhouse-client --user "${CLICKHOUSE_USER:-graphrag}" --password "$CLICKHOUSE_PASSWORD")
if "${CH[@]}" -q "SELECT 1" >/dev/null 2>&1; then
  ok "соединение"
  "${CH[@]}" -q "EXISTS TABLE graphrag.chunks" 2>/dev/null | grep -q 1 \
    && ok "таблица chunks" || bad "таблицы chunks нет" "bash scripts/init_schemas.sh"

  # Несколько размерностей = часть корпуса залита другой моделью
  ndim=$("${CH[@]}" -q "SELECT countIf(length(embedding) != $EMBED_DIM) FROM graphrag.chunks FINAL" 2>/dev/null)
  if [[ ! "$ndim" =~ ^[0-9]+$ ]]; then
    bad "не удалось проверить размерность чанков"
  elif [[ "$ndim" -gt 0 ]]; then
    bad "в chunks $ndim векторов неверной размерности" "нужна переиндексация, см. README.md"
  else
    ok "размерность эмбеддингов однородна"
  fi

  parts=$("${CH[@]}" -q "SELECT count() FROM system.parts WHERE table='chunks' AND active" 2>/dev/null || echo 0)
  [[ "${parts:-0}" -lt 500 ]] && ok "активных партов: $parts" \
    || bad "активных партов: $parts — воркер не батчит вставки" "README.md"
else
  bad "ClickHouse не отвечает"
fi

echo "== Обогащение графа =="
# worker-enrich строит NEXT и MENTIONS сразу; SIMILAR_TO/ABOUT/SUPPORTED_BY
# зависят от всего корпуса и пересчитываются только enrich.sh apply (T3.2).
# Предупреждение, не ошибка: граф рабочий, просто неполный для новых чанков.
st=$(docker compose ps --status running --format '{{.Status}}' worker-enrich 2>/dev/null || true)
if [[ -z "$st" ]]; then bad "worker-enrich не запущен" "docker compose up -d worker-enrich"; else ok "worker-enrich"; fi
snap=$(docker compose exec -T mcp python -c "import json;print(json.load(open('/data/enrich_state.json'))['chunks_max_ingested_at'])" 2>/dev/null | tr -d '\r')
if [[ -z "$snap" ]]; then
  echo "  [warn] enrich.sh apply ещё не запускался с отметкой — свежесть графа неизвестна"
else
  newer=$("${CH[@]}" -q "SELECT count() FROM graphrag.chunks FINAL WHERE ingested_at > toDateTime('$snap')" 2>/dev/null)
  if [[ ! "$newer" =~ ^[0-9]+$ ]]; then
    bad "не удалось проверить свежесть графа"
  elif [[ "$newer" -eq 0 ]]; then
    ok "нет чанков новее снимка enrich ($snap), проверьте DLQ и lag"
  else
    echo "  [warn] чанков новее последнего enrich: $newer — SIMILAR_TO/ABOUT/SUPPORTED_BY для них не посчитаны"
    echo "         → bash scripts/enrich.sh plan && bash scripts/enrich.sh apply"
  fi
fi

echo "== Отказы =="
# DLQ в пределах retention (30 дней) и журнал отказов в L1, который переживает
# retention. Раньше verify.sh их не смотрел — отказы копились невидимо (A12).
dlq_offsets() { docker compose exec -T kafka kafka-get-offsets --bootstrap-server localhost:9092 \
                  --topic graphrag.dlq.v1 "$@" 2>/dev/null | awk -F: '{s+=$3} END {print s+0}'; }
dlq_n=$(( $(dlq_offsets) - $(dlq_offsets --time -2) ))
echo "  сообщений в DLQ (в пределах retention): $dlq_n"
unresolved=$(docker compose exec -T mcp python - count < scripts/failures.py 2>/dev/null | tail -1)
if [[ "$unresolved" =~ ^[0-9]+$ ]]; then
  if [[ "$unresolved" -eq 0 ]]; then
    ok "неразрешённых отказов нет"
  else
    bad "неразрешённых отказов: $unresolved" \
        "docker compose exec -T mcp python - list < scripts/failures.py"
  fi
else
  bad "журнал отказов не прочитан" "docker compose logs mcp | tail -30"
fi

echo "== Ollama =="
if docker compose exec -T ollama ollama list 2>/dev/null | grep -q "${EMBED_MODEL%%:*}"; then
  ok "модель ${EMBED_MODEL} загружена"
else
  bad "модель ${EMBED_MODEL} не загружена" "docker compose exec ollama ollama pull ${EMBED_MODEL}"
fi
# Digest через /api/tags с хоста (порт только на 127.0.0.1). Размерность
# совпадает и у других весов bge-m3 — сверяем именно digest (инвариант 2).
if [[ -z "${EMBED_MODEL_DIGEST:-}" ]]; then
  echo "  [warn] EMBED_MODEL_DIGEST не задан в .env — digest модели не проверяется"
else
  actual=$(curl -s -m 5 http://127.0.0.1:11434/api/tags | python -c "
import json,sys
m='${EMBED_MODEL}'; want=m if ':' in m else m+':latest'
print(next((x['digest'] for x in json.load(sys.stdin)['models'] if x['name'] in (m,want)), ''))" 2>/dev/null)
  if [[ "$actual" == "$EMBED_MODEL_DIGEST" ]]; then
    ok "digest модели ${EMBED_MODEL} = EMBED_MODEL_DIGEST"
  else
    bad "digest модели ${EMBED_MODEL} = '${actual:-не получен}', ожидался ${EMBED_MODEL_DIGEST:0:12}…" \
        "модель тихо сменилась: верните прежнюю или переиндексируйте (README.md)"
  fi
fi
if docker compose logs ollama 2>/dev/null | grep -qi "library=cuda\|inference compute"; then
  ok "GPU задействован"
else
  echo "  [warn] GPU не подтверждён — вероятно CPU. Работать будет, но медленно."
  echo "         README.md"
fi

echo "== MCP =="
if curl -sf localhost:8765/health >/dev/null 2>&1; then
  ok "сервер отвечает"
  curl -s localhost:8765/health | head -c 400; echo
else
  bad "MCP не отвечает на localhost:8765" "docker compose logs mcp | tail -30"
fi

echo "== Диск =="
docker system df -v 2>/dev/null | grep -i blacklibrary | awk '{print "  "$1" "$3}'

echo
[[ $FAIL -eq 0 ]] && echo "Стек здоров." || echo "Есть проблемы — см. [FAIL] выше."
exit $FAIL
