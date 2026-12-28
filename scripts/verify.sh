#!/usr/bin/env bash
# Сквозная проверка стека. Запускать после разворачивания и при любых сомнениях.
# Ничего не чинит — только показывает, что сломано и куда смотреть.
set -uo pipefail
# Git Bash (MSYS) переписывает абсолютные POSIX-пути в аргументах:
# /var/lib/kafka/data превращался в C:/Program Files/Git/var/lib/..., и проверка
# тома Kafka давала ложный FAIL. На Linux/macOS переменная ни на что не влияет.
export MSYS_NO_PATHCONV=1

SCRIPT_DIR=$(cd -- "$(dirname -- "$0")" && pwd) || exit 1
if [[ -z ${COMPOSE_FILE:-} ]]; then cd -- "$SCRIPT_DIR/.." || exit 1; fi

FAIL=0
ok()   { echo "  [ ok ] $1"; }
bad()  { echo "  [FAIL] $1"; [[ -n "${2:-}" ]] && echo "         → $2"; FAIL=1; }
km() {
  local tool=$1
  shift
  docker compose run --rm --no-deps -T kafka-monitor "$tool" \
    --bootstrap-server kafka:29092 --command-config /run/bl-kafka/client.properties "$@"
}
loopback_url() {
  local binding port
  binding=$(docker compose port "$1" "$2") || return
  port=${binding##*:}
  [[ $port =~ ^[0-9]+$ ]] || return 1
  printf 'http://127.0.0.1:%s\n' "$port"
}

echo "== Контейнеры =="
for s in kafka neo4j clickhouse ollama mcp worker-neo4j worker-clickhouse; do
  st=$(docker compose ps --status running --format '{{.Status}}' "$s" 2>/dev/null || true)
  if [[ -z "$st" ]]; then bad "$s не запущен" "docker compose up -d $s"
  elif [[ "$st" == *unhealthy* ]]; then bad "$s unhealthy" "docker compose logs $s | tail -30"
  else ok "$s"; fi
done

echo "== Kafka =="
if topics=$(km kafka-topics --list); then
  for t in graphrag.ingest.v1 graphrag.query.neo4j.v1 graphrag.query.clickhouse.v1 graphrag.reply.v1 graphrag.dlq.v1; do
    grep -Fxq -- "$t" <<< "$topics" && ok "топик $t" || bad "топик $t отсутствует" "bash scripts/create_topics.sh"
  done
  grep -Fxq -- "__consumer_offsets" <<< "$topics" \
    && ok "__consumer_offsets" \
    || bad "__consumer_offsets отсутствует — воркеры не смогут коммитить" \
           "README.md"

  # Лог должен лежать на томе, а не внутри контейнера
  docker compose exec -T kafka test -d /var/lib/kafka/data/graphrag.ingest.v1-0 \
    && ok "лог на персистентном томе" \
    || bad "данные шины не на томе" "проверь KAFKA_LOG_DIRS в compose"

  echo "  -- лаг консьюмеров --"
  if ! km kafka-consumer-groups --describe --all-groups \
      | awk '/^[[:space:]]*Error:/ {print > "/dev/stderr"; failed=1; next}
             (NR==1 || $6>0) && n<10 {print "         "$0; n++}
             END {exit failed}'; then
    bad "не удалось проверить лаг консьюмеров"
  fi
else
  bad "не удалось получить список топиков Kafka"
fi

# Берём настройки эмбеддингов из выбранного проекта без source .env на хосте.
if embedding_settings=$(docker compose exec -T mcp sh -c \
    'printf "%s\n" "${EMBED_MODEL:-bge-m3}" "${EMBED_DIM:-1024}" "${EMBED_MODEL_DIGEST:-}"'); then
  {
    IFS= read -r EMBED_MODEL || bad "нет имени модели"
    IFS= read -r EMBED_DIM || bad "нет размерности"
    IFS= read -r EMBED_MODEL_DIGEST || EMBED_MODEL_DIGEST=''
  } <<< "$embedding_settings"
else
  bad "не удалось прочитать настройки эмбеддингов из mcp"
  EMBED_MODEL=${EMBED_MODEL:-bge-m3}
  EMBED_DIM=${EMBED_DIM:-1024}
fi

echo "== Neo4j =="
cypher() {
  docker compose exec -T neo4j sh -c \
    'exec cypher-shell -u neo4j -p "${NEO4J_AUTH#*/}" --format plain "$@"' sh "$@"
}
if cypher "RETURN 1" >/dev/null 2>&1; then
  ok "соединение"
  dims=$(cypher "SHOW INDEXES YIELD name, type WHERE type='VECTOR' RETURN count(*)" 2>/dev/null | tail -1)
  [[ "$dims" == "2" ]] && ok "векторные индексы (2)" || bad "векторных индексов: ${dims:-0}, ожидалось 2" "bash scripts/init_schemas.sh"
else
  bad "Neo4j не отвечает" "docker compose logs neo4j | tail -30"
fi

echo "== ClickHouse =="
CH=(docker compose exec -T clickhouse sh -c
    'exec clickhouse-client --user "${CLICKHOUSE_USER:-graphrag}" --password "$CLICKHOUSE_PASSWORD" "$@"' sh)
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
dlq_offsets() {
  km kafka-get-offsets --topic graphrag.dlq.v1 "$@" | awk -F: '
    NF==3 && $1=="graphrag.dlq.v1" && $2~/^[0-9]+$/ && $3~/^[0-9]+$/ {s+=$3; n++; next}
    NF {print "kafka-get-offsets: " $0 > "/dev/stderr"; invalid=1}
    END {if (!n || invalid) exit 1; printf "%.0f\n", s}'
}
if latest=$(dlq_offsets) && earliest=$(dlq_offsets --time -2); then
  echo "  сообщений в DLQ (в пределах retention): $((latest - earliest))"
else
  bad "не удалось прочитать смещения DLQ"
fi
unresolved=$(docker compose exec -T mcp python - count < "$SCRIPT_DIR/failures.py" 2>/dev/null | tail -1)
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
# Digest через /api/tags с хоста (порт выбранного Compose-проекта). Размерность
# совпадает и у других весов bge-m3 — сверяем именно digest (инвариант 2).
if [[ -z "${EMBED_MODEL_DIGEST:-}" ]]; then
  echo "  [warn] EMBED_MODEL_DIGEST не задан в .env — digest модели не проверяется"
else
  actual=''
  if url=$(loopback_url ollama 11434); then
    actual=$(curl -fsS -m 5 "$url/api/tags" | python -c '
import json,sys
model=sys.argv[1]
want=model if ":" in model else model+":latest"
print(next((x["digest"] for x in json.load(sys.stdin)["models"] if x["name"] in (model,want)), ""))' "$EMBED_MODEL") || actual=''
  fi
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
if url=$(loopback_url mcp 8765) && health=$(curl -fsS -m 5 "$url/health"); then
  ok "сервер отвечает"
  printf '%.400s\n' "$health"
else
  bad "MCP не отвечает на опубликованном порту" "docker compose logs mcp | tail -30"
fi

echo "== Диск =="
docker system df -v 2>/dev/null | grep -i blacklibrary | awk '{print "  "$1" "$3}'

echo
[[ $FAIL -eq 0 ]] && echo "Стек здоров." || echo "Есть проблемы — см. [FAIL] выше."
exit $FAIL
