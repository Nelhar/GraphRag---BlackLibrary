#!/usr/bin/env bash
# Применяет схемы к Neo4j, ClickHouse и SQLite. Идемпотентен.
# Размерность векторов берётся из EMBED_DIM — единственного источника правды.
set -euo pipefail

cd "$(dirname "$0")/.."
[[ -f .env ]] && set -a && source .env && set +a

DIM="${EMBED_DIM:?EMBED_DIM не задан в .env}"
[[ "$DIM" =~ ^[1-9][0-9]*$ ]] || exit 2
echo "Размерность эмбеддингов: $DIM"
echo

# ---------- NEO4J ----------
echo "Neo4j: ограничения и индексы"
docker compose exec -T neo4j cypher-shell \
  -u neo4j -p "$NEO4J_PASSWORD" --format plain <<CYPHER
CREATE CONSTRAINT source_id IF NOT EXISTS FOR (n:Source) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT chunk_id  IF NOT EXISTS FOR (n:Chunk)  REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT entity_id IF NOT EXISTS FOR (n:Entity) REQUIRE n.id IS UNIQUE;
CREATE CONSTRAINT claim_id  IF NOT EXISTS FOR (n:Claim)  REQUIRE n.id IS UNIQUE;

CREATE INDEX entity_kind    IF NOT EXISTS FOR (n:Entity) ON (n.pack, n.kind);
CREATE INDEX entity_name    IF NOT EXISTS FOR (n:Entity) ON (n.name);
CREATE INDEX claim_created  IF NOT EXISTS FOR (n:Claim)  ON (n.created_at);

// Кто записал (план llm-fallback, SCR-4): scripts/agent_writes.py ищет по ним.
CREATE INDEX source_created_by IF NOT EXISTS FOR (n:Source) ON (n.created_by);
CREATE INDEX chunk_created_by  IF NOT EXISTS FOR (n:Chunk)  ON (n.created_by);
CREATE INDEX entity_created_by IF NOT EXISTS FOR (n:Entity) ON (n.created_by);
CREATE INDEX claim_created_by  IF NOT EXISTS FOR (n:Claim)  ON (n.created_by);

CREATE VECTOR INDEX entity_vec IF NOT EXISTS
FOR (n:Entity) ON (n.embedding)
OPTIONS {indexConfig: {\`vector.dimensions\`: $DIM, \`vector.similarity_function\`: 'cosine'}};

CREATE VECTOR INDEX claim_vec IF NOT EXISTS
FOR (n:Claim) ON (n.embedding)
OPTIONS {indexConfig: {\`vector.dimensions\`: $DIM, \`vector.similarity_function\`: 'cosine'}};
CYPHER

# ---------- CLICKHOUSE ----------
echo "ClickHouse: таблица chunks"
docker compose exec -T clickhouse clickhouse-client \
  --user "${CLICKHOUSE_USER:-graphrag}" --password "$CLICKHOUSE_PASSWORD" \
  --multiquery <<SQL
SET allow_experimental_vector_similarity_index = 1;

CREATE DATABASE IF NOT EXISTS graphrag;

CREATE TABLE IF NOT EXISTS graphrag.chunks
(
    chunk_id     String,
    source_id    String,
    source_uri   String,
    title        String,
    author       String,
    pack         LowCardinality(String),
    modality     LowCardinality(String),
    lang         LowCardinality(String),
    chunk_index  UInt32,
    text         String,
    embedding    Array(Float32),
    ingested_at  DateTime DEFAULT now(),
    quality      LowCardinality(String) DEFAULT 'ok',  -- ok|toc|index|tiny|nav|boilerplate (workers/quality.py)
    section      String DEFAULT '',                    -- заголовок главы; входит в текст эмбеддинга (mcp/sections.py)
    created_by   LowCardinality(String) DEFAULT '',    -- агент из события ingest; '' — неизвестен (план llm-fallback)
    CONSTRAINT emb_dim CHECK length(embedding) = $DIM,
    INDEX idx_vec embedding TYPE vector_similarity('hnsw', 'cosineDistance') GRANULARITY 1,
    INDEX idx_text text TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 4
)
ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY chunk_id
PARTITION BY pack
SETTINGS index_granularity = 8192;

-- Установки до T2.2 (2026-09-27): CREATE IF NOT EXISTS колонку не добавит.
ALTER TABLE graphrag.chunks ADD COLUMN IF NOT EXISTS quality LowCardinality(String) DEFAULT 'ok';
ALTER TABLE graphrag.chunks ADD COLUMN IF NOT EXISTS section String DEFAULT '';
ALTER TABLE graphrag.chunks ADD COLUMN IF NOT EXISTS created_by LowCardinality(String) DEFAULT '';
SQL

# ---------- SQLITE L1 ----------
echo "SQLite: L1-кэш"
docker compose exec -T mcp python - <<PY
import os, sqlite3, sqlite_vec
db = sqlite3.connect(os.environ["SQLITE_PATH"])
db.enable_load_extension(True); sqlite_vec.load(db); db.enable_load_extension(False)
db.executescript("""
CREATE TABLE IF NOT EXISTS l1_entries (
    id TEXT PRIMARY KEY, pack TEXT NOT NULL, kind TEXT NOT NULL,
    name TEXT NOT NULL, payload TEXT NOT NULL,
    updated_at TEXT DEFAULT (datetime('now')),
    UNIQUE(pack, kind, name));
CREATE INDEX IF NOT EXISTS l1_pack_kind ON l1_entries(pack, kind);
""")
db.execute("CREATE VIRTUAL TABLE IF NOT EXISTS l1_vec USING vec0("
           "entry_id TEXT PRIMARY KEY, embedding float[$DIM])")
db.commit()
print("  ok")
PY

echo
echo "Схемы применены. Проверка: bash scripts/verify.sh"
