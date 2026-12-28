-- Bootstrap for an empty I22 projection (EMBED_DIM=1024).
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
    quality      LowCardinality(String) DEFAULT 'ok',
    section      String DEFAULT '',
    created_by   LowCardinality(String) DEFAULT '',
    CONSTRAINT emb_dim CHECK length(embedding) = 1024,
    INDEX idx_vec embedding TYPE vector_similarity('hnsw', 'cosineDistance') GRANULARITY 1,
    INDEX idx_text text TYPE tokenbf_v1(32768, 3, 0) GRANULARITY 4
)
ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY chunk_id
PARTITION BY pack
SETTINGS index_granularity = 8192;