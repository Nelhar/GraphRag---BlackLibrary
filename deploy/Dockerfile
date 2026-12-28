# BuildKit named contexts: wheelhouse contains wheels; tokenizer contains the cl100k_base cache file.
# Compose supplies the commands and runtime mounts.
FROM python:3.12-slim AS base
WORKDIR /app
ENV PYTHONPATH=/app
COPY constraints.txt ./
COPY common/__init__.py common/delete_authority.py common/deletion_fence.py \
     common/destructive.py common/embeddings.py common/enrich.py common/hybrid_read_lab.py \
     common/ids.py common/isolated_ipc.py common/isolated_query.py common/kafka_security.py \
     common/lexical.py common/provenance.py common/quality.py common/read_clickhouse.py \
     common/read_neo4j.py common/read_port_lab.py common/sections.py ./common/

FROM base AS mcp
COPY deploy/requirements-mcp.txt ./
RUN --network=none --mount=type=bind,from=wheelhouse,target=/wheels \
    python -m pip install --no-index --find-links=/wheels --only-binary=:all: \
    --no-cache-dir --disable-pip-version-check -c constraints.txt -r requirements-mcp.txt
ENV BL_PERSONAL_ISOLATED=1
ENV TIKTOKEN_CACHE_DIR=/opt/tiktoken-cache
COPY --from=tokenizer /9b5ad71b2ce5302211f9c61530b329a4922fc6a4 /opt/tiktoken-cache/9b5ad71b2ce5302211f9c61530b329a4922fc6a4
COPY mcp/agents.py mcp/approval.py mcp/auth.py mcp/chunking.py mcp/hybrid_routes_lab.py \
     mcp/isolated_mcp.py mcp/orchestrator.py mcp/packs.py mcp/server.py mcp/toolctx.py ./

FROM base AS enrich
COPY deploy/requirements-enrich.txt ./
RUN --network=none --mount=type=bind,from=wheelhouse,target=/wheels \
    python -m pip install --no-index --find-links=/wheels --only-binary=:all: \
    --no-cache-dir --disable-pip-version-check -c constraints.txt -r requirements-enrich.txt
ENV BL_PERSONAL_ISOLATED=1
COPY workers/kafka_worker.py workers/worker_enrich.py ./

FROM base AS reader
COPY deploy/requirements-reader.txt ./
RUN --network=none --mount=type=bind,from=wheelhouse,target=/wheels \
    python -m pip install --no-index --find-links=/wheels --only-binary=:all: \
    --no-cache-dir --disable-pip-version-check -c constraints.txt -r requirements-reader.txt
COPY mcp/db.py mcp/isolated_reader.py ./

FROM base AS approve
COPY deploy/requirements-approve.txt ./
RUN --network=none --mount=type=bind,from=wheelhouse,target=/wheels \
    python -m pip install --no-index --find-links=/wheels --only-binary=:all: \
    --no-cache-dir --disable-pip-version-check -c constraints.txt -r requirements-approve.txt
COPY mcp/agents.py mcp/approval.py mcp/isolated_approval_service.py mcp/isolated_owner.py mcp/l1.py ./

FROM base AS cli
COPY mcp/isolated_cli.py ./

FROM base AS inject
COPY deploy/requirements-inject.txt ./
RUN --network=none --mount=type=bind,from=wheelhouse,target=/wheels \
    python -m pip install --no-index --find-links=/wheels --only-binary=:all: \
    --no-cache-dir --disable-pip-version-check -c constraints.txt -r requirements-inject.txt
COPY scripts/inject.py ./scripts/

FROM base AS neo4j
COPY deploy/requirements-neo4j.txt ./
RUN --network=none --mount=type=bind,from=wheelhouse,target=/wheels \
    python -m pip install --no-index --find-links=/wheels --only-binary=:all: \
    --no-cache-dir --disable-pip-version-check -c constraints.txt -r requirements-neo4j.txt
ENV BL_PERSONAL_ISOLATED=1
COPY workers/kafka_worker.py workers/query_responder.py workers/worker_neo4j.py ./

FROM base AS clickhouse
COPY deploy/requirements-clickhouse.txt ./
RUN --network=none --mount=type=bind,from=wheelhouse,target=/wheels \
    python -m pip install --no-index --find-links=/wheels --only-binary=:all: \
    --no-cache-dir --disable-pip-version-check -c constraints.txt -r requirements-clickhouse.txt
ENV BL_PERSONAL_ISOLATED=1
COPY workers/kafka_worker.py workers/query_responder.py workers/worker_clickhouse.py ./