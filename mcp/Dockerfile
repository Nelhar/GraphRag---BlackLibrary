FROM python:3.12-slim

WORKDIR /app
COPY mcp/requirements.txt .
COPY constraints.txt .
RUN pip install --no-cache-dir -c constraints.txt -r requirements.txt

# Словарь cl100k_base для чанкинга — в образ. Иначе tiktoken качает его из
# интернета при каждом свежем старте контейнера: оборванная загрузка роняла
# старт MCP, без сети он не поднимался вовсе (аудит A21).
ENV TIKTOKEN_CACHE_DIR=/opt/tiktoken
RUN python -c "import tiktoken; tiktoken.get_encoding('cl100k_base')" && ls /opt/tiktoken | head -1

# Контекст сборки — корень репозитория (T3.1): общий код в common/.
COPY common/ ./common/
COPY mcp/agents.py mcp/approval.py mcp/auth.py mcp/chunking.py mcp/packs.py mcp/l1.py mcp/db.py mcp/orchestrator.py mcp/dlq_watcher.py mcp/toolctx.py mcp/server.py ./

EXPOSE 8765
CMD ["python", "server.py"]
