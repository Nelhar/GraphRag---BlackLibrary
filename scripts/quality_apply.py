"""Разметка качества уже залитых чанков (T2.2, аудит A9). Ничего не удаляет.

    docker compose exec -T -w /app mcp python - < scripts/quality_apply.py            # dry-run
    docker compose exec -T -w /app mcp python - --apply < scripts/quality_apply.py    # ЗАПИСЬ

--apply — ЗАПИСЬ (инвариант 3): только по явному «да» человека.
ClickHouse: ALTER UPDATE по классам (колонка не ключевая), синхронно.
Neo4j: через шину — событие с полем chunk_quality, пишет worker-neo4j.
Идемпотентно: переразмечает только чанки, чей класс изменился.
"""
import collections
import json
import logging
import os
import sys
import time
import uuid

logging.disable(logging.CRITICAL)
from confluent_kafka import Producer  # noqa: E402
from db import DB  # noqa: E402
from common.quality import classify  # noqa: E402

APPLY = "--apply" in sys.argv
ch = DB().ch
rows = ch.query("SELECT chunk_id, quality, text FROM graphrag.chunks FINAL").result_rows
changes = collections.defaultdict(list)
for cid, cur, text in rows:
    new = classify(text)
    if new != cur:
        changes[new].append(cid)
print("изменений по классам:", {k: len(v) for k, v in changes.items()}, "из", len(rows))
if not APPLY or not changes:
    print("dry-run — ничего не записано" if not APPLY else "менять нечего")
    sys.exit(0)

for cls, ids in changes.items():
    ch.command(
        "ALTER TABLE graphrag.chunks UPDATE quality = {q:String} WHERE chunk_id IN {ids:Array(String)} "
        # Флаг обязателен: без него ClickHouse 25.3 запрещает ALTER над таблицей
        # с векторным индексом (SUPPORT_IS_DISABLED).
        "SETTINGS mutations_sync = 2, allow_experimental_vector_similarity_index = 1",
        parameters={"q": cls, "ids": ids},
    )
    print(f"  ClickHouse: {cls} ← {len(ids)}")

errors = []
p = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"], "acks": "all", "enable.idempotence": True})
batch_id = uuid.uuid4().hex
flat = [{"chunk_id": cid, "quality": cls} for cls, ids in changes.items() for cid in ids]
for i in range(0, len(flat), 500):
    ev = {"v": 1, "correlation_id": uuid.uuid4().hex, "batch_id": batch_id, "op": "upsert", "origin": "human",
          "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "chunk_quality": flat[i:i + 500]}
    p.produce("graphrag.ingest.v1", key=b"quality-apply", callback=lambda err, msg: err and errors.append(err), value=json.dumps(ev, ensure_ascii=False).encode())
if p.flush(30) or errors:
    raise SystemExit("Kafka не подтвердила все сообщения")
print(f"  Neo4j: опубликовано {len(flat)} меток через шину, batch_id={batch_id}")
