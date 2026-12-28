"""Разметка качества уже залитых чанков (T2.2, аудит A9). Ничего не удаляет.

    docker compose -f docker-compose.yml -f compose.tools.yaml run --rm --no-deps bl-maint /tools/quality_apply.py          # dry-run
    docker compose -f docker-compose.yml -f compose.tools.yaml run --rm --no-deps bl-maint /tools/quality_apply.py --apply  # ЗАПИСЬ

--apply — ЗАПИСЬ (инвариант 3): только по явному «да» человека.
Neo4j: через шину — событие с полем chunk_quality, пишет worker-neo4j.
ClickHouse: после ACK всех сообщений — синхронный ALTER UPDATE по классам.
Переразмечает только чанки, чей класс изменился. При частичном результате
сверить batch_id, не повторять вслепую.
"""
import collections
import json
import logging
import sys
import time
import uuid

logging.disable(logging.CRITICAL)
from confluent_kafka import Producer  # noqa: E402
from db import DB  # noqa: E402
from common.kafka_security import kafka_bootstrap_servers, kafka_tls  # noqa: E402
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


def publish(flat):
    batch_id = uuid.uuid4().hex
    size = 500
    total = (len(flat) + size - 1) // size
    acknowledged = set()
    failed = set()

    def on_delivery(err, _msg, index):
        (acknowledged if err is None else failed).add(index)

    try:
        p = Producer({"bootstrap.servers": kafka_bootstrap_servers(), "acks": "all",
                      "enable.idempotence": True, **kafka_tls()})
        print(f"  Kafka: отправка {total} сообщений, batch_id={batch_id}", file=sys.stderr, flush=True)
        for i in range(0, len(flat), size):
            ev = {"v": 1, "correlation_id": uuid.uuid4().hex, "batch_id": batch_id, "op": "upsert", "origin": "human",
                  "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "chunk_quality": flat[i:i + size]}
            p.produce("graphrag.ingest.v1", key=b"quality-apply", value=json.dumps(ev, ensure_ascii=False).encode(),
                      callback=lambda err, msg, index=i: on_delivery(err, msg, index))
        left = p.flush(30)
    except Exception as exc:
        sys.exit(f"Kafka: {type(exc).__name__}, ACK {len(acknowledged)}/{total}, batch_id={batch_id}; "
                 "ClickHouse не изменён. Сверьте партию перед повтором.")
    if left != 0 or failed or len(acknowledged) != total:
        sys.exit(f"Kafka: ACK {len(acknowledged)}/{total}, ошибок {len(failed)}, осталось {left}, "
                 f"batch_id={batch_id}; ClickHouse не изменён. Сверьте партию перед повтором.")
    return batch_id


flat = [{"chunk_id": cid, "quality": cls} for cls, ids in changes.items() for cid in ids]
batch_id = publish(flat)
print(f"  Kafka: подтверждены сообщения с {len(flat)} метками, batch_id={batch_id}", file=sys.stderr, flush=True)

for cls, ids in changes.items():
    ch.command(
        "ALTER TABLE graphrag.chunks UPDATE quality = {q:String} WHERE chunk_id IN {ids:Array(String)} "
        # Флаг обязателен: без него ClickHouse 25.3 запрещает ALTER над таблицей
        # с векторным индексом (SUPPORT_IS_DISABLED).
        "SETTINGS mutations_sync = 2, allow_experimental_vector_similarity_index = 1",
        parameters={"q": cls, "ids": ids},
    )
    print(f"  ClickHouse: {cls} ← {len(ids)}")
