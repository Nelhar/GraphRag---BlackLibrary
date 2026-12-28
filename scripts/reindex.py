"""Переиндексация эмбеддингов чанков той же моделью (T2.4, аудит A18).

text и chunk_id не меняются — поэтому все рёбра графа сохраняются, а
переиндексация = пересчёт векторов с новым входом эмбеддера
(title + section + text) плюс проставленный раздел.

    docker compose -f docker-compose.yml -f compose.tools.yaml run --rm --no-deps -T bl-maint /tools/reindex.py
    Без параметров — dry-run. --apply выполняет запись.

--apply — ЗАПИСЬ (инвариант 3): только по явному «да» человека и после
свежего бэкапа. Публикует upsert-события в graphrag.ingest.v1 (ключ source_id,
~40 чанков на событие). ReplacingMergeTree заменит строки по chunk_id (новый
ingested_at), worker-neo4j сделает идемпотентный MERGE.
Поля источника (uri/title/author/media) — точно из Neo4j: _UPSERT_SOURCES
делает ON MATCH SET, пустые значения затёрли бы существующие.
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
from common.sections import assign_sections  # noqa: E402

APPLY = "--apply" in sys.argv
PER_EVENT = 40

db = DB()
rows = db.ch.query(
    "SELECT source_id, chunk_id, chunk_index, text, modality, lang, pack, quality, title, created_by "
    "FROM graphrag.chunks FINAL ORDER BY source_id, chunk_index"
).result_rows
with db.neo4j.session() as s:
    sources = {r["id"]: r for r in s.run(
        "MATCH (s:Source) RETURN s.id AS id, s.uri AS uri, s.title AS title, "
        "s.author AS author, s.media AS media").data()}

by_src = collections.defaultdict(list)
for r in rows:
    by_src[r[0]].append(r)

problems, plan = [], []
for sid, cs in by_src.items():
    src = sources.get(sid)
    if not src or not src.get("uri"):
        problems.append(f"источник {sid}: нет в Neo4j или нет uri — пропущен")
        continue
    packs = {c[6] for c in cs}
    if len(packs) != 1:
        problems.append(f"источник {sid}: чанки в нескольких паках {packs} — пропущен")
        continue
    if cs[0][8] != src["title"]:
        problems.append(f"источник {sid}: title в CH и Neo4j различается — беру из Neo4j")
    secs = assign_sections([c[3] for c in cs], [c[7] != "ok" for c in cs])
    plan.append((src, packs.pop(), cs, secs))

n_chunks = sum(len(cs) for _, _, cs, _ in plan)
n_events = sum((len(cs) + PER_EVENT - 1) // PER_EVENT for _, _, cs, _ in plan)
print(f"источников {len(plan)}, чанков {n_chunks} из {len(rows)}, событий {n_events}")
for src, pack, cs, secs in sorted(plan, key=lambda x: -len(x[2])):
    got = sum(1 for x in secs if x)
    print(f"  {src['title'][:45]:45} {pack:22} чанков {len(cs):4}  с разделом {got:4}")
for p in problems:
    print("  !", p)
if not APPLY:
    print("dry-run — ничего не записано")
    sys.exit(0)

errors = []
producer = Producer({"bootstrap.servers": kafka_bootstrap_servers(), "acks": "all",
                     "enable.idempotence": True, "compression.type": "zstd", **kafka_tls()})
batch_id = "reindex-" + uuid.uuid4().hex[:12]
sent = 0
for src, pack, cs, secs in plan:
    source = {"source_id": src["id"], "uri": src["uri"], "title": src["title"],
              "author": src.get("author") or "", "media": src.get("media") or "note", "pack": pack}
    for i in range(0, len(cs), PER_EVENT):
        part = cs[i:i + PER_EVENT]
        ev = {"v": 1, "correlation_id": uuid.uuid4().hex, "batch_id": batch_id, "op": "upsert",
              "origin": "human", "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
              "source": source,
              "chunks": [{"chunk_id": c[1], "index": c[2], "text": c[3], "modality": c[4], "lang": c[5],
                          "section": secs[i + k], "created_by": c[9]} for k, c in enumerate(part)]}
        producer.produce("graphrag.ingest.v1", key=src["id"].encode(),
                         callback=lambda err, msg: err and errors.append(err), value=json.dumps(ev, ensure_ascii=False).encode())
        producer.poll(0)
        sent += 1
if producer.flush(60) or errors:
    raise SystemExit("Kafka не подтвердила все сообщения")
print(f"опубликовано событий: {sent}, batch_id={batch_id}")
