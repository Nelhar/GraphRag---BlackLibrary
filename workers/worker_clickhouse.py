"""Консьюмер graphrag.ingest.v1 → таблица chunks. Эмбеддинги считает сам.

Вставка всегда батчем (README.md):
поштучная вставка в ClickHouse создаёт парт на строку и топит диск/CPU
на фоновых слияниях.
"""
import functools
import logging
import os
import sys
import threading

import clickhouse_connect
from clickhouse_connect import common as _ch_common

# Автосессия делает клиента непригодным для нескольких потоков: второй запрос
# в той же сессии падает с «session is locked» (аудит A14). Сессии нам не
# нужны (ни временных таблиц, ни SET), выключаем до создания клиента.
_ch_common.set_setting("autogenerate_session_id", False)

from common.embeddings import Embedder, check_model_digest
from kafka_worker import Worker, segment_ops
import query_responder
from common import read_clickhouse
from common.quality import classify

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
log = logging.getLogger("worker.clickhouse")


# Клиенты создаются лениво: иначе модуль нельзя импортировать без живого
# ClickHouse (тесты), а get_client ходит на сервер сразу.
@functools.cache
def client():
    return clickhouse_connect.get_client(
        host=os.environ["CLICKHOUSE_HOST"],
        username=os.environ.get("CLICKHOUSE_USER", "graphrag"),
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database="graphrag",
    )


@functools.cache
def embedder():
    return Embedder(
        base_url=os.environ["OLLAMA_URL"],
        model=os.environ.get("EMBED_MODEL", "bge-m3"),
        dim=int(os.environ.get("EMBED_DIM", "1024")),
    )


_COLUMNS = [
    "chunk_id", "source_id", "source_uri", "title", "author",
    "pack", "modality", "lang", "chunk_index", "text", "embedding", "quality", "section",
    "created_by",
]


def embed_input(row: dict) -> str:
    """Что видит эмбеддер (T2.4): название источника и раздел дают чанку
    контекст, которого нет в его тексте. text и chunk_id при этом не меняются."""
    head = "\n".join(x for x in (row.get("title"), row.get("section")) if x)
    return f"{head}\n\n{row['text']}" if head else row["text"]

# mutations_sync=2: ALTER DELETE применяется только к партам, существующим на
# момент создания мутации, и асинхронно. Без синхронности «delete → insert» в
# соседних сегментах не гарантирован по порядку видимости.
_DELETE_SQL = ("ALTER TABLE graphrag.chunks DELETE WHERE source_id = {source_id:String} "
               "SETTINGS mutations_sync = 2")


def _rows(events: list[dict]) -> list[dict]:
    rows = []
    for ev in events:
        src = ev.get("source")
        agent = ev.get("agent") or ""
        if not src:
            continue  # событие без чанков (claim-only / link-only) — этого воркера не касается
        for c in ev.get("chunks") or []:
            rows.append({
                "chunk_id": c["chunk_id"],
                "source_id": src["source_id"],
                "source_uri": src["uri"],
                "title": src.get("title", ""),
                "author": src.get("author", ""),
                "pack": src.get("pack", ""),
                "modality": c.get("modality", "text"),
                "lang": c.get("lang", "mixed"),
                "chunk_index": c["index"],
                "text": c["text"],
                # Шум (оглавления, указатели, колонтитулы) помечается при вставке
                # и не участвует в поиске; удалять — не удаляем (A9).
                "quality": classify(c["text"]),
                "section": c.get("section", ""),
                # Кто записал (план llm-fallback, WRK-2). Переиндексация (reindex.py)
                # переиздаёт чанк без agent, но со старым created_by в самом чанке —
                # иначе ReplacingMergeTree заменил бы строку на created_by=''.
                "created_by": c.get("created_by") or agent,
            })
    return rows


def process_batch(events: list[dict]) -> None:
    segments = [(op, evs, _rows(evs) if op == "upsert" else None) for op, evs in segment_ops(events)]

    # Эмбеддинги — одним вызовом на весь батч, вставка — по сегментам.
    all_rows = [r for op, _, rows in segments if op == "upsert" for r in rows]
    if all_rows:
        for r, v in zip(all_rows, embedder().embed_batch([embed_input(r) for r in all_rows])):
            r["embedding"] = v

    for op, evs, rows in segments:
        if op == "upsert":
            if rows:
                client().insert("chunks", [[r[col] for col in _COLUMNS] for r in rows], column_names=_COLUMNS)
                log.info("inserted %d chunks", len(rows))
            continue
        src = evs[0].get("source") or {}
        if src.get("source_id"):
            client().command(_DELETE_SQL, parameters={"source_id": src["source_id"]})
            log.info("deleted chunks for source_id=%s", src["source_id"])


def handle_query(ev: dict) -> list[dict]:
    # Запросы чтения — в common/read_clickhouse.py: их же вызывает MCP в режиме
    # чтения без Kafka (T3.3).
    return read_clickhouse.handle_query(client(), ev)


if __name__ == "__main__":
    # Эмбеддер ленивый — сверяем модель явно при старте, а не на первом батче.
    check_model_digest(os.environ["OLLAMA_URL"], os.environ.get("EMBED_MODEL", "bge-m3"))
    threading.Thread(
        target=query_responder.run,
        kwargs=dict(
            backend="clickhouse",
            bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            group_id="graphrag-clickhouse-query",
            topic="graphrag.query.clickhouse.v1",
            default_reply_topic="graphrag.reply.v1",
            handle=handle_query,
        ),
        daemon=True,
    ).start()

    Worker(
        name="clickhouse",
        bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        group_id="graphrag-clickhouse",
        topics=["graphrag.ingest.v1"],
        dlq_topic="graphrag.dlq.v1",
        process_batch=process_batch,
        batch_size=int(os.environ.get("BATCH_SIZE", "64")),
        batch_timeout_s=5.0,
        max_retries=int(os.environ.get("MAX_RETRIES", "3")),
    ).run()
