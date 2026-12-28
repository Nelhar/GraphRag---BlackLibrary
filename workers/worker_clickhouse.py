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
from base64 import b64encode
from collections.abc import Callable
from contextlib import closing
from urllib.parse import urlencode

import clickhouse_connect
from clickhouse_connect import common as _ch_common
from clickhouse_connect.driver.binding import bind_query
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError
from clickhouse_connect.driver.httputil import check_conn_expiration, check_env_proxy, get_pool_manager
from urllib3 import Timeout
from urllib3.exceptions import HTTPError

# Автосессия делает клиента непригодным для нескольких потоков: второй запрос
# в той же сессии падает с «session is locked» (аудит A14). Сессии нам не
# нужны (ни временных таблиц, ни SET), выключаем до создания клиента.
_ch_common.set_setting("autogenerate_session_id", False)

from common.destructive import DELETE_NODE_KINDS, SIGNATURE_FIELD
from common.embeddings import Embedder, check_model_digest
from kafka_worker import Worker, segment_ops
import query_responder
from common import read_clickhouse
from common.quality import classify

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
log = logging.getLogger("worker.clickhouse")


def _connection_options():
    # Те же HTTP-настройки, что и у исходного клиента по умолчанию.
    return dict(
        interface="http",
        host=os.environ["CLICKHOUSE_HOST"] or "localhost",
        port=8123,
        username=os.environ.get("CLICKHOUSE_USER", "graphrag"),
        password=os.environ["CLICKHOUSE_PASSWORD"],
        database="graphrag",
        connect_timeout=10,
        send_receive_timeout=300,
    )


# Клиенты создаются лениво: get_client ходит на сервер сразу.
@functools.cache
def client():
    return clickhouse_connect.get_client(**_connection_options())


@functools.cache
def _delete_transport_config():
    options = _connection_options()
    scheme, host, port = options["interface"], options["host"], options["port"]
    pool = get_pool_manager(
        http_proxy=check_env_proxy(scheme, host, port),
        timeout=Timeout(connect=options["connect_timeout"], read=options["send_receive_timeout"]),
    )
    query = urlencode({"database": options["database"], "wait_end_of_query": 1,
                       "send_progress_in_http_headers": 0})
    headers = {}
    if options["username"]:
        credentials = f"{options['username']}:{options['password']}".encode()
        headers["Authorization"] = "Basic " + b64encode(credentials).decode()
    return pool, f"{scheme}://{host}:{port}/?{query}", headers


def _delete_transport():
    pool, url, headers = _delete_transport_config()
    check_conn_expiration(pool)
    return pool, url, headers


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


def _delete_source(source_id: str) -> None:
    # В clickhouse-connect 0.15.1 command() повторяет reset независимо от
    # query_retries. Минуем этот цикл только для ALTER DELETE. Параметр запроса
    # передаём в multipart-теле, чтобы он не попал в URL и журналы транспорта.
    sql, params = bind_query(_DELETE_SQL, {"source_id": source_id})
    try:
        pool, url, headers = _delete_transport()
        with closing(pool.request("POST", url, fields={"query": sql, **params}, headers=headers,
                                  retries=False, redirect=False, preload_content=True)) as response:
            # У ALTER DELETE нет результирующих строк. Даже при HTTP 200
            # непустое тело может быть ошибкой, пришедшей после заголовков.
            if response.status != 200 or "X-ClickHouse-Exception-Code" in response.headers or response.data:
                raise DatabaseError(f"ClickHouse source deletion not confirmed (HTTP {response.status})")
    except (HTTPError, OSError):
        raise OperationalError("ClickHouse source deletion not confirmed (HTTP transport error)") from None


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


def _delete_target(event: dict) -> str | None:
    """Вернуть source_id или None для валидной цели, существующей только в графе."""
    def identifier(value: object) -> bool:
        return isinstance(value, str) and bool(value.strip())

    # Те же формы целей, что в permit_for, включая прямые вызовы без Kafka.
    fields = event.keys() - {"op", "op_id", "generation", "v", "ts", "batch_id",
                             "correlation_id", "agent", SIGNATURE_FIELD}
    op = event.get("op", "upsert")
    if op == "delete" and fields == {"source"}:
        source = event["source"]
        if isinstance(source, dict) and set(source) == {"source_id"} and identifier(source["source_id"]):
            return source["source_id"]
    elif op == "delete" and fields == {"delete_kind", "delete_ids"}:
        ids = event["delete_ids"]
        if (event["delete_kind"] in DELETE_NODE_KINDS and isinstance(ids, list) and ids
                and all(map(identifier, ids)) and len(ids) == len(set(ids))):
            return None
    elif op == "upsert" and fields == {"delete_relations"}:
        relations = event["delete_relations"]
        if isinstance(relations, list) and relations and all(
            isinstance(rel, dict) and set(rel) == {"from", "rel", "to"}
            and all(map(identifier, rel.values())) for rel in relations
        ):
            return None
    raise ValueError("неопределённая или смешанная цель удаления ClickHouse")


def process_batch(events: list[dict]) -> str | None:
    return prepare_batch(events)()


def prepare_batch(events: list[dict]) -> Callable[[], str | None]:
    segments = [(op, _rows(evs) if op == "upsert" else _delete_target(evs[0]))
                for op, evs in segment_ops(events, split_destructive=True)]

    # Эмбеддинги — одним вызовом на весь батч, вставка — по сегментам.
    all_rows = [r for op, rows in segments if op == "upsert" for r in rows]
    if all_rows:
        for r, v in zip(all_rows, embedder().embed_batch([embed_input(r) for r in all_rows]), strict=True):
            r["embedding"] = v
    return lambda: _write_segments(segments)


def _write_segments(segments) -> str | None:
    outcome = None
    for op, value in segments:
        if op == "upsert":
            rows = value
            if rows:
                client().insert("chunks", [[r[col] for col in _COLUMNS] for r in rows], column_names=_COLUMNS)
                log.info("inserted %d chunks", len(rows))
        elif value is None:
            outcome = "not_applicable"
        else:
            _delete_source(value)
            log.info("deleted chunks for source")
            outcome = "applied"
    # Квитанция относится к одной команде, а не к смешанному батчу.
    return outcome if len(segments) == 1 else None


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
        prepare_batch=prepare_batch,
        batch_size=int(os.environ.get("BATCH_SIZE", "64")),
        batch_timeout_s=5.0,
        max_retries=int(os.environ.get("MAX_RETRIES", "3")),
    ).run()
