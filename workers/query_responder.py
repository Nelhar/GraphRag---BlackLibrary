"""Вторая обязанность каждого воркера: отвечать на запросы оркестратора.

README.md: синхронный с точки зрения MCP путь
чтения, но физически тоже через Kafka (осознанный размен SLA на
отказоустойчивость — READ_MODE=kafka|direct переключает это на стороне MCP).

at-most-once (enable.auto.commit=true) — здесь это не потеря данных, а просто
ответ, который не пришёл вовремя; оркестратор и так ждёт до deadline_ms
и трактует молчание ветки как degraded, а не как ошибку.
"""
import calendar
import json
import logging
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from typing import Callable

from confluent_kafka import Consumer, Producer

from common.kafka_security import kafka_bootstrap_servers, kafka_tls

log = logging.getLogger("query_responder")


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


# ts в событии — с секундной точностью, поэтому к дедлайну добавляем запас 1 с.
_TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
_DEADLINE_SLACK_S = 1.0


def is_expired(ev: dict, now: float | None = None) -> bool:
    """Запрос протух: оркестратор уже перестал ждать ответ.

    После рестарта воркера (offset=latest, но в пределах группы — с последнего
    коммита) из топика приходят запросы многоминутной давности; отвечать на
    них — впустую занимать базу, пока свежие ждут (аудит A6). Без ts или
    с нечитаемым ts — не протух: лучше лишний ответ, чем потерянный."""
    try:
        sent = calendar.timegm(time.strptime(ev["ts"], _TS_FORMAT))
        deadline_s = float(ev.get("deadline_ms", 0)) / 1000
    except (KeyError, TypeError, ValueError):
        return False
    if deadline_s <= 0:
        return False
    return (time.time() if now is None else now) > sent + deadline_s + _DEADLINE_SLACK_S


def run(
    *,
    backend: str,
    bootstrap_servers: str | None = None,
    group_id: str,
    topic: str,
    default_reply_topic: str,
    handle: Callable[[dict], list[dict]],
):
    isolated = os.environ.get("BL_PERSONAL_ISOLATED") == "1"
    decode = json.loads
    if isolated:
        from common.isolated_query import decode_request, validate_reply_topic

        validate_reply_topic(default_reply_topic)
        decode = partial(decode_request, backend=backend, dimension=int(os.environ.get("EMBED_DIM", "1024")))
    bootstrap_servers = kafka_bootstrap_servers(bootstrap_servers)
    consumer = Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "enable.auto.commit": True,
        "auto.offset.reset": "latest",
        **kafka_tls(),
    })
    consumer.subscribe([topic])
    producer = Producer({"bootstrap.servers": bootstrap_servers, "acks": "all", **kafka_tls()})

    concurrency = int(os.environ.get("QUERY_CONCURRENCY", "4"))
    pool = ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix=f"q-{backend}")
    # Не больше 2×concurrency запросов в работе и в очереди пула: при переполнении
    # цикл poll ждёт, а не копит задачи без предела.
    in_flight = threading.BoundedSemaphore(concurrency * 2)

    def answer(ev: dict) -> None:
        correlation_id = ev.get("correlation_id", "")
        try:
            if is_expired(ev):  # мог протухнуть, пока ждал в очереди пула
                log.info("query expired backend=%s correlation_id=%s", backend, correlation_id)
                return
            t0 = time.monotonic()
            payload = None
            try:
                items = handle(ev)
                reply = {
                    "v": 1, "correlation_id": correlation_id, "ts": _now(),
                    "backend": backend, "status": "ok", "items": items,
                }
                if isolated:
                    if type(items) is not list:
                        raise ValueError("Invalid query result")
                    payload = json.dumps(reply, ensure_ascii=False, allow_nan=False).encode()
            except Exception as exc:  # noqa: BLE001 — ветка обязана ответить хоть чем-то, не молчать
                if isolated:
                    log.warning("query failed backend=%s correlation_id=%s", backend, correlation_id)
                    error = "unavailable"
                else:
                    log.exception("query failed backend=%s correlation_id=%s", backend, correlation_id)
                    error = str(exc)[:300]
                reply = {
                    "v": 1, "correlation_id": correlation_id, "ts": _now(),
                    "backend": backend, "status": "error", "error": error, "items": [],
                }
            try:
                producer.produce(
                    default_reply_topic,  # The requester cannot redirect replies to the worker's DLQ.
                    key=correlation_id.encode(),
                    value=payload if payload is not None else json.dumps(reply, ensure_ascii=False).encode(),
                )
                producer.poll(0)
            except Exception:
                if not isolated:
                    raise
                log.warning("query reply failed backend=%s correlation_id=%s", backend, correlation_id)
                return
            log.info(
                "query answered backend=%s correlation_id=%s status=%s duration_ms=%d",
                backend, correlation_id, reply["status"], int((time.monotonic() - t0) * 1000),
            )
        finally:
            in_flight.release()

    log.info("query responder started backend=%s topic=%s concurrency=%d", backend, topic, concurrency)
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        try:
            ev = decode(msg.value())
        except (ValueError, TypeError, RecursionError):
            continue
        if not isinstance(ev, dict) or not isinstance(ev.get("correlation_id"), str):
            continue
        if is_expired(ev):
            log.info("query expired backend=%s correlation_id=%s", backend, ev.get("correlation_id", ""))
            continue
        in_flight.acquire()
        pool.submit(answer, ev)
