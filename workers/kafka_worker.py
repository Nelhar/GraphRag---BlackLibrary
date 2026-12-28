"""Общий цикл воркера: чтение батча, retry с бэкоффом, DLQ, коммит после записи.

Порядок из README.md менять нельзя:
  1. прочитать (auto.commit=false)
  2. посчитать эмбеддинги батчем
  3. записать в базу
  4. дождаться подтверждения записи
  5. только теперь закоммитить оффсет
"""
import json
import logging
import time
from dataclasses import dataclass
from typing import Callable

from confluent_kafka import Consumer, KafkaError, Producer

from common.kafka_security import kafka_bootstrap_servers, kafka_tls

log = logging.getLogger("worker")

RETRY_DELAYS = (1, 4, 16)


def segment_ops(events: list[dict]) -> list[tuple[str, list[dict]]]:
    """Режет батч на упорядоченные сегменты: подряд идущие upsert → один
    сегмент, каждое delete → свой. Применять строго по порядку.

    Раньше все delete батча выполнялись после всех insert, и «перезалить
    документ» (kb_forget + kb_ingest_document в пределах одного батча) стирал
    только что вставленные данные (аудит A1)."""
    segments: list[tuple[str, list[dict]]] = []
    for ev in events:
        op = "delete" if ev.get("op") == "delete" else "upsert"
        if op == "upsert" and segments and segments[-1][0] == "upsert":
            segments[-1][1].append(ev)
        else:
            segments.append((op, [ev]))
    return segments


@dataclass
class Event:
    raw: bytes
    key: bytes | None
    body: dict


def _parse(msg) -> Event | tuple[None, str]:
    try:
        body = json.loads(msg.value())
        if not isinstance(body, dict):
            raise ValueError("тело сообщения — не JSON-объект")
        return Event(raw=msg.value(), key=msg.key(), body=body)
    except (TypeError, ValueError) as exc:
        return None, str(exc)


class Worker:
    def __init__(
        self,
        *,
        name: str,
        bootstrap_servers: str | None = None,
        group_id: str,
        topics: list[str],
        dlq_topic: str,
        process_batch: Callable[[list[dict]], None],
        batch_size: int = 64,
        batch_timeout_s: float = 5.0,
        max_retries: int = 3,
    ):
        self.name = name
        self.process_batch = process_batch
        self.batch_size = batch_size
        self.batch_timeout_s = batch_timeout_s
        self.max_retries = max_retries
        self.dlq_topic = dlq_topic

        bootstrap_servers = kafka_bootstrap_servers(bootstrap_servers)
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": 600000,  # эмбеддинг батча на CPU может занять минуты
            **kafka_tls(),
        })
        self.consumer.subscribe(topics)

        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "compression.type": "zstd",
            "enable.idempotence": True,
            "acks": "all",
            **kafka_tls(),
        })

    def _dlq(self, body: dict, error: str, attempts: int):
        payload = dict(body)
        payload["failure"] = {
            "worker": self.name,  # оба воркера пишут в один DLQ — какая база не приняла
            "attempts": attempts,
            "last_error": error[:2000],
            "failed_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        }
        result = []
        self.producer.produce(
            self.dlq_topic,
            callback=lambda err, msg: result.append(err),
            key=str(body.get("correlation_id") or body.get("batch_id") or "").encode(),
            value=json.dumps(payload, ensure_ascii=False).encode(),
        )
        self.producer.flush(10)
        if not result or result[0] is not None:
            raise RuntimeError("DLQ не подтвердила запись, offset не зафиксирован")
        log.error(
            "dlq worker=%s correlation_id=%s batch_id=%s attempts=%d error=%s",
            self.name, body.get("correlation_id"), body.get("batch_id"), attempts, error,
        )

    def _process_with_retry(self, events: list[Event]):
        bodies = [e.body for e in events]
        last_error = None
        for attempt in range(1, self.max_retries + 1):
            t0 = time.monotonic()
            try:
                self.process_batch(bodies)
                log.info(
                    "processed worker=%s n=%d attempt=%d duration_ms=%d",
                    self.name, len(bodies), attempt, int((time.monotonic() - t0) * 1000),
                )
                return
            except Exception as exc:  # noqa: BLE001 — граница: любая ошибка обязана уйти в DLQ, не уронить воркер
                last_error = str(exc)
                log.warning(
                    "batch failed worker=%s attempt=%d/%d error=%s",
                    self.name, attempt, self.max_retries, last_error,
                )
                if attempt < self.max_retries:
                    time.sleep(RETRY_DELAYS[min(attempt - 1, len(RETRY_DELAYS) - 1)])

        # Батч не прошёл 3 раза — изолируем по одному, чтобы не топить весь батч
        # из-за одного битого сообщения.
        for e in events:
            try:
                self.process_batch([e.body])
                log.info("processed worker=%s n=1 (isolated retry ok)", self.name)
            except Exception as exc:  # noqa: BLE001
                self._dlq(e.body, str(exc) or last_error or "unknown", self.max_retries)

    def run(self):
        log.info("worker=%s started", self.name)
        batch: list[Event] = []
        last_flush = time.monotonic()
        try:
            while True:
                msg = self.consumer.poll(1.0)
                now = time.monotonic()

                if msg is not None:
                    if msg.error():
                        if msg.error().code() != KafkaError._PARTITION_EOF:
                            log.error("kafka error worker=%s: %s", self.name, msg.error())
                    else:
                        parsed = _parse(msg)
                        if isinstance(parsed, tuple):
                            _, err = parsed
                            log.error("malformed message worker=%s error=%s", self.name, err)
                            # Битый JSON никогда не пройдёт — сразу в DLQ, без ретраев.
                            self._dlq({"raw_undecodable": True}, err, 1)
                            if not batch:
                                self.consumer.commit(asynchronous=False)
                        else:
                            batch.append(parsed)

                should_flush = batch and (
                    len(batch) >= self.batch_size or (now - last_flush) >= self.batch_timeout_s
                )
                if should_flush:
                    self._process_with_retry(batch)
                    self.consumer.commit(asynchronous=False)
                    batch = []
                    last_flush = now
        finally:
            # При исключении незавершённый батч прочитается повторно.
            self.consumer.close()
