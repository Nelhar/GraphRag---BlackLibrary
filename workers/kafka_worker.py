"""Общий цикл воркера: батчи проекций через барьер, коммит после подтверждения.

Порядок из README.md менять нельзя:
  1. прочитать (auto.commit=false)
  2. посчитать эмбеддинги батчем
  3. записать в базу
  4. дождаться подтверждения записи
  5. только теперь закоммитить оффсет
"""
import json
import logging
import math
import os
import re
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import load_pem_public_key

from common.deletion_fence import Fence, StaleBeforeClaim
from common.destructive import SIGNATURE_FIELD, is_destructive, permit_for, verify_event
from common.kafka_security import kafka_bootstrap_servers, kafka_tls

log = logging.getLogger("worker")

RETRY_DELAYS = (1, 4, 16)
PROJECTIONS = frozenset(("neo4j", "clickhouse"))


def segment_ops(events: list[dict], *, split_destructive: bool = False) -> list[tuple[str, list[dict]]]:
    """Режет батч на упорядоченные сегменты: подряд идущие upsert → один
    сегмент, каждое delete → свой. Применять строго по порядку.

    split_destructive отделяет также удаления связей с op=upsert.
    Раньше все delete батча выполнялись после всех insert, и «перезалить
    документ» (kb_forget + kb_ingest_document в пределах одного батча) стирал
    только что вставленные данные (аудит A1)."""
    segments: list[tuple[str, list[dict]]] = []
    for ev in events:
        deletion = is_destructive(ev) if split_destructive else ev.get("op") == "delete"
        op = "delete" if deletion else "upsert"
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
    permit: dict | None = None


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict:
    body = {}
    for key, value in pairs:
        if key in body:
            raise ValueError("повтор ключа JSON-объекта")
        body[key] = value
    return body


def _reject_json_constant(_: str) -> None:
    raise ValueError("неконечное число в JSON")


def _finite_json_float(value: str) -> float:
    number = float(value)
    if not math.isfinite(number):
        _reject_json_constant(value)
    return number


def _validate_unicode(value: object) -> None:
    # json.loads допускает одиночные суррогаты. Проверяем и имена полей
    # до логирования, формирования ключа Kafka и сериализации в DLQ.
    if isinstance(value, str):
        value.encode("utf-8")
    elif isinstance(value, dict):
        for key, item in value.items():
            key.encode("utf-8")
            _validate_unicode(item)
    elif isinstance(value, list):
        for item in value:
            _validate_unicode(item)


def _load_delete_public_key() -> Ed25519PublicKey:
    path = os.environ.get("BL_DELETE_PUBLIC_KEY_FILE")
    if not path:
        raise RuntimeError("не задан BL_DELETE_PUBLIC_KEY_FILE; offset не зафиксирован")
    try:
        pem = Path(path).read_bytes().strip()
        # PEM-загрузчик сам по себе не гарантирует, что в файле ровно один блок.
        if not re.fullmatch(
            rb"-----BEGIN PUBLIC KEY-----\r?\n(?:[A-Za-z0-9+/=]+\r?\n)+-----END PUBLIC KEY-----",
            pem,
        ):
            raise ValueError
        public_key = load_pem_public_key(pem)
        if not isinstance(public_key, Ed25519PublicKey):
            raise ValueError
        return public_key
    except (OSError, ValueError, UnsupportedAlgorithm):
        raise RuntimeError("не удалось загрузить открытый ключ Ed25519; offset не зафиксирован") from None


def _parse(msg, *, skip_deletes: bool = False) -> Event | tuple[None, str] | None:
    raw = msg.value()
    try:
        body = json.loads(
            raw, object_pairs_hook=_unique_json_object,
            parse_constant=_reject_json_constant, parse_float=_finite_json_float,
        )
        _validate_unicode(body)
    except (TypeError, ValueError, RecursionError):
        return None, "недопустимый JSON в сообщении"
    if not isinstance(body, dict):
        return None, "тело сообщения — не JSON-объект"
    for field in ("batch_id", "correlation_id"):
        value = body.get(field)
        if value is not None and not isinstance(value, str):
            return None, "идентификатор Kafka-события должен быть строкой или null"

    signed = SIGNATURE_FIELD in body
    destructive = is_destructive(body)
    if skip_deletes and (signed or destructive):
        return None  # enrich не исполняет удаление и не загружает ключ доверия.

    key = msg.key()
    if signed:
        public_key = _load_delete_public_key()
        try:
            topic = msg.topic()
            verify_event(body, topic, key, public_key)
            permit = permit_for(body, topic, key)
        except ValueError:
            return None, "подпись или форма команды удаления не прошла проверку"
        return Event(raw=raw, key=key, body=body, permit=permit)

    if body.get("op", "upsert") not in ("upsert", "delete"):
        return None, "недопустимая операция Kafka"
    if destructive:
        return None, "операция удаления без подписи"
    return Event(raw=raw, key=key, body=body)


class Worker:
    prepare_batch = None

    def __init__(
        self,
        *,
        name: str,
        bootstrap_servers: str | None = None,
        group_id: str,
        topics: list[str],
        dlq_topic: str,
        process_batch: Callable[[list[dict]], object],
        prepare_batch: Callable[[list[dict]], Callable[[], object]] | None = None,
        batch_size: int = 64,
        batch_timeout_s: float = 5.0,
        max_retries: int = 3,
    ):
        self.name = name
        self.process_batch = process_batch
        self.prepare_batch = prepare_batch
        self.batch_size = batch_size
        self.batch_timeout_s = batch_timeout_s
        self.max_retries = max_retries
        self.dlq_topic = dlq_topic

        self.fence = None
        if name in PROJECTIONS:
            fence_path = os.environ.get("BL_DELETE_FENCE")
            if not fence_path:
                raise RuntimeError("не задан BL_DELETE_FENCE")
            self.fence = Fence(fence_path)
            self.fence.claim_timeout = 30.0

        bootstrap_servers = kafka_bootstrap_servers(bootstrap_servers)
        self.consumer = Consumer({
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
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
        outstanding = self.producer.flush(10)
        if outstanding != 0 or len(result) != 1 or result[0] is not None:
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

    def _ordinary(self, bodies):
        if self.prepare_batch is None:
            self.fence.apply(self.name, None, lambda: self.process_batch(bodies))
            return
        # Подготовка и эмбеддинги не пишут в проекции. Никогда не оборачиваем
        # в этот retry сам захват, запись в БД или фиксацию результата.
        attempts = max(1, self.max_retries)
        for attempt in range(attempts):
            try:
                effect = self.prepare_batch(bodies)
            except Exception:
                if attempt + 1 < attempts:
                    time.sleep(RETRY_DELAYS[min(attempt, len(RETRY_DELAYS) - 1)])
            else:
                self.fence.apply(self.name, None, effect)
                return
        if len(bodies) > 1:
            for body in bodies:
                self._ordinary([body])
        else:
            self._dlq(bodies[0], 'не удалось подготовить запись до обращения к БД', attempts)

    def _commit_completed(self, messages):
        offsets = {}
        for msg in messages:
            topic, partition = msg.topic(), msg.partition()
            offsets[topic, partition] = TopicPartition(topic, partition, msg.offset() + 1)
        result = self.consumer.commit(offsets=list(offsets.values()), asynchronous=False)
        if result and any(tp.error is not None for tp in result):
            raise RuntimeError("Kafka не подтвердила commit всех обработанных партиций")

    def _apply_delete(self, body: dict) -> None:
        outcome = self.process_batch([body])
        if self.name != "clickhouse":
            return
        # Форма уже проверена permit_for: Source либо цель только в графе.
        if "source" in body:
            if outcome != "applied":
                raise RuntimeError("ClickHouse не подтвердил удаление Source")
        elif outcome != "not_applicable":
            raise RuntimeError("ClickHouse не подтвердил неприменимость удаления")

    def run(self):
        log.info("worker=%s started", self.name)
        batch = []
        last_flush = time.monotonic()

        def flush_batch():
            nonlocal last_flush
            if not batch:
                return
            messages, events = zip(*batch)
            if self.name in PROJECTIONS:
                bodies = [event.body for event in events]
                # Ни эффект с неизвестным исходом, ни отказ SQLite не повторяем.
                self._ordinary(bodies)
                log.info("processed worker=%s n=%d", self.name, len(bodies))
            else:
                self._process_with_retry(list(events))
            self._commit_completed(messages)
            batch.clear()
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
                        parsed = _parse(msg, skip_deletes=self.name == "enrich")
                        if isinstance(parsed, Event) and parsed.permit is None:
                            batch.append((msg, parsed))
                        else:
                            # Поллинг уже выдал msg, но старый батч может фиксировать
                            # только собственные позиции, а не позицию консьюмера.
                            flush_batch()
                            if isinstance(parsed, Event):
                                if self.name not in PROJECTIONS:
                                    raise RuntimeError("удаление допустимо только в проекциях")
                                body = parsed.body
                                try:
                                    self.fence.await_peer(self.name, parsed.permit, msg.partition(), msg.offset())
                                except StaleBeforeClaim:
                                    self._dlq({'rejected_delete': True}, 'команда устарела до захвата', 1)
                                else:
                                    self.fence.apply(self.name, parsed.permit, lambda: self._apply_delete(body))
                            elif isinstance(parsed, tuple):
                                _, err = parsed
                                log.error("malformed message worker=%s error=%s", self.name, err)
                                self._dlq({"raw_undecodable": True}, err, 1)
                            self._commit_completed((msg,))

                should_flush = batch and (
                    len(batch) >= self.batch_size or (now - last_flush) >= self.batch_timeout_s
                )
                if should_flush:
                    flush_batch()
        finally:
            # При исключении незавершённый батч прочитается повторно.
            self.consumer.close()
