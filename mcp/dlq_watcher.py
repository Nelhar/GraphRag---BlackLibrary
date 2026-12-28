"""Фоновый консьюмер graphrag.dlq.v1: разбор мимо человека не делаем
(README.md), только регистрируем факт отказа в L1-журнале,
чтобы kb_ingest_status честно показывал failed вместо вечного pending."""
import json
import logging
import threading

from confluent_kafka import Consumer

from common.kafka_security import kafka_bootstrap_servers, kafka_tls

log = logging.getLogger("mcp.dlq")


def summarize(payload: dict) -> str:
    """Сжатая суть события: сам DLQ живёт в Kafka 30 дней, журнал — дольше."""
    src = payload.get("source") or {}
    failure = payload.get("failure") or {}
    return json.dumps({
        "worker": failure.get("worker"),
        "kind": failure.get("kind", "error"),  # missing_endpoints — частичный отказ
        "op": payload.get("op"),
        "title": src.get("title"),
        "uri": src.get("uri"),
        "chunks": len(payload.get("chunks") or []),
        "entities": len(payload.get("entities") or []),
        "claims": len(payload.get("claims") or []),
        "relations": len(payload.get("relations") or []),
        "raw_undecodable": bool(payload.get("raw_undecodable")),
    }, ensure_ascii=False)


def run(*, bootstrap_servers: str | None = None, topic: str, l1):
    consumer = Consumer({
        "bootstrap.servers": kafka_bootstrap_servers(bootstrap_servers),
        "group.id": "graphrag-mcp-dlq",
        "enable.auto.commit": True,
        "auto.offset.reset": "earliest",
        **kafka_tls(),
    })
    consumer.subscribe([topic])
    log.info("dlq watcher started")
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        try:
            payload = json.loads(msg.value())
        except (ValueError, TypeError):
            payload = None
        if not isinstance(payload, dict):
            payload = {"raw_undecodable": True}
        for key in ("failure", "source"):
            if not isinstance(payload.get(key), dict):
                payload[key] = {}
        for key in ("chunks", "entities", "claims", "relations"):
            if not isinstance(payload.get(key), list):
                payload[key] = []
        # Раньше сообщения без batch_id молча пропускались — а именно так воркер
        # пишет в DLQ нераспарсиваемый JSON: такой отказ не видел никто (A12).
        batch_id = payload.get("batch_id") or "(нет batch_id)"
        item_id = (payload.get("source") or {}).get("source_id") or payload.get("correlation_id")
        failure = payload.get("failure") or {}
        l1.failure_add(batch_id, item_id, failure.get("last_error", "unknown"), summarize(payload))
        log.warning("dlq registered batch_id=%s item_id=%s worker=%s", batch_id, item_id, failure.get("worker"))


def start_thread(**kwargs) -> threading.Thread:
    t = threading.Thread(target=run, kwargs=kwargs, daemon=True)
    t.start()
    return t
