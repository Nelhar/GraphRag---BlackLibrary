"""Общая граница H22 для событий чтения в Kafka (I22)."""

import re
from datetime import datetime
from threading import TIMEOUT_MAX

from common.hybrid_read_lab import _decode
from common.read_port_lab import validate_mcp_query

REPLY_TOPIC = "graphrag.reply.v1"
QUERY_METADATA = frozenset({"v", "correlation_id", "ts", "reply_to", "deadline_ms"})
_MAX_DEADLINE_MS = int(TIMEOUT_MAX * 1_000)
_CORRELATION_ID = re.compile(r"[0-9a-f]{32}")  # Orchestrator: uuid4().hex.
_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z")


def validate_reply_topic(value: str) -> None:
    if type(value) is not str or value != REPLY_TOPIC:
        raise ValueError("Недопустимый адрес ответа")


def validate_deadline(value: int) -> None:
    if type(value) is not int or not 0 < value <= _MAX_DEADLINE_MS:
        raise ValueError("Недопустимый срок запроса")


def validate_metadata(event: dict) -> None:
    if not QUERY_METADATA <= event.keys() or type(event["v"]) is not int or event["v"] != 1:
        raise ValueError("Неверные метаданные запроса")
    cid, ts = event["correlation_id"], event["ts"]
    if type(cid) is not str or not _CORRELATION_ID.fullmatch(cid):
        raise ValueError("Недопустимый идентификатор корреляции")
    if type(ts) is not str or not _TIMESTAMP.fullmatch(ts):
        raise ValueError("Недопустимая метка времени")
    datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ")  # Проверка календаря, не возраста события.
    validate_reply_topic(event["reply_to"])
    validate_deadline(event["deadline_ms"])


def decode_request(raw: bytes, *, backend: str, dimension: int) -> dict:
    event = _decode(raw)
    if type(event) is not dict or "backend" in event or "op" not in event:
        raise ValueError("Неверный формат события чтения")
    validate_metadata(event)
    # Ветвь задана воркером. Остальные внешние поля (в частности role)
    # попадут в строгую проверку набора аргументов ReadPort и будут отклонены.
    args = {key: value for key, value in event.items() if key != "op" and key not in QUERY_METADATA}
    fields = validate_mcp_query(event["op"], {**args, "backend": backend}, dimension=dimension)
    del fields["backend"]
    return {**{key: event[key] for key in QUERY_METADATA}, "op": event["op"], **fields}