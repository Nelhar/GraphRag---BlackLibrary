"""Лабораторный адаптер H22-03 для fetch, не штатная конфигурация MCP."""

from common.isolated_query import QUERY_METADATA, validate_deadline, validate_metadata, validate_reply_topic
from common.read_port_lab import validate_fetch_ids

_BACKENDS = ("neo4j", "clickhouse")
_DIRECT_KEYS = {"op", "ids"}
_QUEUED_KEYS = _DIRECT_KEYS | QUERY_METADATA


def _keys(value: dict, expected: set[str]) -> None:
    if type(value) is not dict or any(type(key) is not str for key in value) or value.keys() != expected:
        raise ValueError("Неверный набор полей fetch")


def _fetch_ids(op: str, ids: list) -> list[str]:
    if type(op) is not str or op != "fetch":
        raise ValueError("Адаптер поддерживает только fetch")
    return validate_fetch_ids(ids)


def branch(reader, backend: str, event: dict, *, reply_topic: str | None = None) -> list[dict]:
    """Проверить событие и вызвать именованное чтение с назначенной ветвью."""
    if type(backend) is not str or backend not in _BACKENDS:
        raise ValueError("Недопустимая проекция fetch")
    _keys(event, _DIRECT_KEYS if reply_topic is None else _QUEUED_KEYS)
    if reply_topic is not None:
        validate_reply_topic(reply_topic)
        validate_metadata(event)
    ids = _fetch_ids(event["op"], event["ids"])
    rows = reader.call("fetch", {"backend": backend, "ids": ids})
    if type(rows) is not list:
        raise RuntimeError("Проекция fetch не вернула список")
    return rows


class HybridFetch:
    def __init__(self, orch):
        # Подключается до первого запроса к выделенному Orchestrator лаборатории.
        orch._strict_lab_fetch = True
        self._orch = orch

    def query(self, *, op: str, **fields) -> dict:
        _keys(fields, {"ids"})
        ids = _fetch_ids(op, fields["ids"])
        validate_reply_topic(self._orch.reply_topic)
        validate_deadline(self._orch.query_timeout_ms)
        result = self._orch.query(op="fetch", ids=ids)
        if type(result) is not dict or type(result.get("items")) is not list:
            raise RuntimeError("Некорректный результат fetch")
        degraded = result.get("degraded")
        # Реальный Orchestrator ставит только ["kafka"] при отказе пробы до
        # отправки в auto. Это не потеря проекции. Любой иной сбой закрывает
        # выдачу до merge_fetch, без второй попытки по другому маршруту.
        if type(degraded) is not list or (
            degraded != [] and not (self._orch.read_mode == "auto" and degraded == ["kafka"])
        ):
            raise RuntimeError("Неполный результат fetch")
        return result
