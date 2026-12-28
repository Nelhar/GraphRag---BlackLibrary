"""H22-04: лабораторный владелец L1, без подключения к штатному запуску."""

import ast
import time
import uuid
from contextlib import ExitStack
from multiprocessing.connection import wait

from approval import approve_pending_v1
from common.hybrid_read_lab import _check_json, _decode, _encode
from l1 import L1Store

_FRAME_MAX = 65_536
_ROLE_BY_OP = {"submit": "requester", "approve": "operator", "reject": "operator", "summary": "diagnostics"}
_DRAFT_STRINGS = {"op_id", "generation", "correlation_id", "ts", "batch_id"}
_DRAFT_FIELDS = _DRAFT_STRINGS | {"v", "agent", "op", "source"}


def _check_preview(description: str, key: str) -> None:
    # kb_forget передаёт строку с repr словаря. Разбираем только плоскую
    # форму предпросмотра, не исполняя выражения и не теряя повторные ключи.
    prefix = f"УДАЛЕНИЕ source {key}: "
    if not description.startswith(prefix):
        raise ValueError
    suffix = description[len(prefix):]
    try:
        body = ast.parse(suffix, mode="eval").body
    except SyntaxError:
        raise ValueError from None
    if not isinstance(body, ast.Dict):
        raise ValueError
    preview = {}
    for name, value in zip(body.keys, body.values, strict=True):
        if not isinstance(name, ast.Constant) or type(name.value) is not str or name.value in preview:
            raise ValueError
        if isinstance(value, ast.Constant) and type(value.value) in (str, bool, int):
            preview[name.value] = value.value
        elif isinstance(value, ast.List) and all(
            isinstance(item, ast.Constant) and type(item.value) is str for item in value.elts
        ):
            preview[name.value] = [item.value for item in value.elts]
        else:
            raise ValueError
    _check_json(preview)
    if preview.get("found") is not True or suffix != repr(preview):
        raise ValueError
    if preview.keys() == {"found", "source_id", "detail"}:  # Синтетический драйвер.
        valid = preview["source_id"] == key and type(preview["detail"]) is str
    else:  # Форма штатного preview_source_deletion.
        valid = (preview.keys() == {"found", "title", "chunks", "mentioned_entities"}
                 and type(preview["title"]) is str and type(preview["chunks"]) is int
                 and preview["chunks"] >= 0 and type(preview["mentioned_entities"]) is list)
    if not valid:
        raise ValueError


def _submit(store, author, args):
    if args.keys() != {"key", "event", "preview"}:
        raise ValueError
    key, event, preview = args["key"], args["event"], args["preview"]
    if (type(key) is not str or not key.strip() or type(preview) is not str
            or type(event) is not dict or event.keys() != _DRAFT_FIELDS
            or type(event["v"]) is not int or event["v"] != 1
            or event["agent"] != author or event["op"] != "delete"
            or event["source"] != {"source_id": key}
            or any(type(event[name]) is not str or not event[name].strip() for name in _DRAFT_STRINGS)
            or event["correlation_id"] != event["op_id"]):
        raise ValueError
    _check_preview(preview, key)
    # Владелец не может удостоверить детали просмотра из канала. Сохраняем
    # только однозначное описание из того же ключа, который пойдёт на подпись.
    return store.pending_add(author, "kb_forget", key, event, None, f"УДАЛЕНИЕ source {key!r}")


def _new_ids():
    return uuid.uuid4().hex, uuid.uuid4().hex


def _now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _call(store, author, publish, op, args):
    if op == "submit":
        return _submit(store, author, args)
    if op == "summary":
        if args:
            raise ValueError
        # pending_list/pending_get меняют статус просроченных заявок.
        count, = store._conn.execute("SELECT count(*) FROM pending_writes WHERE status = 'pending'").fetchone()
        return {"pending": count}
    if args.keys() != {"pid"} or type(args["pid"]) is not int or not 0 < args["pid"] < 2**63:
        raise ValueError
    pid = args["pid"]
    if op == "reject":
        return bool(store.pending_decide(pid, "rejected"))
    return approve_pending_v1(store, pid, publish, _new_ids, _now)


def _error(code):
    return _encode({"ok": False, "error": code}, _FRAME_MAX)


def _dispatch(store, author, publish, role, raw):
    try:
        request = _decode(raw)
        if type(request) is not dict or request.keys() != {"op", "args"}:
            raise ValueError
        op, args = request["op"], request["args"]
        if type(op) is not str or op not in _ROLE_BY_OP or type(args) is not dict:
            raise ValueError
        if _ROLE_BY_OP[op] != role:
            return _error("forbidden")
        result = _call(store, author, publish, op, args)
        return _encode({"ok": True, "result": result}, _FRAME_MAX)
    except (ValueError, LookupError, RecursionError):
        return _error("invalid")
    except Exception:
        return _error("unavailable")


def serve_queue(path, requester, operator, diagnostics, *, author, publish):
    """Владеть временной L1 до EOF всех каналов; wiring задаёт испытатель.

    Только доверенный адаптер заявителя выполняет штатный просмотр и подтверждение.
    publish имитирует ACK: нормальный возврат означает подтверждённую отправку.
    """
    endpoints = (requester, operator, diagnostics)
    if len({conn.fileno() for conn in endpoints}) != 3 or not all(
        conn.readable and conn.writable for conn in endpoints
    ):
        raise ValueError("Требуются три отдельных двусторонних канала")
    if type(author) is not str or not author.strip():
        raise ValueError("Не настроен автор заявок")
    author.encode("utf-8")
    channels = dict(zip(endpoints, ("requester", "operator", "diagnostics"), strict=True))
    with ExitStack() as stack:
        for conn in endpoints:
            stack.callback(conn.close)
        store = L1Store(str(path), 4)
        stack.callback(store._conn.close)
        while channels:
            for conn in wait(channels):
                try:
                    # Один контрольный байт даёт Windows завершить отправку
                    # пограничного кадра до ответа. Больший кадр не дочитываем.
                    raw = conn.recv_bytes(_FRAME_MAX + 1)
                    if len(raw) > _FRAME_MAX:
                        conn.send_bytes(_error("invalid"))
                    else:
                        conn.send_bytes(_dispatch(store, author, publish, channels[conn], raw))
                        continue
                except (EOFError, OSError):
                    pass
                del channels[conn]
                conn.close()
