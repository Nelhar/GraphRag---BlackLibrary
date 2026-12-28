"""Внешняя ASGI-граница одноразовой лаборатории ADR-08, не штатный middleware."""

from http import HTTPStatus
import json
import math
import re
from typing import NamedTuple

import anyio

from common.revocation_lab import release

_REQUEST_LIMIT = 64 * 1024
_RESPONSE_LIMIT = 1024 * 1024
_MESSAGE_LIMIT = 64
_HEADER_LIMIT = 8192
_RECEIVE_SECONDS = 2
_PREPARE_SECONDS = 8
_SEND_SECONDS = 1

_JSON = b"application/json"
_SSE = b"text/event-stream; charset=utf-8"
_SESSION = b"mcp-session-id"
_SESSION_ID = re.compile(rb"[0-9a-f]{12}4[0-9a-f]{3}[89ab][0-9a-f]{15}")
_EVENT = re.compile(rb"(?:event: ?message\n)?data: ?([^\r\n]+)\n\n")
_VERSIONS = ("2024-11-05", "2025-03-26", "2025-06-18", "2025-11-25")
_ROW_FIELDS = {"id", "title", "source_uri", "text"}
# Единственные разрешённые вызовы и их аргументы. Схемы tools/list строятся
# из этого же списка, а не из произвольных полей внутреннего ответа.
_ARGUMENTS = {
    "kb_fetch": ({"ids": "strings"}, {}),
    "kb_search": ({"query": "string"}, {"packs": "optional_strings", "kinds": "optional_strings", "limit": "integer"}),
    "kb_neighbors": ({"id": "string"}, {"depth": "integer", "rels": "optional_strings"}),
    "kb_stats": ({}, {}),
    "kb_ingest_status": ({"batch_id": "string"}, {}),
}
_STRING_ARRAY = {"type": "array", "items": {"type": "string"}}
_SCHEMAS = {
    "string": {"type": "string"},
    "integer": {"type": "integer"},
    "strings": _STRING_ARRAY,
    "optional_strings": {"anyOf": [_STRING_ARRAY, {"type": "null"}]},
}


class _Reject(ValueError):
    pass


def _require(ok):
    if not ok:
        raise _Reject()


def _keys(value, required, optional=()):
    return type(value) is dict and set(required) <= value.keys() <= set(required).union(optional)


def _unique(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs))
    return obj


def _invalid_number(_):
    raise _Reject()


def _json_tree(value, depth=0):
    _require(depth <= 48)
    if type(value) is str:
        value.encode("utf-8")  # Отклонить и суррогаты, записанные как JSON escape.
    elif type(value) is float:
        _require(math.isfinite(value))
    elif type(value) is list:
        for item in value:
            _json_tree(item, depth + 1)
    elif type(value) is dict:
        for key, item in value.items():
            key.encode("utf-8")
            _json_tree(item, depth + 1)


def _load(raw):
    if type(raw) is bytes:
        raw = raw.decode("utf-8")
    value = json.loads(raw, object_pairs_hook=_unique, parse_constant=_invalid_number)
    _json_tree(value)
    return value


def _dump(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))


def _argument(value, kind):
    if kind == "string":
        return type(value) is str
    if kind == "integer":
        return type(value) is int
    if kind == "optional_strings" and value is None:
        return True
    return type(value) is list and all(type(item) is str for item in value)


class _Call(NamedTuple):
    method: str
    rpc_id: int | str | None = None
    tool: str | None = None
    ids: tuple[str, ...] = ()
    protocol: str | None = None


def _call(body, headers):
    if not body:
        return _Call("empty")  # Пусть настоящий Bearer обработает пустое тело; dispatch невозможен.
    obj = _load(body)
    _require(_keys(obj, ("jsonrpc", "method"), ("id", "params")) and obj["jsonrpc"] == "2.0")
    method, params = obj["method"], obj.get("params", {})
    _require(type(method) is str and type(params) is dict)
    if method == "notifications/initialized":
        _require("id" not in obj and not params)
        return _Call(method)
    rpc_id = obj.get("id")
    _require(type(rpc_id) in (str, int))  # bool, null и дробные id недопустимы для MCP.
    if method == "tools/call":
        _require(_keys(params, ("name",), ("arguments",)))
        tool, args = params["name"], params.get("arguments", {})
        _require(type(tool) is str and tool in _ARGUMENTS)
        required, optional = _ARGUMENTS[tool]
        _require(_keys(args, required, optional))
        kinds = required | optional
        _require(all(_argument(value, kinds[key]) for key, value in args.items()))
        return _Call(method, rpc_id, tool, tuple(args.get("ids", ())))
    if method == "initialize":
        _require(_SESSION not in headers and _keys(params, ("protocolVersion", "clientInfo", "capabilities")))
        protocol, info = params["protocolVersion"], params["clientInfo"]
        _require(protocol in _VERSIONS and params["capabilities"] == {})
        _require(_keys(info, ("name", "version")) and all(type(v) is str for v in info.values()))
        return _Call(method, rpc_id, protocol=protocol)
    _require(method in ("tools/list", "ping") and not params)
    return _Call(method, rpc_id)


def _headers(pairs, unique):
    _require(type(pairs) in (list, tuple) and len(pairs) <= _MESSAGE_LIMIT)
    selected, size = {}, 0
    for pair in pairs:
        _require(type(pair) in (list, tuple) and len(pair) == 2)
        name, value = pair
        _require(type(name) is bytes and type(value) is bytes)
        size += len(name) + len(value)
        _require(size <= _HEADER_LIMIT)
        name = name.lower()
        if name in unique:
            _require(name not in selected)
            selected[name] = value
    return selected


async def _read_request(receive):
    body = bytearray()
    for _ in range(_MESSAGE_LIMIT):
        frame = await receive()
        if frame["type"] == "http.disconnect":
            return None
        _require(frame["type"] == "http.request")
        part, more = frame.get("body", b""), frame.get("more_body", False)
        _require(type(part) is bytes and type(more) is bool and len(body) + len(part) <= _REQUEST_LIMIT)
        body.extend(part)
        if not more:
            return bytes(body)
    raise _Reject()


class _Capture:
    def __init__(self):
        self.status = None
        self.headers = {}
        self.body = bytearray()
        self.complete = False
        self.failed = False
        self.messages = 0

    async def send(self, frame):
        try:
            self.messages += 1
            _require(not (self.failed or self.complete) and self.messages <= _MESSAGE_LIMIT)
            if self.status is None:
                _require(_keys(frame, ("type", "status"), ("headers", "trailers")))
                _require(frame["type"] == "http.response.start" and frame.get("trailers", False) is False)
                status = frame["status"]
                _require((type(status) is int or isinstance(status, HTTPStatus)) and status in (200, 202, 401))
                self.headers = _headers(frame.get("headers", ()), (b"content-type", b"www-authenticate", _SESSION))
                self.status = int(status)
            else:
                _require(_keys(frame, ("type",), ("body", "more_body")) and frame["type"] == "http.response.body")
                part, more = frame.get("body", b""), frame.get("more_body", False)
                _require(type(part) is bytes and type(more) is bool and len(self.body) + len(part) <= _RESPONSE_LIMIT)
                self.body.extend(part)
                self.complete = not more
        except Exception:
            # Даже если внутреннее приложение проглотит ошибку send, ответ недействителен.
            self.failed = True
            raise


class _Response(NamedTuple):
    status: int
    body: bytes
    content_type: bytes | None = None
    session: bytes | None = None


_DENIED = _Response(403, b'{"error":"forbidden"}', _JSON)
_UNAUTHORIZED = _Response(401, b'{"error":"unauthorized"}', _JSON)


def _tool_result(call, result):
    _require(_keys(result, ("content",), ("structuredContent", "isError")))
    _require(result.get("isError", False) is False and type(result["content"]) is list)
    rows = []
    for item in result["content"]:
        _require(_keys(item, ("type", "text")) and item["type"] == "text" and type(item["text"]) is str)
        row = _load(item["text"])
        _require(type(row) is dict)
        rows.append(row)
    structured = result.get("structuredContent")
    has_structured = "structuredContent" in result
    if call.tool == "kb_fetch":
        for row in rows:
            _require(_keys(row, _ROW_FIELDS) and all(
                type(value) is str or (key == "source_uri" and value is None)
                for key, value in row.items()
            ))
        ids = {row["id"] for row in rows}
        _require(len(ids) == len(rows) and ids.issubset(call.ids))
        # У kb_fetch обе копии обязательны, в том числе для пустой выборки.
        _require(_keys(structured, ("result",)) and structured["result"] == rows)
    else:
        _require(len(rows) == 1 and (not has_structured or (
            type(structured) is dict and _dump(structured) == _dump(rows[0])
        )))
    # Форматируем проверенные копии из фактического ответа, не из эталона.
    result["content"] = [{"type": "text", "text": _dump(row)} for row in rows]
    return rows if has_structured else None


def _listed_tools(result):
    _require(_keys(result, ("tools",)) and type(result["tools"]) is list)
    names = set()
    for tool in result["tools"]:
        _require(type(tool) is dict and type(tool.get("name")) is str and type(tool.get("inputSchema")) is dict)
        name = tool["name"]
        _require(name not in names)
        names.add(name)
    tools = []
    for name in sorted(names.intersection(_ARGUMENTS)):
        required, optional = _ARGUMENTS[name]
        tools.append({
            "name": name,
            "inputSchema": {"type": "object", "additionalProperties": False, "required": list(required),
                            "properties": {arg: _SCHEMAS[kind] for arg, kind in (required | optional).items()}},
            "annotations": {"readOnlyHint": True, "destructiveHint": False},
        })
    return {"tools": tools}


def _validated(call, capture):
    _require(capture.complete and not capture.failed)
    headers, status = capture.headers, capture.status
    if status == 401:
        _require(headers.get(b"www-authenticate") == b"Bearer")
        return _UNAUTHORIZED, None
    body = bytes(capture.body)
    if call.method == "notifications/initialized":
        _require(status == 202 and not body)
        return _Response(202, b""), None
    _require(call.method != "empty" and status == 200)
    content_type = headers.get(b"content-type", b"").lower().strip()
    if content_type in (b"text/event-stream", _SSE):
        event = _EVENT.fullmatch(body.replace(b"\r\n", b"\n"))
        _require(event is not None)
        body, media = event[1], _SSE
    else:
        _require(content_type in (_JSON, b"application/json; charset=utf-8"))
        media = _JSON
    msg = _load(body)
    _require(_keys(msg, ("jsonrpc", "id", "result")) and msg["jsonrpc"] == "2.0")
    _require(type(msg["id"]) is type(call.rpc_id) and msg["id"] == call.rpc_id)
    result, rows, session = msg["result"], None, None
    if call.tool:
        rows = _tool_result(call, result)
    elif call.method == "initialize":
        _require(type(result) is dict and result.get("protocolVersion") == call.protocol)
        info, caps = result.get("serverInfo"), result.get("capabilities")
        _require(type(info) is dict and info.get("name") == "graphrag" and type(info.get("version")) is str)
        _require(type(caps) is dict and type(caps.get("tools")) is dict)
        session = headers.get(_SESSION)
        _require(session is not None and _SESSION_ID.fullmatch(session) is not None)
        # Версия и возможности именно лабораторного фасада, не метаданные приложения.
        msg["result"] = {"protocolVersion": call.protocol, "serverInfo": {"name": "graphrag", "version": "1"},
                         "capabilities": {"tools": {}}}
    elif call.method == "tools/list":
        msg["result"] = _listed_tools(result)
    else:
        _require(result == {})  # ping
    body = _dump(msg).encode("ascii")
    if media == _SSE:
        body = b"event: message\r\ndata: " + body + b"\r\n\r\n"
    _require(len(body) <= _RESPONSE_LIMIT)
    return _Response(200, body, media, session), rows


def _allowed(call, policy):
    return policy is None or bool(policy and call.tool == "kb_fetch" and call.ids == (policy["id"],))


async def _transmit(send, response):
    status, body, content_type, session = response
    headers = [(b"cache-control", b"no-store"), (b"content-length", str(len(body)).encode("ascii"))]
    if content_type is not None:
        headers.append((b"content-type", content_type))
    if session is not None:
        headers.append((_SESSION, session))
    if status == 401:
        headers.append((b"www-authenticate", b"Bearer"))
    with anyio.fail_after(_SEND_SECONDS):
        await anyio.lowlevel.checkpoint_if_cancelled()
        await send({"type": "http.response.start", "status": status, "headers": headers})
        await anyio.lowlevel.checkpoint_if_cancelled()
        await send({"type": "http.response.body", "body": body, "more_body": False})


def _precheck(path, rid, call):
    with release(path, rid) as policy:
        _require(_allowed(call, policy))


async def _release_response(path, rid, call, rows, send, response):
    def finish():
        # Весь with, включая закрытие SQLite, в том же рабочем потоке.
        with release(path, rid) as policy:
            _require(_allowed(call, policy) and (policy is None or rows == [policy]))
            anyio.from_thread.run(_transmit, send, response)

    error = None

    async def finish_task():
        nonlocal error
        try:
            await anyio.to_thread.run_sync(finish)
        except Exception as exc:
            error = exc

    # При отмене запроса дождаться рабочего потока и закрытия снимка.
    with anyio.fail_after(_PREPARE_SECONDS):
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(finish_task)
    if error is not None:
        raise error


def guard(app, path, rid):
    """Обернуть настоящий лабораторный MCP ASGI, оставив Bearer и Host/Origin внутри."""
    async def guarded(scope, receive, send):
        if scope["type"] == "lifespan":
            await app(scope, receive, send)
            return
        if scope["type"] == "websocket":
            with anyio.fail_after(_SEND_SECONDS):
                await send({"type": "websocket.close", "code": 1008})
            return
        if scope["type"] != "http":
            return

        started = disconnected = claimed = delivered = listening = False

        async def emit(frame):
            nonlocal started
            started = True  # Даже при ошибке первого send нельзя начинать другой ответ.
            await send(frame)

        capture = _Capture()

        async def inner_receive():
            nonlocal claimed, delivered, listening, disconnected
            if not delivered:
                try:
                    _require(not (claimed or capture.failed))
                    claimed = True
                    # Bearer при отказе не читает тело. Проверяем политику до
                    # dispatch, не удерживая снимок во время обращения к данным.
                    if call.tool:
                        await anyio.to_thread.run_sync(_precheck, path, rid, call)
                    _require(not capture.failed)
                except BaseException:
                    # Повторный/параллельный receive и перехваченный отказ
                    # не должны открыть тело запроса или выпуск ответа.
                    capture.failed = True
                    raise
                delivered = True
                return {"type": "http.request", "body": body, "more_body": False}
            if listening:
                await anyio.sleep_forever()
            listening = True
            try:
                frame = await receive()
                _require(frame["type"] == "http.disconnect")
            except Exception:
                capture.failed = True
                raise
            disconnected = True
            return {"type": "http.disconnect"}

        try:
            _require(scope.get("method") == "POST" and scope.get("path") == "/mcp"
                     and scope.get("raw_path") in (None, b"/mcp") and not scope.get("root_path")
                     and not scope.get("query_string"))
            headers = _headers(scope.get("headers", ()), (
                b"authorization", b"host", b"origin", b"content-type", b"content-length", b"accept",
                b"last-event-id", _SESSION, b"mcp-protocol-version",
            ))
            _require(b"last-event-id" not in headers)
            with anyio.fail_after(_RECEIVE_SECONDS):
                body = await _read_request(receive)
            if body is None:
                return
            call = _call(body, headers)
            with anyio.fail_after(_PREPARE_SECONDS):
                await app(scope, inner_receive, capture.send)
                if disconnected:
                    return
                _require(delivered or capture.status == 401)
                response, rows = _validated(call, capture)
            if call.tool and response.status == 200:
                await _release_response(path, rid, call, rows, emit, response)
                return
        except Exception:
            if started:
                raise
            if disconnected:
                return
            response = _DENIED
        await _transmit(emit, response)

    return guarded
