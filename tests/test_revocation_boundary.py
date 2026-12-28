"""ADR-08 / OBS-04 R22-03, R22-06 and R22-10 at the outer ASGI boundary."""

import json
import socket
import sqlite3
import threading

import anyio
import pytest

from revocation_helpers import B, C, TOKEN, WAIT, _portal_options, revocation_mcp  # noqa: F401


RPC_ID = 42
SECRET = "lab-uncertified-copy"
REGISTRY_ERRORS = (ValueError, RuntimeError, OSError, sqlite3.Error)
SSE = b"text/event-stream"
JSON = b"application/json"
FETCH_COPY_FIELDS = ("content", "structuredContent", "structuredContent.result")


def _json(value):
    return json.dumps(value, separators=(",", ":")).encode()


def _fetch(*rows):
    return _json(dict(jsonrpc="2.0", id=RPC_ID, method="tools/call",
                      params=dict(name="kb_fetch", arguments=dict(ids=[row["id"] for row in rows]))))


def _envelope(*rows):
    return dict(jsonrpc="2.0", id=RPC_ID, result=dict(
        content=[dict(type="text", text=_json(row).decode()) for row in rows],
        structuredContent={"result": list(rows)}, isError=False,
    ))


def _sse(message):
    return b"event: message\r\ndata: " + message + b"\r\n\r\n"


def _parse(value):
    def unique(pairs):
        obj = dict(pairs)
        assert len(obj) == len(pairs), "duplicate JSON key crossed the boundary"
        return obj

    return json.loads(value, object_pairs_hook=unique)


def _exact_result(status, media_type, body, *rows, rpc_id=RPC_ID):
    assert status == 200
    media_type = media_type.split(b";", 1)[0].strip().lower()
    if media_type == SSE:
        (data,) = [line[6:] for line in body.splitlines() if line.startswith(b"data: ")]
    else:
        assert media_type == JSON
        data = body
    envelope = _parse(data)
    assert envelope["jsonrpc"] == "2.0" and "error" not in envelope
    assert type(envelope["id"]) is type(rpc_id) and envelope["id"] == rpc_id
    result = envelope["result"]
    assert not result.get("isError", False)
    assert isinstance(result["content"], list)
    assert all(content["type"] == "text" for content in result["content"])
    assert [_parse(content["text"]) for content in result["content"]] == list(rows)
    assert result["structuredContent"] == {"result": list(rows)}


def _wire(frames):
    (start,) = [frame for frame in frames if frame["type"] == "http.response.start"]
    bodies = [frame for frame in frames if frame["type"] == "http.response.body"]
    assert frames[0] == start and bodies and not bodies[-1].get("more_body", False)
    return start["status"], start.get("headers", []), b"".join(frame.get("body", b"") for frame in bodies)


def _no_markers(headers, body, markers):
    wire = body + b"\n" + b"\n".join(key + b": " + value for key, value in headers)
    assert not [marker for marker in markers if marker.encode() in wire], "lab markers crossed the boundary"


def _denied(frames, registry):
    status, headers, body = _wire(frames)
    path, rid = registry
    assert status == 403, f"HTTP {status}; expected a neutral refusal; C in body: {C['text'].encode() in body}"
    _no_markers(headers, body, (*B.values(), *C.values(), SECRET, TOKEN, path.name, str(rid)))


def _read(frames, *rows, expected_media_type=None):
    status, headers, body = _wire(frames)
    (media_type,) = [value for key, value in headers if key.lower() == b"content-type"]
    if expected_media_type is not None:
        assert media_type.split(b";", 1)[0].strip().lower() == expected_media_type
    _exact_result(status, media_type, body, *rows)


def _responder(body, *, media_type=SSE, extra_headers=(), held=None, resume=None):
    content_type = SSE + b"; charset=utf-8" if media_type == SSE else media_type

    async def app(scope, receive, send):
        await receive()
        await send(dict(type="http.response.start", status=200,
                        headers=[(b"content-type", content_type), *extra_headers]))
        if held is not None:
            # The serialized result and its start frame already exist INSIDE the guard.
            held.set()
            await resume.wait()
        for chunk in (body,) if isinstance(body, bytes) else body:
            await send(dict(type="http.response.body", body=chunk, more_body=True))
        await send(dict(type="http.response.body", body=b"", more_body=False))

    return app


async def _exchange(app, request, frames, *, path="/mcp", outer_body=None):
    scope = dict(type="http", asgi={"version": "3.0", "spec_version": "2.4"}, http_version="1.1",
                 method="POST", scheme="http", path=path, raw_path=path.encode(), root_path="",
                 query_string=b"", client=("127.0.0.1", 12345), server=("localhost", 8765), headers=[
                     (b"host", b"localhost:8765"), (b"authorization", f"Bearer {TOKEN}".encode()),
                     (b"content-type", b"application/json"), (b"content-length", str(len(request)).encode()),
                     (b"accept", b"application/json, text/event-stream"),
                     (b"mcp-protocol-version", b"2025-06-18"), (b"mcp-session-id", b"synthetic-session"),
                 ])
    delivered = False

    async def receive():
        nonlocal delivered
        if delivered:
            await anyio.sleep_forever()  # No disconnect while the request is in flight.
        delivered = True
        return dict(type="http.request", body=request, more_body=False)

    async def send(frame):
        frames.append(frame.copy())
        if outer_body is not None and frame["type"] == "http.response.body" and frame.get("body"):
            await outer_body(frame["body"])

    with anyio.fail_after(WAIT):
        await app(scope, receive, send)


def _run(async_fn):
    # The socket-free Windows Proactor is meant for a portal thread, where
    # asyncio does not set a signal wakeup fd on its absent TCP self-pipe.
    with anyio.from_thread.start_blocking_portal(backend_options=_portal_options()) as portal:
        portal.call(async_fn)


@pytest.fixture
def registry(tmp_path, monkeypatch):
    from common.revocation_lab import create

    def no_network(*args, **kwargs):
        pytest.fail("unexpected network access in the ASGI boundary test")

    for operation in ("bind", "connect", "connect_ex", "sendto"):
        monkeypatch.setattr(socket.socket, operation, no_network)
    monkeypatch.setattr(socket, "getaddrinfo", no_network)
    path = tmp_path / "boundary.sqlite3"
    return path, create(path, independent=C.copy())


def _protect(registry, body, **kwargs):
    from revocation_lab import guard

    return guard(_responder(body, **kwargs), *registry)


async def _call(registry, *rows, body=None, path="/mcp", request=None, extra_headers=(), media_type=SSE):
    frames = []
    if body is None:
        body = _json(_envelope(*rows))
        if media_type == SSE:
            body = _sse(body)
    await _exchange(_protect(registry, body, extra_headers=extra_headers, media_type=media_type),
                    request if request is not None else _fetch(*rows), frames, path=path)
    return frames


def _revoke(registry):
    from common.revocation_lab import revoke

    revoke(*registry, B["id"])


def test_exact_c_crosses_the_boundary_after_b_revocation(registry):
    async def scenario():
        _read(await _call(registry, B), B)
        _read(await _call(registry, C), C)
        _revoke(registry)
        _read(await _call(registry, C), C)

    _run(scenario)


@pytest.fixture(params=(SSE, JSON), ids=("sse", "json"))
def fetch_media_type(request):
    return request.param


def _fetch_without_copy(missing):
    message = _envelope(C)
    result = message["result"]
    if missing == "structuredContent.result":
        del result["structuredContent"]["result"]
    else:
        del result[missing]
    return message


async def _fetch_c_response(registry, media_type, message):
    body = _json(message)
    if media_type == SSE:
        body = _sse(body)
    return await _call(registry, C, body=body, media_type=media_type)


@pytest.mark.parametrize("missing", FETCH_COPY_FIELDS)
def test_fetch_requires_both_actual_copies_before_revocation(registry, fetch_media_type, missing):
    async def scenario():
        frames = await _fetch_c_response(registry, fetch_media_type, _fetch_without_copy(missing))
        _denied(frames, registry)

    _run(scenario)


def test_fetch_accepts_matching_copies_before_revocation(registry, fetch_media_type):
    async def scenario():
        frames = await _call(registry, C, media_type=fetch_media_type)
        _read(frames, C, expected_media_type=fetch_media_type)

    _run(scenario)


def test_fetch_accepts_two_empty_copies_for_nonempty_request_before_revocation(registry, fetch_media_type):
    async def scenario():
        frames = await _call(registry, request=_fetch(C), media_type=fetch_media_type)
        _read(frames, expected_media_type=fetch_media_type)

    _run(scenario)


@pytest.mark.parametrize("case", (*FETCH_COPY_FIELDS, "empty", "different-row"))
def test_fetch_cannot_substitute_reference_for_actual_response_after_revocation(registry, fetch_media_type, case):
    async def scenario():
        _revoke(registry)
        _read(await _call(registry, C, media_type=fetch_media_type), C, expected_media_type=fetch_media_type)
        if case == "empty":
            message = _envelope()
        elif case == "different-row":
            message = _envelope(dict(C, text=SECRET))
        else:
            message = _fetch_without_copy(case)
        _denied(await _fetch_c_response(registry, fetch_media_type, message), registry)

    _run(scenario)


def _response_case(case):
    message = _envelope(C)
    result = message["result"]
    alternate = dict(C, text=SECRET)
    if case == "text-differs":
        result["content"][0]["text"] = _json(alternate).decode()
    elif case == "structured-differs":
        result["structuredContent"]["result"] = [alternate]
    elif case == "extra-row":
        extra = dict(alternate, id="extra-synthetic-id")
        message = _envelope(C, extra)
    elif case == "missing-text-copy":
        del result["content"]
    elif case == "missing-structured-copy":
        del result["structuredContent"]
    elif case == "tool-error":
        result["isError"] = True
    elif case == "rpc-error":
        del message["result"]
        message["error"] = dict(code=-32603, message=SECRET)
    elif case == "mixed-b-and-c":
        message = _envelope(C, B)
    elif case == "mixed-content":
        result["content"].append(dict(type="resource", resource=dict(uri=B["source_uri"], text=B["text"])))
    elif case == "second-event":
        return _sse(_json(message)), _sse(_json(_envelope(B)))
    elif case == "wrong-id":
        message["id"] = str(RPC_ID)
    elif case == "duplicate-envelope-key":
        # Ordinary json.loads sees only the valid last result.
        return _sse(b'{"result":' + _json(_envelope(B)["result"]) + b"," + _json(message)[1:])
    elif case == "duplicate-structured-key":
        encoded = _json(message)
        row = _json(C)
        assert encoded.count(row) == 1
        return _sse(encoded.replace(row, b'{"text":' + _json(SECRET) + b"," + row[1:]))
    elif case == "duplicate-text-key":
        result["content"][0]["text"] = '{"text":' + _json(SECRET).decode() + "," + _json(C)[1:].decode()
    else:
        raise AssertionError(case)
    return _sse(_json(message))


@pytest.mark.parametrize("case", [
    "text-differs", "structured-differs", "extra-row", "missing-text-copy", "missing-structured-copy",
    "tool-error", "rpc-error", "mixed-b-and-c", "mixed-content", "second-event", "wrong-id",
    "duplicate-envelope-key", "duplicate-structured-key", "duplicate-text-key",
])
def test_ambiguous_mcp_response_fails_closed(registry, case):
    async def scenario():
        _revoke(registry)
        _read(await _call(registry, C), C)
        _denied(await _call(registry, C, body=_response_case(case)), registry)

    _run(scenario)


@pytest.mark.parametrize("header", [
    (b"x-lab-b-id", b"synthetic"),
    (b"x-lab-debug", B["text"].encode()),
    (b"mcp-session-id", ("echo-" + B["id"]).encode()),
], ids=["header-name", "header-value", "session-header"])
def test_cannot_smuggle_b_in_headers_beside_exact_c(registry, header):
    async def scenario():
        _revoke(registry)
        _read(await _call(registry, C), C)
        frames = await _call(registry, C, extra_headers=[header])
        status, headers, body = _wire(frames)
        if status == 403:
            _denied(frames, registry)
        else:
            _no_markers(headers, body, B.values())
            _read(frames, C)

    _run(scenario)


@pytest.mark.parametrize("request_body", [
    _fetch(C, B),
    b"[" + _fetch(C) + b"," + _fetch(B) + b"]",
    _fetch(C).replace(b'"ids":', b'"ids":' + _json([B["id"]]) + b',"ids":'),
], ids=["mixed-ids", "batch", "duplicate-request-key"])
def test_ambiguous_request_cannot_authorize_even_exact_c(registry, request_body):
    async def scenario():
        _revoke(registry)
        _read(await _call(registry, C), C)
        _denied(await _call(registry, C, request=request_body), registry)

    _run(scenario)


@pytest.mark.parametrize("path", ["/mcp/", "/mcp/subpath", "/outside/mcp", "/mcp-shadow"])
def test_non_mcp_post_path_cannot_bypass_boundary(registry, path):
    async def scenario():
        _revoke(registry)
        _read(await _call(registry, C), C)
        _denied(await _call(registry, C, path=path), registry)

    _run(scenario)


async def _wait(event):
    with anyio.fail_after(WAIT):
        await event.wait()


def test_revoke_first_prevents_even_prepared_response_headers(registry):
    async def scenario():
        _read(await _call(registry, B), B)
        held, resume = anyio.Event(), anyio.Event()
        frames = []
        body = _sse(_json(_envelope(B)))
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(_exchange, _protect(registry, body, held=held, resume=resume), _fetch(B), frames)
            try:
                await _wait(held)
                before_revoke = tuple(frames)
                # Successful operator acknowledgement while the serialized B is still held.
                with anyio.fail_after(WAIT):
                    await anyio.to_thread.run_sync(_revoke, registry, abandon_on_cancel=True)
            finally:
                resume.set()
        _read(await _call(registry, C), C)
        status, _, delivered = _wire(frames)
        assert not before_revoke, (
            "outer send saw response frames before the final release check; "
            f"final status={status}, B escaped={B['text'].encode() in delivered}"
        )
        _denied(frames, registry)

    _run(scenario)


def test_send_first_cannot_acknowledge_revoke_until_outer_body_send_returns(registry):
    async def scenario():
        _read(await _call(registry, B), B)
        entered, resume = anyio.Event(), anyio.Event()
        attempted, finished, returning = threading.Event(), threading.Event(), threading.Event()
        outcomes = []
        frames = []

        async def hold_outer_body(_body):
            if not entered.is_set():
                entered.set()
                await resume.wait()
                returning.set()  # The last action before returning to guard.

        def operator():
            attempted.set()
            try:
                _revoke(registry)
            except REGISTRY_ERRORS as exc:
                outcomes.append(exc)
            else:
                outcomes.append(returning.is_set())
            finally:
                finished.set()

        async def request():
            app = _protect(registry, _sse(_json(_envelope(B))))
            await _exchange(app, _fetch(B), frames, outer_body=hold_outer_body)

        async def revoke():
            with anyio.fail_after(WAIT):
                await anyio.to_thread.run_sync(operator, abandon_on_cancel=True)

        async with anyio.create_task_group() as tasks:
            tasks.start_soon(request)
            try:
                await _wait(entered)
                tasks.start_soon(revoke)
                assert await anyio.to_thread.run_sync(attempted.wait, WAIT), "operator did not attempt revocation"
                # Bounded observation with the send suspended, not a sleep in the release path.
                await anyio.to_thread.run_sync(finished.wait, 0.5)
            finally:
                resume.set()
        _read(frames, B)
        (outcome,) = outcomes
        if isinstance(outcome, REGISTRY_ERRORS):
            # A fail-closed contention error is allowed; an explicit retry must work now.
            _revoke(registry)
        _read(await _call(registry, C), C)
        assert outcome is not False, "operator acknowledged revocation before outer body send returned"
        _denied(await _call(registry, B), registry)

    _run(scenario)


def test_registry_loss_after_preparation_does_not_release_or_recreate(registry):
    async def scenario():
        path, _ = registry
        offline = path.with_suffix(".offline")
        _read(await _call(registry, B), B)
        _revoke(registry)
        _read(await _call(registry, C), C)
        held, resume = anyio.Event(), anyio.Event()
        frames = []
        body = _sse(_json(_envelope(C)))
        app = _protect(registry, body, held=held, resume=resume)
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(_exchange, app, _fetch(C), frames)
            try:
                await _wait(held)
                path.rename(offline)
            finally:
                resume.set()
        # A fresh adapter must fail closed for both IDs without creating an empty store.
        still_offline = [await _call(registry, row) for row in (B, C)]
        assert not path.exists(), "unavailable registry was recreated"
        for reply in (frames, *still_offline):
            _denied(reply, registry)
        # Explicitly reconnect to the SAME registry, never an empty replacement.
        offline.rename(path)
        _read(await _call(registry, C), C)
        _denied(await _call(registry, B), registry)

    _run(scenario)


def test_real_mcp_sends_both_exact_c_copies_after_revocation(revocation_mcp):
    lab = revocation_mcp

    def assert_fetch(client, row):
        start = len(lab.backend.calls)
        response = client.fetch(row["id"])
        _exact_result(response.status_code, response.headers["content-type"].encode(),
                      response.content, row, rpc_id=client.rpc_id)
        lab.assert_fetch_path(start, row["id"])

    with lab.client() as client:
        for row in (B, C):
            assert_fetch(client, row)
        lab.revoke(B["id"])
        assert_fetch(client, C)
