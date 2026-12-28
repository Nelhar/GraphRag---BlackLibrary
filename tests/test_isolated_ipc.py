"""I22: named local RPC, using in-memory socket doubles only."""

import inspect
import json
import os
import re
import socket
import struct
import sys
import traceback
from collections import deque
from unittest.mock import Mock

import pytest


CHANNELS = {
    "read-mcp": 12001,
    "state": 12001,
    "editor": 12001,
    "admin": 12001,
    "read-enrich": 12002,
    "operator": 12003,
    "diagnostics": 12004,
}
LIMIT = 1_048_576  # Bytes before LF, for either direction.
TIMEOUT = 0.75
DETAIL = "synthetic-detail-not-for-the-peer"
OP = "probe"
ARGS = {"mark": "синтетика"}
OK = b'{"ok":true,"result":null}\n'


def _frame(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8") + b"\n"


def _request(args=ARGS, op=OP):
    return _frame({"v": 1, "op": op, "args": args})


def _reply(result):
    return _frame({"ok": True, "result": result})


def _error(code):
    return {"ok": False, "error": code}


def _creds(uid, *, pid=321, gid=99):
    return struct.pack("3i", pid, uid, gid)


class Wire:
    """One endpoint: short writes, fragmented reads and independently scripted EOF."""

    def __init__(self, inbound=b"", *, creds=None, read_error=None, connect_error=None,
                 write_error=None, on_read=None):
        self.creds = creds
        self.read_error = read_error
        self.connect_error = connect_error
        self.write_error = write_error
        self.on_read = on_read
        self.events = []
        self.timeouts = []
        self.outbound = bytearray()
        self.addresses = []
        self.write_eof = False
        self.closed = False
        self._feed(inbound)

    def _feed(self, data):
        # Split the first multibyte character, and deliver the final byte alone.
        utf8_cut = next((i + 1 for i, b in enumerate(data) if b >= 128), 0)
        cuts = sorted({0, 1, 13, utf8_cut, len(data) - 1, len(data)})
        self.inbound = deque(data[a:b] for a, b in zip(cuts, cuts[1:]) if 0 <= a < b <= len(data))

    def settimeout(self, value):
        self.timeouts.append(value)

    def gettimeout(self):
        return self.timeouts[-1] if self.timeouts else None

    def getsockopt(self, level, option, size):
        assert (level, option, size) == (socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
        self.events.append("peercred")
        if isinstance(self.creds, Exception):
            raise self.creds
        return self.creds

    def connect(self, address):
        self.addresses.append(address)
        if self.connect_error is not None:
            raise self.connect_error

    def recv(self, size, flags=0):
        assert not self.closed and size > 0 and flags == 0
        self.events.append("recv")
        if self.on_read is not None:
            on_read, self.on_read = self.on_read, None
            self._feed(on_read())
        if self.inbound:
            chunk = self.inbound.popleft()
            if len(chunk) > size:
                self.inbound.appendleft(chunk[size:])
            return chunk[:size]
        if self.read_error is not None:
            raise self.read_error
        self.events.append("eof")
        return b""

    def send(self, data, flags=0):
        assert not self.closed and not self.write_eof and flags == 0
        if self.write_error is not None:
            raise self.write_error
        piece = data[:7 if not self.outbound else 8192]
        self.outbound.extend(piece)
        return len(piece)

    def sendall(self, data, flags=0):
        remaining = memoryview(data)
        while remaining:
            remaining = remaining[self.send(remaining, flags):]

    def shutdown(self, direction):
        self.events.append(("shutdown", direction))
        if direction in (socket.SHUT_WR, socket.SHUT_RDWR):
            self.write_eof = True

    def close(self):
        self.closed = self.write_eof = True

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()


@pytest.fixture(scope="module")
def mocked_ipc():
    """Patch before importing, including implementations that import socket by name."""
    sockets = []
    pending = deque()

    def make_socket(family=-1, type=-1, proto=0, fileno=None):
        sockets.append((family, type))
        assert (family, type) == (socket.AF_UNIX, socket.SOCK_STREAM)
        assert fileno is None and pending, "unexpected connection or retry"
        return pending.popleft()

    def no_socket(*_args, **_kwargs):
        pytest.fail("I22 must not use a real socket or a network connector")

    with pytest.MonkeyPatch.context() as patch:
        if not hasattr(socket, "AF_UNIX"):
            patch.setattr(socket, "AF_UNIX", 1, raising=False)
        if not hasattr(socket, "SO_PEERCRED"):
            patch.setattr(socket, "SO_PEERCRED", 17, raising=False)
        patch.setattr(socket, "socket", make_socket)
        patch.setattr(socket, "socketpair", no_socket)
        patch.setattr(socket, "create_connection", no_socket)
        import common

        # Also isolate this test from an earlier import during full-suite collection.
        name = "common.isolated_ipc"
        previous_module = sys.modules.pop(name, None)
        previous_attr = vars(common).pop("isolated_ipc", None)
        try:
            from common import isolated_ipc

            yield isolated_ipc, sockets, pending
        finally:
            sys.modules.pop(name, None)
            vars(common).pop("isolated_ipc", None)
            if previous_module is not None:
                sys.modules[name] = previous_module
            if previous_attr is not None:
                common.isolated_ipc = previous_attr


@pytest.fixture
def ipc(mocked_ipc):
    module, sockets, pending = mocked_ipc
    sockets.clear()
    pending.clear()
    return module


@pytest.fixture
def client(ipc, mocked_ipc):
    _, sockets, pending = mocked_ipc

    def make(wire, channel="read-mcp"):
        pending.append(wire)
        return ipc.Client(channel, timeout=TIMEOUT)

    yield make
    assert len(sockets) <= 1, "a call must not open another socket"


def _handled(ipc, wire, dispatch, channel="read-mcp"):
    ipc.handle(wire, channel=channel, dispatch=dispatch, timeout=TIMEOUT)


def _assert_frame(raw, expected):
    raw = bytes(raw)
    assert raw.count(b"\n") == 1 and raw.endswith(b"\n")

    def unique(pairs):
        fields = dict(pairs)
        assert len(fields) == len(pairs)
        return fields

    text = raw[:-1].decode("utf-8")
    parsed = json.loads(text, object_pairs_hook=unique)
    # Keep JSON's type distinctions (True != 1), with independent key order/escaping.
    assert json.dumps(parsed, sort_keys=True) == json.dumps(expected, sort_keys=True)
    outside_strings = re.sub(r'"(?:[^"\\]|\\.)*"', '""', text)
    assert not re.search(r"[ \r\t]", outside_strings)


def _assert_reply(wire, expected):
    assert len(wire.outbound) <= LIMIT + 1
    _assert_frame(wire.outbound, expected)
    assert wire.write_eof


def _assert_bounded(wire):
    assert any(value is not None and 0 < value <= TIMEOUT for value in wire.timeouts)


def test_serve_entry_point_without_starting_listener(ipc):
    inspect.signature(ipc.serve).bind(tuple(CHANNELS), Mock())


@pytest.mark.parametrize("channel,uid", CHANNELS.items(), ids=list(CHANNELS))
def test_round_trip_uses_listener_channel_and_finishes_both_frames(ipc, client, channel, uid):
    server = Wire(creds=_creds(uid))

    def echo(_channel, _op, args):
        server.events.append("dispatch")
        return {"echo": args["mark"]}

    dispatch = Mock(side_effect=echo)

    def respond():
        assert ("shutdown", socket.SHUT_WR) in caller.events
        _assert_frame(caller.outbound, {"v": 1, "op": OP, "args": ARGS})
        server._feed(bytes(caller.outbound))
        _handled(ipc, server, dispatch, channel)
        _assert_reply(server, {"ok": True, "result": {"echo": ARGS["mark"]}})
        return bytes(server.outbound)

    caller = Wire(on_read=respond)
    assert client(caller, channel).call(OP, ARGS) == {"echo": ARGS["mark"]}
    assert [os.fsdecode(path) for path in caller.addresses] == [f"/run/bl/{channel}/rpc.sock"]
    dispatch.assert_called_once_with(channel, OP, ARGS)
    assert server.events.index("peercred") < server.events.index("recv")
    assert server.events.index("eof") < server.events.index("dispatch")
    assert "eof" in caller.events
    _assert_bounded(caller)
    _assert_bounded(server)


@pytest.mark.parametrize("channel,uid", CHANNELS.items(), ids=list(CHANNELS))
def test_wrong_uid_cannot_dispatch_even_if_pid_and_gid_match(ipc, channel, uid):
    foreign = 12002 if uid == 12001 else 12001
    wire = Wire(_request(), creds=_creds(foreign, pid=uid, gid=uid))
    dispatch = Mock()
    _handled(ipc, wire, dispatch, channel)
    dispatch.assert_not_called()
    assert "peercred" in wire.events and "recv" not in wire.events
    _assert_reply(wire, _error("forbidden"))


@pytest.mark.parametrize("creds", [OSError(DETAIL), b"\x00"], ids=["getsockopt-error", "short-ucred"])
def test_peercred_failure_does_not_read_or_dispatch(ipc, creds):
    wire = Wire(_request(), creds=creds)
    dispatch = Mock()
    _handled(ipc, wire, dispatch)
    dispatch.assert_not_called()
    assert "peercred" in wire.events and "recv" not in wire.events
    if wire.outbound:
        reply = json.loads(wire.outbound)
        assert reply["error"] in {"forbidden", "unavailable"}
        _assert_reply(wire, _error(reply["error"]))


_BAD_REQUESTS = {
    "claims-role": b'{"v":1,"op":"probe","args":{},"role":"admin"}\n',
    "version-2": b'{"v":2,"op":"probe","args":{}}\n',
    "boolean-version": b'{"v":true,"op":"probe","args":{}}\n',
    "float-version": b'{"v":1.0,"op":"probe","args":{}}\n',
    "duplicate-op": b'{"v":1,"op":"other","op":"probe","args":{}}\n',
    "duplicate-nested": b'{"v":1,"op":"probe","args":{"inner":{"k":0,"k":1}}}\n',
    "missing-key": b'{"v":1,"op":"probe"}\n',
    "list-root": b'[]\n',
    "non-string-op": b'{"v":1,"op":3,"args":{}}\n',
    "non-dict-args": b'{"v":1,"op":"probe","args":[]}\n',
    "invalid-utf8": b'{"v":1,"op":"\xff","args":{}}\n',
    "invalid-json": b'{"v":1,"op":"probe","args":{,}}\n',
    "nan": b'{"v":1,"op":"probe","args":{"k":NaN}}\n',
    "noncompact": b'{"v":1, "op":"probe","args":{}}\n',
    "crlf": b'{"v":1,"op":"probe","args":{}}\r\n',
    "missing-lf": _request()[:-1],
    "extra-byte": _request() + b"x",
    "second-frame": _request() * 2,
}


@pytest.mark.parametrize("raw", _BAD_REQUESTS.values(), ids=_BAD_REQUESTS.keys())
def test_invalid_request_never_reaches_dispatch(ipc, raw):
    wire = Wire(raw, creds=_creds(12001))
    dispatch = Mock()
    _handled(ipc, wire, dispatch)
    dispatch.assert_not_called()
    _assert_reply(wire, _error("invalid"))


def test_server_must_observe_eof_before_dispatch_even_if_full_frame_arrives(ipc):
    wire = Wire(_request(), creds=_creds(12001), read_error=socket.timeout(DETAIL))
    dispatch = Mock()
    _handled(ipc, wire, dispatch)
    dispatch.assert_not_called()
    _assert_bounded(wire)
    if wire.outbound:
        reply = json.loads(wire.outbound)
        assert reply["error"] in {"invalid", "unavailable"}
        _assert_reply(wire, _error(reply["error"]))


def _sized_text(wrap, size):
    # Multibyte data distinguishes a UTF-8 byte limit from a character limit.
    count, leftover = divmod(size - len(wrap("")) + 1, 2)
    value = "я" * count + "x" * leftover
    assert len(wrap(value)) - 1 == size
    return value


@pytest.mark.parametrize("size", [LIMIT, LIMIT + 1], ids=["at-limit", "one-over"])
def test_server_request_byte_limit(ipc, size):
    args = {"text": _sized_text(lambda text: _request({"text": text}), size)}
    wire = Wire(_request(args), creds=_creds(12001))
    dispatch = Mock(return_value=None)
    _handled(ipc, wire, dispatch)
    if size == LIMIT:
        dispatch.assert_called_once_with("read-mcp", OP, args)
        _assert_reply(wire, {"ok": True, "result": None})
    else:
        assert dispatch.call_count == 0
        _assert_reply(wire, _error("invalid"))


@pytest.mark.parametrize("size", [LIMIT, LIMIT + 1], ids=["at-limit", "one-over"])
def test_server_result_byte_limit(ipc, size):
    # Use ASCII at the exact limit: either policy for escaping Unicode is legal.
    result = "x" * (size - len(_reply("")) + 1) if size == LIMIT else _sized_text(_reply, size)
    wire = Wire(_request(), creds=_creds(12001))
    dispatch = Mock(return_value=result)
    _handled(ipc, wire, dispatch)
    dispatch.assert_called_once_with("read-mcp", OP, ARGS)
    if size == LIMIT:
        _assert_reply(wire, {"ok": True, "result": result})
        assert len(wire.outbound) - 1 == LIMIT
    else:
        _assert_reply(wire, _error("unavailable"))


@pytest.mark.parametrize("size", [LIMIT, LIMIT + 1], ids=["at-limit", "one-over"])
def test_client_request_byte_limit(client, size):
    # ASCII here makes the boundary independent of the client's Unicode escaping.
    args = {"text": "x" * (size - len(_request({"text": ""})) + 1)}
    wire = Wire(OK)
    rpc = client(wire)
    if size == LIMIT:
        assert rpc.call(OP, args) is None
        _assert_frame(wire.outbound, {"v": 1, "op": OP, "args": args})
        assert len(wire.outbound) - 1 == LIMIT
    else:
        with pytest.raises(ValueError):
            rpc.call(OP, args)
        assert not wire.outbound


@pytest.mark.parametrize("size", [LIMIT, LIMIT + 1], ids=["at-limit", "one-over"])
def test_client_reply_byte_limit(client, size):
    result = _sized_text(_reply, size)
    wire = Wire(_reply(result))
    rpc = client(wire)
    if size == LIMIT:
        assert rpc.call(OP, ARGS) == result
    else:
        with pytest.raises((ValueError, RuntimeError)):
            rpc.call(OP, ARGS)
    assert len(wire.addresses) == 1
    _assert_frame(wire.outbound, {"v": 1, "op": OP, "args": ARGS})


_REMOTE_ERRORS = [(ValueError, "invalid"), (PermissionError, "forbidden"),
                  (RuntimeError, "unavailable")]


@pytest.mark.parametrize("exc,code", _REMOTE_ERRORS)
def test_dispatch_error_is_sanitized_and_not_retried(ipc, exc, code):
    wire = Wire(_request(), creds=_creds(12001))
    dispatch = Mock(side_effect=exc(DETAIL))
    _handled(ipc, wire, dispatch)
    dispatch.assert_called_once_with("read-mcp", OP, ARGS)
    _assert_reply(wire, _error(code))


@pytest.mark.parametrize("exc,code", _REMOTE_ERRORS)
def test_client_maps_remote_error_without_replay(client, exc, code):
    caller = Wire(_frame(_error(code)))
    with pytest.raises(exc) as error:
        client(caller).call(OP, ARGS)
    assert DETAIL not in "".join(traceback.format_exception(error.value))
    assert len(caller.addresses) == 1
    _assert_frame(caller.outbound, {"v": 1, "op": OP, "args": ARGS})


_BAD_REPLIES = {
    "nonboolean-ok": b'{"ok":1,"result":null}\n',
    "duplicate-result": b'{"ok":true,"result":1,"result":null}\n',
    "wrong-fields": b'{"ok":true,"result":null,"error":"invalid"}\n',
    "missing-result": b'{"ok":true}\n',
    "unknown-error": _frame(_error(DETAIL)),
    "error-with-detail": _frame({**_error("forbidden"), "detail": DETAIL}),
    "invalid-utf8": b'{"ok":true,"result":"\xff"}\n',
    "invalid-json": b'{"ok":true,"result":}\n',
    "noncompact": b'{"ok":true, "result":null}\n',
    "crlf": OK[:-1] + b"\r\n",
    "second-frame": OK + OK,
    "extra-byte": OK + b"x",
}


@pytest.mark.parametrize("raw", _BAD_REPLIES.values(), ids=_BAD_REPLIES.keys())
def test_client_rejects_malformed_reply_without_replay(client, raw):
    wire = Wire(raw)
    with pytest.raises((ValueError, RuntimeError)) as error:
        client(wire).call(OP, ARGS)
    assert DETAIL not in "".join(traceback.format_exception(error.value))
    assert len(wire.addresses) == 1
    _assert_frame(wire.outbound, {"v": 1, "op": OP, "args": ARGS})


@pytest.mark.parametrize("wire_args,error_type", [
    ({"inbound": b""}, TimeoutError),
    ({"inbound": OK[:-1]}, TimeoutError),
    ({"inbound": OK, "read_error": socket.timeout(DETAIL)}, TimeoutError),
    ({"read_error": ConnectionResetError(DETAIL)}, TimeoutError),
    ({"write_error": socket.timeout(DETAIL)}, TimeoutError),
    ({"connect_error": ConnectionRefusedError(DETAIL)}, RuntimeError),
], ids=["empty-eof", "eof-before-lf", "lf-without-eof", "reset-after-send", "write-timeout", "refused"])
def test_transport_failure_is_sanitized_and_not_retried(client, wire_args, error_type):
    wire = Wire(**wire_args)
    with pytest.raises(error_type) as error:
        client(wire).call(OP, ARGS)
    assert DETAIL not in "".join(traceback.format_exception(error.value))
    assert len(wire.addresses) == 1
    if not {"write_error", "connect_error"} & wire_args.keys():
        _assert_frame(wire.outbound, {"v": 1, "op": OP, "args": ARGS})


@pytest.mark.parametrize("channel,op,args,result", [
    ("read-mcp", "existing_chunk_ids", {"ids": ["c1", "c2"]}, {"c2", "c1"}),
    ("read-mcp", "existing_entity_claim_ids", {"ids": ["e1", "e2"]}, {"e1", "e2"}),
    ("read-mcp", "node_kind", {"node_id": "e1"}, ("entity", "Тип")),
    ("read-enrich", "chunk_neighbors", {"source_id": "s1", "indices": [0, 7]}, {0: "c0", 7: "c7"}),
], ids=["chunk-set", "entity-claim-set", "kind-tuple", "neighbor-int-keys"])
def test_read_channel_round_trip_restores_h22_python_types(ipc, client, channel, op, args, result):
    server = Wire(creds=_creds(CHANNELS[channel]))
    dispatch = Mock(return_value=result)

    def respond():
        server._feed(bytes(caller.outbound))
        _handled(ipc, server, dispatch, channel)
        return bytes(server.outbound)

    caller = Wire(on_read=respond)
    received = client(caller, channel).call(op, args)
    assert type(received) is type(result) and received == result
    dispatch.assert_called_once_with(channel, op, args)
