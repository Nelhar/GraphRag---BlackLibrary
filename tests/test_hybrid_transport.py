"""H22-02: failure and serialization controls on an offline stdin/stdout channel."""

import json
from concurrent.futures import Future
from threading import Event, Thread
from time import monotonic

import pytest

from common.hybrid_read_lab import ReaderProcess


REQUEST_MAX = 65_536  # OBS-04, not taken from the implementation under test.
DEADLINE = 2.0
PEER_PAUSE = 5.0
WAIT = 8.0
TIMEOUT = "^Таймаут канала чтения$"
PARTIAL = b'{"ok":true,"result":["cut"]}'
BAD_FLAG = b'{"ok":1,"result":[]}'
BAD_UTF8 = b'{"ok":true,"result":["\xff"]}'

PEER = r'''
import json
import sys
from pathlib import Path
from queue import Queue
from threading import Thread
from time import sleep

trace = Path(TRACE)

def mark(event, value=None):
    with trace.open("a", encoding="utf-8") as out:
        print(json.dumps([event, value]), file=out)

def receive():
    # A finite wait even if a test fails before it sends its request. Using the
    # raw stream here avoids a buffered-stdin lock at interpreter shutdown.
    result = Queue(1)
    Thread(target=lambda: result.put(sys.stdin.buffer.raw.readline(65_537)),
           daemon=True).start()
    line = result.get(timeout=WAIT)
    assert line.endswith(b"\n")
    request = json.loads(line)
    assert request["v"] == 1 and request["op"] == "fetch"
    ids = request["args"]["ids"]
    mark("request", ids)
    return ids

def send(data):
    sys.stdout.buffer.write(data)
    sys.stdout.buffer.flush()

def echo(ids):
    send(json.dumps({"ok": True, "result": ids}).encode("utf-8") + b"\n")

mark("start")
warmup = receive()
if MODE == "no-read":
    mark("not-reading")
echo(warmup)

if MODE == "no-read":
    sleep(PAUSE)  # No read of the second request, even on natural exit.
elif MODE == "late":
    ids = receive()
    mark("withholding-reply")
    sleep(PAUSE)
    echo(ids)
elif MODE == "fault":
    receive()
    send(REPLY)
else:
    for _ in range(COUNT):
        echo(receive())
'''


def _wire(sample):
    args = {"backend": "neo4j", "ids": [sample]}
    return json.dumps({"v": 1, "op": "fetch", "args": args}, separators=(",", ":")).encode()


def _call(reader, sample):
    return reader.call("fetch", {"backend": "neo4j", "ids": [sample]})


@pytest.fixture
def channel(tmp_path):
    def make(mode, *, timeout=WAIT, reply=b"", count=0):
        script = tmp_path / "peer.py"
        trace = tmp_path / "peer.jsonl"
        script.write_text(
            f"TRACE = {str(trace)!r}\nMODE = {mode!r}\nWAIT = {WAIT!r}\n"
            f"PAUSE = {PEER_PAUSE!r}\nREPLY = {reply!r}\nCOUNT = {count!r}\n" + PEER,
            encoding="utf-8",
        )
        return ReaderProcess(script, role="mcp", timeout=timeout), trace
    return make


def _events(trace):
    return [json.loads(line) for line in trace.read_text(encoding="utf-8").splitlines()]


def _trace(*samples):
    return [["start", None], *(["request", [sample]] for sample in samples)]


def _observe(monkeypatch, stream, method, *, after=False):
    # Only this channel's stream is instrumented; actual pipe I/O is unchanged.
    original = getattr(stream, method)
    observed = []

    def record(data):
        if not after:
            observed.append(bytes(data) if method == "write" else data)
        result = original(data)
        if after:
            observed.append(result)
        return result

    monkeypatch.setattr(stream, method, record)
    return observed


def test_deadline_expires_during_write_before_any_response_read(channel, monkeypatch):
    reader, trace = channel("no-read", timeout=DEADLINE)
    frame = _wire("x" * (REQUEST_MAX - len(_wire(""))))
    assert len(frame) == REQUEST_MAX
    with reader:
        assert _call(reader, "warmup") == ["warmup"]
        writes = _observe(monkeypatch, reader._process.stdin, "write")
        reads = _observe(monkeypatch, reader._process.stdout, "readline")
        start = monotonic()
        with pytest.raises(RuntimeError, match=TIMEOUT):
            reader.exchange(frame)
        assert DEADLINE <= monotonic() - start < PEER_PAUSE
        assert writes == [frame + b"\n"] and reads == []
    assert _events(trace) == _trace("warmup") + [["not-reading", None]]


def test_deadline_expires_waiting_for_reply_to_received_request(channel, monkeypatch):
    reader, trace = channel("late", timeout=DEADLINE)
    with reader:
        assert _call(reader, "warmup") == ["warmup"]
        reads = _observe(monkeypatch, reader._process.stdout, "readline")
        start = monotonic()
        with pytest.raises(RuntimeError, match=TIMEOUT):
            _call(reader, "late")
        assert DEADLINE <= monotonic() - start < PEER_PAUSE
        assert len(reads) == 1
    assert _events(trace) == _trace("warmup", "late") + [["withholding-reply", None]]


def test_eof_before_lf_closes_channel_without_second_request_or_replay(channel, monkeypatch):
    reader, trace = channel("fault", reply=PARTIAL)
    with reader:
        assert _call(reader, "warmup") == ["warmup"]
        writes = _observe(monkeypatch, reader._process.stdin, "write")
        replies = _observe(monkeypatch, reader._process.stdout, "readline", after=True)
        with pytest.raises(RuntimeError, match="^Обрыв или превышен лимит ответа канала чтения$"):
            _call(reader, "cut")
        assert replies == [PARTIAL]  # Complete JSON, short enough, but no terminating LF.
        with pytest.raises(RuntimeError, match="^Канал чтения закрыт$"):
            _call(reader, "second")
        assert writes == [_wire("cut") + b"\n"]  # Includes write attempts to a broken pipe.
    assert _events(trace) == _trace("warmup", "cut")  # No child restart or second dispatch.


@pytest.mark.parametrize("reply", [BAD_FLAG, BAD_UTF8], ids=["non-boolean-ok", "invalid-utf8"])
def test_rejects_invalid_reply_with_lf(channel, monkeypatch, reply):
    reader, trace = channel("fault", reply=reply + b"\n")
    with reader:
        assert _call(reader, "warmup") == ["warmup"]
        replies = _observe(monkeypatch, reader._process.stdout, "readline", after=True)
        with pytest.raises(RuntimeError, match="^Недопустимый ответ канала чтения$"):
            _call(reader, "bad-reply")
        assert replies == [reply + b"\n"]  # Not an EOF, I/O error, or failed launch.
    assert _events(trace) == _trace("warmup", "bad-reply")


def _start_call(reader, sample, attempting=None):
    outcome = Future()

    def invoke():
        if attempting is not None:
            attempting.set()
        try:
            outcome.set_result(_call(reader, sample))
        except Exception as exc:
            outcome.set_exception(exc)

    Thread(target=invoke, daemon=True).start()
    return outcome


def test_overlapping_calls_on_same_channel_keep_their_own_replies(channel, monkeypatch):
    reader, trace = channel("echo", count=2)
    first_read, second_attempting, second_read = Event(), Event(), Event()
    before_first_reply = []
    with reader:
        assert _call(reader, "warmup") == ["warmup"]
        writes = _observe(monkeypatch, reader._process.stdin, "write")
        stdout = reader._process.stdout
        original = stdout.readline

        def give_second_reader_first_chance(limit):
            if not first_read.is_set():
                first_read.set()
                # The first call is in flight. If the second can also read,
                # let it take the first reply and make the mix-up observable.
                second_attempting.wait(WAIT)
                second_read.wait(1.0)
                before_first_reply.extend(writes)
                return original(limit)
            line = original(limit)
            second_read.set()
            return line

        monkeypatch.setattr(stdout, "readline", give_second_reader_first_chance)
        first = _start_call(reader, "first")
        assert first_read.wait(WAIT)
        second = _start_call(reader, "second", second_attempting)
        assert second_attempting.wait(WAIT)
        assert (first.result(timeout=WAIT), second.result(timeout=WAIT)) == (["first"], ["second"])
        assert before_first_reply == [_wire("first") + b"\n"]
    assert _events(trace) == _trace("warmup", "first", "second")


@pytest.mark.parametrize("raw_break", [b"\r", b"\n"], ids=["raw-cr", "raw-lf"])
def test_rejects_raw_line_break_before_writing_or_dispatching(channel, monkeypatch, raw_break):
    reader, trace = channel("echo", count=1)
    with reader:
        assert _call(reader, "warmup") == ["warmup"]
        writes = _observe(monkeypatch, reader._process.stdin, "write")
        try:
            with pytest.raises(ValueError, match="^Недопустимый кадр запроса чтения$"):
                reader.exchange(_wire("raw-break") + raw_break)
        finally:
            assert _events(trace) == _trace("warmup")
            assert writes == []
        assert _call(reader, "escaped\r\n") == ["escaped\r\n"]
    assert _events(trace) == _trace("warmup", "escaped\r\n")
