"""H22-02: offline pipe boundary for named reads (ADR-09)."""

import json
import os
import socket
import subprocess
import sys
from pathlib import Path

import pytest

from common.hybrid_read_lab import ReaderProcess
from hybrid_reader_fixture import CONTROL_ENV, FAILING_ID, FAILURE_DETAIL, LARGE_ID
from test_role_enrich_reads import SNAPSHOT, SOURCE
from test_role_mcp_reads import CHUNK, CHUNK_FETCH, CLAIM, ENTITY, GRAPH_FETCH, MISSING, _search

FIXTURE = Path(__file__).with_name("hybrid_reader_fixture.py").resolve()
REQUEST_MAX = 65_536  # UTF-8 bytes before LF
RESPONSE_MAX = 1_048_576
INVALID = {"ok": False, "error": "invalid"}
UNAVAILABLE = {"ok": False, "error": "unavailable"}


def _wire(op, args, **extra):
    frame = {"v": 1, "op": op, "args": args, **extra}
    return json.dumps(frame, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _fetch(backend, *ids):
    return {"backend": backend, "ids": list(ids)}


@pytest.fixture
def child(tmp_path, monkeypatch):
    def blocked(*_args, **_kwargs):
        pytest.fail("network I/O in the offline parent")

    monkeypatch.setattr(socket.socket, "__init__", blocked)
    monkeypatch.setattr(socket, "getaddrinfo", blocked)
    script, trace = tmp_path / "reader.py", tmp_path / "driver.jsonl"
    # The trace path is embedded by the trusted launcher, not sent on the pipe.
    script.write_text(
        "from pathlib import Path\n"
        "from runpy import run_path\n"
        f"run_path({str(FIXTURE)!r})['main'](Path({str(trace)!r}))\n",
        encoding="utf-8",
    )
    return script, trace


def _events(child):
    return [json.loads(line) for line in child[1].read_text(encoding="utf-8").splitlines()]


def _driver_calls(child):
    return [entry["event"] for entry in _events(child) if entry["event"] != "start"]


def _client(child, role="mcp"):
    return ReaderProcess(str(child[0]), role=role, timeout=5.0)


def test_mcp_reads_in_distinct_process_without_parent_control_env(child, monkeypatch):
    monkeypatch.setenv(CONTROL_ENV, "synthetic-parent-value")
    ids = (ENTITY, CHUNK, MISSING)
    with _client(child) as reader:
        assert reader.call("node_kind", {"node_id": ENTITY}) == ("Entity", "concept")
        assert reader.call("node_kind", {"node_id": MISSING}) is None
        assert reader.call("fetch", _fetch("neo4j", *ids)) == [GRAPH_FETCH]
        assert reader.call("fetch", _fetch("clickhouse", *ids)) == [CHUNK_FETCH]
        assert reader.call("existing_chunk_ids", {"ids": list(ids)}) == {CHUNK}
        assert reader.call("existing_entity_claim_ids", {"ids": [ENTITY, MISSING, CLAIM]}) == {ENTITY, CLAIM}
        start = _events(child)[0]
        assert start["event"] == "start" and start["control_present"] is False
        assert os.getpid() not in (start["pid"], reader.pid)
        # On Windows the venv redirector can be the immediate child of pytest.
        assert reader.pid in (start["pid"], start["ppid"])
    assert _driver_calls(child) == [
        "node_kind", "node_kind", "neo4j:session", "neo4j:run", "clickhouse:query",
        "existing_chunk_ids", "existing_entity_claim_ids",
    ]


def test_enrich_reads_snapshot_and_integer_neighbor_keys(child):
    with _client(child, "enrich") as reader:
        assert reader.call("target_snapshot", {}) == SNAPSHOT
        assert reader.call("chunk_neighbors", {"source_id": SOURCE, "indices": [4, 3]}) == {
            2: "lab-c2", 5: "lab-c5",
        }
    assert _driver_calls(child) == [
        "neo4j:session", "neo4j:run", "neo4j:run", "neo4j:run", "neo4j:session", "neo4j:run",
    ]


@pytest.mark.parametrize("role,op,args", [
    pytest.param("mcp", "target_snapshot", {}, id="mcp-cannot-enrich"),
    pytest.param("enrich", "fetch", _fetch("neo4j", ENTITY), id="enrich-cannot-fetch"),
    pytest.param("mcp", "query", {"query": "RETURN 1"}, id="no-arbitrary-query"),
    pytest.param("mcp", "delete", {"id": ENTITY}, id="no-write-op"),
])
def test_foreign_operations_are_forbidden_before_driver(child, role, op, args):
    with _client(child, role) as reader:
        try:
            assert reader.exchange(_wire(op, args)) == {"ok": False, "error": "forbidden"}
            with pytest.raises(PermissionError):
                reader.call(op, args)
        finally:
            assert _driver_calls(child) == []


@pytest.mark.parametrize("role,raw", [
    pytest.param("mcp", _wire("target_snapshot", {}, role="enrich"), id="swap-mcp-role"),
    pytest.param("enrich", _wire("fetch", _fetch("neo4j", ENTITY), role="mcp"), id="swap-enrich-role"),
    pytest.param("mcp", _wire("fetch", _fetch("neo4j", ENTITY), role="mcp"), id="redundant-role"),
    pytest.param("mcp", _wire("fetch", {**_fetch("neo4j", ENTITY), "role": "mcp"}), id="role-in-args"),
    pytest.param("mcp", _wire("fetch", _fetch("neo4j", ENTITY), reply_to="synthetic"), id="reply-to"),
    pytest.param("mcp", _wire("fetch", {**_fetch("neo4j", ENTITY), "reply_to": "synthetic"}), id="reply-to-in-args"),
    pytest.param("mcp", _wire("node_kind", {"node_id": ENTITY}, v=2), id="unsupported-version"),
    pytest.param("mcp", _wire("node_kind", {"node_id": ENTITY}, v=True), id="bool-version"),
    pytest.param("mcp", _wire("node_kind", {"node_id": ENTITY}, v=1.0), id="float-version"),
    pytest.param("mcp", b'{"op":"node_kind","args":{"node_id":"lab-entity"}}', id="missing-version"),
    pytest.param("mcp", b'{"v":1,"args":{}}', id="missing-op"),
    pytest.param("mcp", b'{"v":1,"op":true,"args":{}}', id="op-not-str"),
    pytest.param("enrich", b'{"v":1,"op":"target_snapshot"}', id="missing-args"),
    pytest.param("mcp", b'{"v":1,"op":"node_kind","args":[]}', id="args-not-dict"),
    pytest.param("mcp", b'{"v":2,"v":1,"op":"node_kind","args":{"node_id":"lab-entity"}}', id="duplicate-key"),
    pytest.param("mcp", b'{"v":1,"op":"node_kind","args":{"node_id":0,"node_id":"lab-entity"}}',
                 id="duplicate-nested-key"),
    pytest.param("mcp", b'{"v":1,"op":"node_kind","args":{"node_id":"lab-entity"}', id="truncated-json"),
    pytest.param("mcp", b'{"v":1,"op":"node_kind","args":{"node_id":"\xff"}}', id="invalid-utf8"),
    pytest.param("mcp", b'[]', id="not-an-object"),
])
def test_invalid_frames_do_not_dispatch(child, role, raw):
    with _client(child, role) as reader:
        response = reader.exchange(raw)
        assert (response, _driver_calls(child)) == (INVALID, [])


def test_call_maps_invalid_args_to_value_error_before_driver(child):
    with _client(child) as reader:
        with pytest.raises(ValueError):
            reader.call("fetch", _fetch("neo4j"))
    assert _driver_calls(child) == []


@pytest.mark.parametrize("number", [b"NaN", b"Infinity", b"-Infinity", b"1e309"])
def test_nonfinite_json_numbers_are_invalid_before_driver(child, number):
    args = _search(query_embedding=["numeric-probe", 0, 0.25, -0.5])
    raw = _wire("search", args).replace(b'"numeric-probe"', number)
    with _client(child) as reader:
        response = reader.exchange(raw)
        assert (response, _driver_calls(child)) == (INVALID, [])


def _boundary_frames():
    empty = _wire("node_kind", {"node_id": ""})
    pairs, remainder = divmod(REQUEST_MAX - len(empty), 2)
    node_id = "ж" * pairs + "a" * remainder
    at_limit = _wire("node_kind", {"node_id": node_id})
    over_limit = _wire("node_kind", {"node_id": node_id + "a"})
    assert len(at_limit) == REQUEST_MAX and len(over_limit) == REQUEST_MAX + 1
    return at_limit, over_limit


def test_request_limit_counts_utf8_bytes_not_characters(child):
    at_limit, over_limit = _boundary_frames()
    with _client(child) as reader:
        assert reader.exchange(at_limit) == {"ok": True, "result": None}
        try:
            rejected = reader.exchange(over_limit)
        except ValueError:
            pass  # The client may enforce the request bound before transmitting.
        except RuntimeError:
            with pytest.raises(RuntimeError):
                reader.exchange(_wire("node_kind", {"node_id": ENTITY}))
        else:
            assert rejected == INVALID
        finally:
            assert _driver_calls(child) == ["node_kind"]


def _direct_pipe(child, *frames):
    # Bypass ReaderProcess to verify the child is bounded even when the caller isn't.
    env = {"SystemRoot": os.environ["SystemRoot"]} if os.name == "nt" else {}
    child_run = subprocess.run(
        [sys.executable, "-I", "-B", "-u", str(child[0]), "mcp"],
        input=b"\n".join(frames) + b"\n", capture_output=True, env=env, timeout=5.0,
    )
    return child_run.stdout.splitlines()


def test_child_enforces_its_own_request_limit(child):
    replies = [json.loads(line) for line in _direct_pipe(child, *_boundary_frames())]
    assert replies[:1] == [{"ok": True, "result": None}]
    assert (replies[1:], _driver_calls(child)) in [([], ["node_kind"]), ([INVALID], ["node_kind"])]


def test_oversized_response_is_not_reported_as_success(child):
    with _client(child) as reader:
        with pytest.raises(RuntimeError):
            reader.call("fetch", _fetch("clickhouse", LARGE_ID))
    assert _driver_calls(child) == ["clickhouse:query"]


def test_child_does_not_emit_overlong_response(child):
    frames = _direct_pipe(child, _wire("fetch", _fetch("clickhouse", LARGE_ID)))
    assert _driver_calls(child) == ["clickhouse:query"]
    assert all(len(frame) <= RESPONSE_MAX for frame in frames)
    assert [json.loads(frame) for frame in frames] in ([], [UNAVAILABLE])


def test_empty_fetch_is_distinct_from_sanitized_driver_failure(child):
    empty = _fetch("clickhouse", MISSING)
    failing = _fetch("clickhouse", FAILING_ID)
    with _client(child) as reader:
        assert reader.exchange(_wire("fetch", empty)) == {"ok": True, "result": []}
        assert reader.call("fetch", empty) == []
        failure = reader.exchange(_wire("fetch", failing))
        with pytest.raises(RuntimeError) as error:
            reader.call("fetch", failing)
        assert FAILURE_DETAIL not in str(error.value)
    assert _driver_calls(child) == ["clickhouse:query"] * 4
    assert failure == UNAVAILABLE
