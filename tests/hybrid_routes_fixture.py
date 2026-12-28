"""Offline H22-03 harness: only the broker and external dependencies are stubs."""

import json
import socket
import sys
import threading
from collections import Counter, deque
from contextlib import contextmanager
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import pytest

from common.hybrid_read_lab import ReaderProcess
from common.revocation_lab import create, revoke
from hybrid_reader_fixture import FAILURE_DETAIL
from hybrid_routes_lab import HybridFetch, branch
from revocation_helpers import LabClient, _load_mcp_source, _portal_options, _result, _stub
from revocation_lab import guard
from test_role_mcp_reads import CHUNK_FETCH, GRAPH_FETCH, REPLY_TOPIC

BACKENDS = ("neo4j", "clickhouse")
TOPICS = {f"graphrag.query.{backend}.v1": backend for backend in BACKENDS}
TOKEN = "synthetic-h22-03-bearer"
AGENT = "h22-reader"


def _blocked(*_args, **_kwargs):
    pytest.fail("external I/O in offline H22-03 parent")


class _RepliesDrained(Exception):
    pass


class MemoryBroker:
    def __init__(self, dispatch, available):
        self.dispatch, self.available = dispatch, available
        self.probes, self.published, self.polled = [], [], []
        self.replies = deque()

    def list_topics(self, *, timeout):
        self.probes.append((timeout, self.available))
        if not self.available:
            raise ConnectionError("synthetic metadata probe failure")
        return object()

    def subscribe(self, topics, on_assign):
        assert topics == [REPLY_TOPIC]
        on_assign(self, [])

    def produce(self, topic, *, key, value):
        event = json.loads(value)
        self.published.append((topic, key, event))
        backend = TOPICS[topic]
        cid = event["correlation_id"]
        assert key == cid.encode() and event["reply_to"] == REPLY_TOPIC
        try:
            rows = self.dispatch(backend, event, reply_topic=REPLY_TOPIC)
        except (RuntimeError, OSError, ValueError) as exc:
            reply = dict(status="error", error=str(exc))
        else:
            reply = dict(status="ok", items=rows)
        self.replies.append(dict(correlation_id=cid, backend=backend, **reply))

    def flush(self, _timeout):
        # No consumer thread: a finite in-memory batch goes through the real loop.
        try:
            self.orchestrator._consume_loop()
        except _RepliesDrained:
            return 0

    def poll(self, _timeout):
        if not self.replies:
            raise _RepliesDrained
        reply = self.replies.popleft()
        self.polled.append(reply)
        return SimpleNamespace(error=lambda: None, value=lambda: json.dumps(reply).encode())


class Route:
    def __init__(self, lab, available):
        self.lab = lab
        self.branches, self.queries = [], []
        self.broker = MemoryBroker(self.dispatch, available)

    def dispatch(self, backend, event, *, reply_topic=None):
        observation = dict(wire="direct" if reply_topic is None else "kafka", backend=backend,
                           ids=tuple(event["ids"]))
        self.branches.append(observation)
        # Orchestrator runs direct branches concurrently; this child has one pipe channel.
        with self.lab.channel:
            observation["rows"] = branch(self.lab.reader, backend, event, reply_topic=reply_topic)
        return observation["rows"]

    def attach(self, orch):
        self.broker.orchestrator = orch
        orch.direct = {backend: partial(self.dispatch, backend) for backend in BACKENDS}
        orch._kafka_ok = (float("-inf"), True)  # Make the real auto metadata check run even on a fresh host.
        query = orch.query

        def observe_query(**kwargs):
            record = {"input": kwargs}
            self.queries.append(record)
            record["result"] = query(**kwargs)
            return record["result"]

        orch.query = observe_query
        self.fetch = HybridFetch(orch)
        return self.fetch

    def checkpoint(self):
        return tuple(map(len, self._traces()))

    def _traces(self):
        return (self.branches, self.queries, self.broker.published, self.broker.polled,
                self.broker.probes, self.lab.drivers())

    def since(self, mark):
        return tuple(events[start:] for start, events in zip(mark, self._traces(), strict=True))

    def assert_fetch_path(self, mark, ids, *, wire, rows, degraded, probe=()):
        branches, queries, published, polled, probes, drivers = self.since(mark)
        assert Counter((entry["wire"], entry["backend"], entry["ids"]) for entry in branches) == Counter(
            (wire, backend, tuple(ids)) for backend in BACKENDS
        )
        observed = {entry["backend"]: entry.get("rows") for entry in branches}
        assert observed == rows  # None means the named adapter raised; [] is a healthy empty branch.
        query, = queries
        assert query["input"] == {"op": "fetch", "ids": list(ids)}
        assert query["result"]["degraded"] == degraded
        assert query["result"]["items"] == [row for backend in BACKENDS for row in (rows[backend] or [])]
        assert tuple(available for _, available in probes) == probe
        assert Counter(drivers) == {"neo4j:session": 1, "neo4j:run": 1, "clickhouse:query": 1}
        if wire == "kafka":
            assert [topic for topic, _, _ in published] == list(TOPICS)
            event = published[0][2]
            cid = event["correlation_id"]
            assert all(published_event == event and key == cid.encode()
                       for _, key, published_event in published)
            assert [(reply["correlation_id"], reply["backend"], reply["status"]) for reply in polled] == [
                (cid, backend, "error" if rows[backend] is None else "ok") for backend in BACKENDS
            ]
        else:
            assert not published and not polled


class HybridLab:
    def __init__(self, tmp_path, monkeypatch, reader, trace):
        self.tmp, self.patch, self.reader, self.trace = tmp_path, monkeypatch, reader, trace
        self.channel = threading.Lock()
        self.path = tmp_path / "h22-revocation.sqlite"
        self.rid = create(self.path, independent=CHUNK_FETCH.copy())

    def revoke(self, key):
        revoke(self.path, self.rid, key)

    def drivers(self):
        if not self.trace.exists():
            return []  # The child may not yet have logged startup before the first request.
        return [entry["event"] for line in self.trace.read_text(encoding="utf-8").splitlines()
                if (entry := json.loads(line))["event"] != "start"]

    @contextmanager
    def client(self, mode, *, broker_available=False):
        route = Route(self, broker_available)
        with self.patch.context() as patch:
            patch.setenv("READ_MODE", mode)
            orch_module = _load_mcp_source("orchestrator")
            orch_module.Producer = orch_module.Consumer = lambda _config: route.broker
            orch_module.threading = SimpleNamespace(Event=threading.Event, Lock=threading.Lock,
                                                    Thread=lambda **_: SimpleNamespace(start=lambda: None))
            patch.setitem(sys.modules, "orchestrator", orch_module)
            server = _load_mcp_source("server")
            orch = server.orch
            try:
                assert orch.read_mode == mode
                server.orch = route.attach(orch)
                with LabClient(
                    guard(server.app, self.path, self.rid), base_url="http://localhost:8765",
                    backend_options=_portal_options(),
                    headers={"Authorization": f"Bearer {TOKEN}", "Accept": "application/json, text/event-stream"},
                ) as client:
                    client.connect_mcp()
                    yield client, route
            finally:
                orch._pool.shutdown(wait=True)

    def assert_no_internal_metadata(self, response, route):
        markers = (TOKEN, AGENT, self.rid, str(self.tmp), self.path.name, self.trace.name, FAILURE_DETAIL,
                   "correlation_id", "reply_to", "deadline_ms", "degraded", REPLY_TOPIC, *TOPICS,
                   *(event["correlation_id"] for _, _, event in route.broker.published))
        outgoing = response.content + b"\n" + b"\n".join(k + b": " + v for k, v in response.headers.raw)
        assert not any(marker.encode() in outgoing for marker in markers), "client received laboratory metadata"

    def assert_fetch(self, response, route, *rows):
        result = _result(response)
        assert all(item["type"] == "text" for item in result["content"])
        assert [json.loads(item["text"]) for item in result["content"]] == list(rows)
        assert result["structuredContent"] == {"result": list(rows)}
        self.assert_no_internal_metadata(response, route)

    def assert_denied(self, response, route):
        released = any(row["text"].encode() in response.content for row in (GRAPH_FETCH, CHUNK_FETCH))
        assert response.status_code == 403, (
            f"expected guard HTTP 403, got {response.status_code}; contains synthetic row text: {released}"
        )
        assert not released
        assert response.json() == {"error": "forbidden"}
        assert set(response.headers) == {"cache-control", "content-length", "content-type"}
        assert response.headers["cache-control"] == "no-store"
        assert response.headers["content-type"] == "application/json"
        self.assert_no_internal_metadata(response, route)


@pytest.fixture
def hybrid_lab(tmp_path, monkeypatch):
    for attr in ("__init__", "bind", "connect", "connect_ex", "sendto"):
        monkeypatch.setattr(socket.socket, attr, _blocked)
    for attr in ("socketpair", "create_connection", "getaddrinfo", "gethostbyname", "getnameinfo"):
        monkeypatch.setattr(socket, attr, _blocked)
    for name in ("tiktoken", "neo4j", "clickhouse_connect"):
        monkeypatch.setitem(sys.modules, name, None)
    _stub(monkeypatch, "chunking", chunk_document=_blocked, detect_lang=_blocked)
    _stub(monkeypatch, "db", DB=lambda: object())  # No driver handles, even if a legacy direct read is attempted.
    _stub(monkeypatch, "l1", L1Store=lambda *_: object())  # Only the synthetic revocation registry is used.
    _stub(monkeypatch, "common.embeddings", Embedder=lambda **_: object(), check_model_digest=lambda *_: None)
    _stub(monkeypatch, "dlq_watcher", start_thread=lambda **_: None)
    _stub(monkeypatch, "confluent_kafka", Producer=_blocked, Consumer=_blocked)

    agents = tmp_path / "agents.yaml"
    agents.write_text(
        f"agents:\n  {AGENT}: {{token_env: H22_TEST_BEARER, scope: read, "
        "approval: client, trust: high, share_personal: false}\n", encoding="utf-8",
    )
    packs = tmp_path / "packs"
    packs.mkdir()
    for key, value in dict(
        H22_TEST_BEARER=TOKEN, AGENTS_CONFIG=str(agents), PACKS_DIR=str(packs),
        BL_KAFKA_TLS_DIR=str(tmp_path), KAFKA_BOOTSTRAP_SERVERS="synthetic.invalid:1",
        OLLAMA_URL="http://synthetic.invalid", QUERY_TIMEOUT_MS="6000", FETCH_MAX_IDS="5", EMBED_DIM="4",
    ).items():
        monkeypatch.setenv(key, value)
    script, trace = tmp_path / "h22-reader.py", tmp_path / "h22-driver.jsonl"
    # The trace path is passed by the trusted launcher, never by the client or wire.
    fixture = str(Path(__file__).with_name("hybrid_reader_fixture.py").resolve())
    script.write_text(
        "from pathlib import Path\nfrom runpy import run_path\n"
        f"run_path({fixture!r})['main'](Path({str(trace)!r}))\n", encoding="utf-8",
    )
    with ReaderProcess(str(script), role="mcp", timeout=5.0) as reader:
        yield HybridLab(tmp_path, monkeypatch, reader, trace)
