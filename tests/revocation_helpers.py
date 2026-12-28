"""Offline fixture for the revocation lab; HTTP, tools and query routing are real."""

import json
import socket
import sys
import threading
from collections import Counter, deque
from contextlib import contextmanager, nullcontext
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import ModuleType, SimpleNamespace

import anyio
import pytest
from starlette.testclient import TestClient


MCP_DIR = Path(__file__).resolve().parents[1] / "mcp"
WAIT = 10
B = dict(id="lab-b-id", title="lab-b-title", source_uri="synthetic://lab-b-uri", text="lab-b-text")
C = dict(id="lab-c-id", title="lab-c-title", source_uri="synthetic://lab-c-uri", text="lab-c-text")
TOKEN = "synthetic-revocation-bearer"
AGENT = "lab-client"
SEARCH_QUERY = "synthetic derivation"
QVEC = (1.0, 0.0, 0.0, 0.0)
L1_ID, L1_TITLE, L1_MARKER = "lab-l1-id", "lab-l1-title", "lab-l1-derived-from-b"
CLAIM_ID, CLAIM_TEXT = "lab-claim-id", "lab-claim-derived-from-b"
ENTITY_ID, ENTITY_TITLE = "lab-entity-id", "lab-entity-title"
BATCH_ID, FAILED_ID = "lab-batch-id", "lab-batch-failed-id"


def _unexpected(*_args, **_kwargs):
    raise AssertionError("unexpected external dependency in the offline revocation lab")


def _stub(monkeypatch, name, **attrs):
    module = ModuleType(name)
    vars(module).update(attrs)
    monkeypatch.setitem(sys.modules, name, module)


def _load_mcp_source(name):
    spec = spec_from_file_location(f"_revocation_test_{name}", MCP_DIR / f"{name}.py")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class _RepliesDrained(Exception):
    """Stop the real consume loop after one finite, in-memory batch of replies."""


class _OfflineBroker:
    def __init__(self, backend):
        self.backend = backend
        self.replies = deque()

    def subscribe(self, topics, on_assign):
        assert topics == ["graphrag.reply.v1"]
        on_assign(self, [])

    def produce(self, topic, *, key, value, **_kwargs):
        if topic == "graphrag.ingest.v1":
            self.backend.calls.append(("kafka:ingest", ()))
            _unexpected()  # count a rejected attempt without applying a synthetic write
        target = {
            "graphrag.query.neo4j.v1": "neo4j",
            "graphrag.query.clickhouse.v1": "clickhouse",
        }[topic]
        event = json.loads(value)
        cid = event["correlation_id"]
        assert key == cid.encode() and event["reply_to"] == "graphrag.reply.v1"
        op = event["op"]
        call = {
            "fetch": lambda: (f"kafka:{target}", tuple(event["ids"])),
            "search": lambda: (f"kafka:{target}:search", (event["query_text"],)),
            "neighbors": lambda: (f"kafka:{target}:neighbors", (event["id"], event["depth"])),
        }[op]()
        self.backend.calls.append(call)
        from common import read_clickhouse, read_neo4j

        db = self.backend
        items = (read_neo4j.handle_query(db.neo4j, event) if target == "neo4j"
                 else read_clickhouse.handle_query(db.ch, event))
        reply = json.dumps(dict(correlation_id=cid, backend=target, status="ok", items=items))
        self.replies.append(SimpleNamespace(error=lambda: None, value=reply.encode))

    def flush(self, _timeout):
        try:
            self.orchestrator._consume_loop()
        except _RepliesDrained:
            return 0

    def poll(self, _timeout):
        if not self.replies:
            raise _RepliesDrained
        return self.replies.popleft()


class _OfflineDB:
    def __init__(self):
        self.calls = []
        self.rows = {B["id"]: B.copy(), C["id"]: C.copy()}
        self.neo4j = SimpleNamespace(session=lambda: nullcontext(SimpleNamespace(run=self._graph)))
        self.ch = SimpleNamespace(query=self._chunks)

    def embed_one(self, query):
        self.calls.append(("embed", (query,)))
        assert query == SEARCH_QUERY
        return list(QVEC)

    def _graph(self, sql, **params):
        from common import read_neo4j as read

        rows = []
        if sql == read._FETCH:
            self.calls.append(("neo4j", tuple(params["ids"])))
        elif sql == read._SEARCH_ENTITIES:
            self.calls.append(("neo4j:entity", tuple(params["qvec"])))
            rows = [dict(id=ENTITY_ID, kind="entity", title=ENTITY_TITLE, score=0.95)]
        elif sql == read._SEARCH_CLAIMS:
            self.calls.append(("neo4j:claim", tuple(params["qvec"])))
            rows = [dict(id=CLAIM_ID, kind="claim", title=CLAIM_TEXT, snippet=CLAIM_TEXT,
                         origin="human", score=0.99)]
        elif sql == read._RELATED:
            self.calls.append(("neo4j:related", tuple(params["ids"])))
            assert params["ids"] == [ENTITY_ID]
            rows = [dict(id=ENTITY_ID, related=[B["id"]])]
        elif sql == read._NEIGHBORS_1:
            self.calls.append(("neo4j:neighbors", (params["id"], 1)))
            if params["id"] == C["id"]:
                rows = [dict(id=CLAIM_ID, kind="claim", name=CLAIM_TEXT, dir="in", rel="ABOUT",
                             origin="human", total=1)]
        elif sql == read._NEIGHBORS_2:
            self.calls.append(("neo4j:neighbors", (params["id"], 2)))
            if params["id"] == C["id"]:
                rows = [
                    {"from": CLAIM_ID, "from_name": CLAIM_TEXT, "rel": "ABOUT",
                     "to": C["id"], "name": C["title"], "from_origin": "human"},
                    {"from": CLAIM_ID, "from_name": CLAIM_TEXT, "rel": "SUPPORTED_BY",
                     "to": B["id"], "name": B["title"], "from_origin": "human"},
                ]
        else:
            _unexpected()
        return SimpleNamespace(data=lambda: rows)

    def _chunks(self, sql, *, parameters):
        from common import read_clickhouse as read

        if sql == read._SEARCH_SQL:
            self.calls.append(("clickhouse:search", tuple(parameters["q"])))
            # There are no dense candidates in this branch; lexical cache
            # semantics do not enter this client-boundary regression.
            return SimpleNamespace(column_names=(), result_rows=[])
        assert sql == read._FETCH_SQL
        ids = parameters["ids"]
        self.calls.append(("clickhouse", tuple(ids)))
        fields = ("id", "title", "source_uri", "text")
        rows = [tuple(self.rows[key][f] for f in fields) for key in ids if key in self.rows]
        return SimpleNamespace(column_names=fields, result_rows=rows)

    def stats(self):
        self.calls.append(("stats", ()))
        return {"documents": len(self.rows)}

    def existing_chunk_ids(self, ids):
        self.calls.append(("clickhouse:status", tuple(ids)))
        return set(ids).intersection(self.rows)

    def existing_entity_claim_ids(self, ids):
        self.calls.append(("neo4j:status", tuple(ids)))
        return set(ids).intersection({CLAIM_ID})

    def seed_routes(self, l1):
        l1.upsert_entry(L1_ID, "lab-pack", "pattern", L1_TITLE, {"marker": L1_MARKER}, list(QVEC))
        l1.ledger_put(BATCH_ID, "lab-source-b", [B["id"], FAILED_ID], [ENTITY_ID], [CLAIM_ID], AGENT)
        l1.failure_add(BATCH_ID, FAILED_ID, "synthetic-indexing-failure")

    def observe_l1(self, l1):
        def watch(name, observed_args):
            original = getattr(l1, name)

            def observed(*args, **kwargs):
                self.calls.append((f"l1:{name}", observed_args(*args, **kwargs)))
                return original(*args, **kwargs)

            setattr(l1, name, observed)

        watch("search", lambda embedding, **_: tuple(embedding))
        watch("ledger_get", lambda batch_id: (batch_id,))
        watch("failures_for", lambda batch_id: (batch_id,))


class HoldFetchBody:
    """Wrap server.app *inside* guard; hold its serialized B result before send."""

    def __init__(self):
        self.ready = threading.Event()
        self.release = threading.Event()
        self.body = b""
        self._marker = B["text"].encode()

    def __call__(self, app):
        async def wrapped(scope, receive, send):
            async def hold(message):
                body = message.get("body", b"")
                if (message["type"] == "http.response.body" and self._marker in body
                        and not self.ready.is_set()):
                    # Server's SSE result frame is already serialized. Its trailing
                    # empty ASGI frame is not the useful cut for this race.
                    self.body = body
                    self.ready.set()
                    assert await anyio.to_thread.run_sync(self.release.wait, WAIT), "held response timed out"
                await send(message)

            await app(scope, receive, hold)

        return wrapped


def _result(response):
    assert response.status_code == 200, response.status_code
    if response.headers["content-type"].startswith("text/event-stream"):
        messages = [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]
        envelope, = [message for message in messages if "result" in message or "error" in message]
    else:
        envelope = response.json()
    assert "error" not in envelope, envelope
    result = envelope["result"]
    assert not (isinstance(result, dict) and result.get("isError")), result
    return result


def read_result(response):
    """Decode the JSON text and check structured data when the SDK sends it."""
    result = _result(response)
    content, = result["content"]
    assert content["type"] == "text"
    data = json.loads(content["text"])
    assert isinstance(data, dict)
    if "structuredContent" in result:
        assert result["structuredContent"] == data
    return data


class LabClient(TestClient):
    def rpc(self, method, params):
        # TestClient is called from a second thread for one in-flight request;
        # that request never overlaps with another call on this client.
        self.rpc_id += 1
        return self.post("/mcp", json=dict(jsonrpc="2.0", id=self.rpc_id, method=method, params=params))

    def tool(self, name, **arguments):
        return self.rpc("tools/call", dict(name=name, arguments=arguments))

    def fetch(self, *ids):
        return self.tool("kb_fetch", ids=list(ids))

    def connect_mcp(self):
        self.rpc_id = 0
        init = self.rpc("initialize", dict(
            protocolVersion="2025-06-18", capabilities={}, clientInfo=dict(name="offline-lab", version="1"),
        ))
        result = _result(init)
        assert result["serverInfo"]["name"] == "graphrag"
        self.headers["MCP-Protocol-Version"] = result["protocolVersion"]
        self.headers["Mcp-Session-Id"] = init.headers["mcp-session-id"]
        assert self.post("/mcp", json=dict(jsonrpc="2.0", method="notifications/initialized")).status_code == 202
        tools = _result(self.rpc("tools/list", {}))["tools"]
        assert any(tool["name"] == "kb_fetch" for tool in tools)


def _portal_options():
    if sys.platform != "win32":
        return {}

    import asyncio
    import _overlapped

    class OfflineProactor(asyncio.ProactorEventLoop):
        # TestClient's portal runs outside the main thread. Wake its IOCP
        # directly so Python 3.12 does not create a TCP socketpair on Windows.
        def _make_self_pipe(self):
            pass

        _close_self_pipe = _make_self_pipe
        _loop_self_reading = _make_self_pipe

        def _write_to_self(self):
            if not self.is_closed():
                # A non-null, unregistered OVERLAPPED tag is a wakeup, not I/O.
                _overlapped.PostQueuedCompletionStatus(self._proactor._iocp, 0, 0, 1)

    return {"loop_factory": OfflineProactor}


class RevocationLab:
    def __init__(self, mode, path, rid, backend, guard, revoke):
        self.mode, self.path, self.rid = mode, path, rid
        self.backend, self._guard, self._revoke = backend, guard, revoke

    def revoke(self, key):
        self._revoke(self.path, self.rid, key)

    @contextmanager
    def client(self, *, inner=None, seed_routes=False):
        """Boot a fresh server.app/guard/session on the same registry and corpus."""
        server = _load_mcp_source("server")
        try:
            assert server.orch.read_mode == self.mode
            server.orch.producer.orchestrator = server.orch
            if seed_routes:
                self.backend.seed_routes(server.l1)
            self.backend.observe_l1(server.l1)
            app = server.app if inner is None else inner(server.app)
            with LabClient(
                self._guard(app, self.path, self.rid), base_url="http://localhost:8765",
                backend_options=_portal_options(),
                headers={"Authorization": f"Bearer {TOKEN}", "Accept": "application/json, text/event-stream"},
            ) as client:
                client.connect_mcp()
                yield client
        finally:
            server.orch._pool.shutdown(wait=True)
            server.l1._conn.close()

    def assert_read(self, response, *rows):
        result = _result(response)
        assert all(content["type"] == "text" for content in result["content"])
        items = [json.loads(content["text"]) for content in result["content"]]
        assert items == list(rows)
        assert result.get("structuredContent", {"result": items}) == {"result": list(rows)}

    def assert_fetch_path(self, start, *ids):
        targets = ["neo4j", "clickhouse"]
        if self.mode == "kafka":
            targets += ["kafka:neo4j", "kafka:clickhouse"]
        assert Counter(self.backend.calls[start:]) == Counter((target, ids) for target in targets)

    def assert_route_calls(self, start, *, local, kafka=()):
        expected = [*local, *(kafka if self.mode == "kafka" else ())]
        assert Counter(self.backend.calls[start:]) == Counter(expected)

    def check_fetch(self, client, *rows):
        ids = tuple(row["id"] for row in rows)
        start = len(self.backend.calls)
        self.assert_read(client.fetch(*ids), *rows)
        self.assert_fetch_path(start, *ids)

    def assert_denied(self, response, *, additional_markers=(), no_calls_since=None, calls_through=None):
        markers = (*B.values(), *C.values(), TOKEN, AGENT, str(self.rid), self.path.name, *additional_markers)
        outgoing = response.content + b"\n" + b"\n".join(k + b": " + v for k, v in response.headers.raw)
        leaked = any(marker.encode() in outgoing for marker in markers)
        b_text_in_body = B["text"].encode() in response.content
        calls = 0 if no_calls_since is None else len(self.backend.calls[no_calls_since:calls_through])
        assert (response.status_code, leaked, calls) == (403, False, 0), (
            f"HTTP {response.status_code}; contains lab markers: {leaked}; B text in body: {b_text_in_body}; "
            f"unexpected backend calls: {calls}"
        )


@pytest.fixture(params=("direct", "kafka"))
def revocation_mcp(request, monkeypatch, tmp_path):
    """Fresh lab per mode; `client(inner=...)`, `revoke(id)`, `backend.rows/calls`."""
    monkeypatch.setitem(sys.modules, "tiktoken", None)
    for attr in ("bind", "connect", "connect_ex", "sendto"):
        monkeypatch.setattr(socket.socket, attr, _unexpected)
    monkeypatch.setattr(socket, "getaddrinfo", _unexpected)
    agents = tmp_path / "agents.yaml"
    agents.write_text(
        f"agents:\n  {AGENT}: {{token_env: REVOCATION_TEST_BEARER, scope: write, "
        "approval: client, trust: high, share_personal: true}\n", encoding="utf-8",
    )
    packs = tmp_path / "packs"
    packs.mkdir()
    for key, value in dict(
        REVOCATION_TEST_BEARER=TOKEN, AGENTS_CONFIG=str(agents), PACKS_DIR=str(packs),
        SQLITE_PATH=str(tmp_path / "local-l1.sqlite"), BL_KAFKA_TLS_DIR=str(tmp_path),
        KAFKA_BOOTSTRAP_SERVERS="synthetic.invalid:1", OLLAMA_URL="http://synthetic.invalid",
        QUERY_TIMEOUT_MS="3000", READ_MODE=request.param, FETCH_MAX_IDS="5", EMBED_DIM="4",
    ).items():
        monkeypatch.setenv(key, value)

    backend = _OfflineDB()
    _stub(monkeypatch, "chunking", chunk_document=_unexpected, detect_lang=_unexpected)
    _stub(monkeypatch, "db", DB=lambda: backend)
    _stub(monkeypatch, "common.embeddings", Embedder=lambda **_: SimpleNamespace(embed_one=backend.embed_one),
          check_model_digest=lambda *_: None)
    _stub(monkeypatch, "dlq_watcher", start_thread=lambda **_: None)
    _stub(monkeypatch, "confluent_kafka", Producer=_unexpected, Consumer=_unexpected)
    orch = _load_mcp_source("orchestrator")
    # The real constructor uses only these offline handles. Never start the
    # broker thread: flush pumps the real consume loop synchronously instead.
    broker = _OfflineBroker(backend)
    orch.Producer = orch.Consumer = lambda _config: broker
    orch.threading = SimpleNamespace(Event=threading.Event, Lock=threading.Lock,
                                     Thread=lambda **_: SimpleNamespace(start=lambda: None))
    monkeypatch.setitem(sys.modules, "orchestrator", orch)

    from common.revocation_lab import create, revoke
    from revocation_lab import guard

    path = tmp_path / "lab-revocation.sqlite"
    rid = create(path, independent=C.copy())
    return RevocationLab(request.param, path, rid, backend, guard, revoke)
