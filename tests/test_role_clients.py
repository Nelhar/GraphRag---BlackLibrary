"""Offline profile isolation through the real Bearer/Streamable HTTP app."""

import json
import socket
import sqlite3
import sys
import threading
from collections import Counter
from contextlib import ExitStack, closing, nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from starlette.testclient import TestClient

from revocation_helpers import _load_mcp_source, _portal_options, _stub


ROLES = ("read", "write", "admin")
READ_TOOLS = {"kb_search", "kb_fetch", "kb_neighbors", "kb_stats", "kb_ingest_status"}
WRITE_TOOLS = {"kb_ingest_document", "kb_ingest_claim", "kb_ingest_image", "kb_link"}
PUBLIC = dict(id="lab-shared-id", title="lab-shared-title", source_uri=None, text="lab-shared-text")
PERSONAL = dict(id="lab-personal-id", title="lab-personal-title", source_uri=None, text="lab-personal-text")
IDS = [PUBLIC["id"], PERSONAL["id"]]
CLAIM = {"text": "lab-queued-claim", "origin": "llm"}
TARGET = {"claim_id": PERSONAL["id"]}


def _blocked(*_args, **_kwargs):
    raise AssertionError("unexpected I/O in the offline role lab")


def _block_sockets(monkeypatch):
    socket_init = socket.socket.__init__

    def local_wakeup_only(sock, family=-1, type=-1, proto=-1, fileno=None):
        # On POSIX asyncio uses an anonymous Unix socketpair to wake its loop.
        # On Windows _portal_options uses IOCP without opening any sockets.
        if sys.platform != "win32" and family == socket.AF_UNIX and fileno is not None:
            return socket_init(sock, family, type, proto, fileno)
        _blocked()

    monkeypatch.setattr(socket.socket, "__init__", local_wakeup_only)
    for attr in ("bind", "listen", "accept", "connect", "connect_ex", "sendto"):
        monkeypatch.setattr(socket.socket, attr, _blocked)
    for attr in ("getaddrinfo", "gethostbyname", "gethostbyname_ex", "gethostbyaddr", "getnameinfo"):
        monkeypatch.setattr(socket, attr, _blocked)


def _authorization(role):
    return f"Bearer synthetic-profile-{role}"


def _reply(response):
    assert response.status_code == 200, response.text
    if response.headers["content-type"].startswith("text/event-stream"):
        envelope, = [json.loads(line[6:]) for line in response.text.splitlines() if line.startswith("data: ")]
    else:
        envelope = response.json()
    assert envelope["jsonrpc"] == "2.0" and envelope["id"] == response.request_id
    assert "error" not in envelope, envelope
    return envelope["result"]


def _tool_data(response, *, rows=False):
    result = _reply(response)
    assert result.get("isError") is False, result
    assert all(part["type"] == "text" for part in result["content"])
    values = [json.loads(part["text"]) for part in result["content"]]
    if rows:
        assert result["structuredContent"] == {"result": values}
        return values
    data, = values
    # FastMCP emits text only for the tools annotated with a bare dict.
    assert isinstance(data, dict)
    if "structuredContent" in result:
        assert result["structuredContent"] == data
    return data


class _Client(TestClient):
    def rpc(self, method, params, *, headers=None):
        self.rpc_id += 1
        response = self.post("/mcp", headers=headers, json={
            "jsonrpc": "2.0", "id": self.rpc_id, "method": method, "params": params,
        })
        response.request_id = self.rpc_id
        return response

    def tool(self, name, arguments, *, headers=None):
        return self.rpc("tools/call", {"name": name, "arguments": arguments}, headers=headers)

    def connect_mcp(self):
        self.rpc_id = 0
        init = self.rpc("initialize", {
            "protocolVersion": "2025-06-18", "capabilities": {},
            "clientInfo": {"name": "synthetic-role-client", "version": "1"},
        })
        result = _reply(init)
        assert result["serverInfo"]["name"] == "graphrag"
        self.headers["MCP-Protocol-Version"] = result["protocolVersion"]
        self.headers["Mcp-Session-Id"] = init.headers["mcp-session-id"]
        notify = self.post("/mcp", json={"jsonrpc": "2.0", "method": "notifications/initialized"})
        assert notify.status_code == 202


class _Lab:
    def __init__(self, path):
        self.l1 = path / "l1.sqlite"
        self.fence = path / "fence.sqlite"
        self.calls = []
        self.wire = []
        self.entered = []

    @staticmethod
    def _query(path, sql, args=()):
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
            return conn.execute(sql, args).fetchall()

    def pending(self):
        return self._query(self.l1, "SELECT * FROM pending_writes ORDER BY id")

    def request_row(self, pid):
        (agent, tool, key, status, event, ledger), = self._query(self.l1, """
            SELECT agent, tool, key, status, event_json, ledger_json FROM pending_writes WHERE id = ?
        """, (pid,))
        return agent, tool, key, status, json.loads(event), json.loads(ledger)

    def applied(self):
        # Observe both databases independently of the application's connections.
        l1 = tuple(self._query(self.l1, f"SELECT * FROM {table} ORDER BY rowid") for table in (
            "l1_entries", "ingest_batches", "ingest_failures", "approval_jobs",
        ))
        fence = tuple(self._query(self.fence, f"SELECT * FROM {table} ORDER BY rowid") for table in (
            "fence_state", "deletion_operations", "arrivals", "rendezvous",
        ))
        return l1, fence, tuple(self.broker.mock_calls)

    def graph(self, statement, **params):
        from common.read_neo4j import _FETCH

        if statement == _FETCH:
            self.calls.append(("neo4j:fetch", tuple(params["ids"])))
            rows = {PUBLIC["id"]: dict(PUBLIC, origin="llm"), PERSONAL["id"]: dict(PERSONAL, origin="human")}
            return SimpleNamespace(data=lambda: [rows[id_] for id_ in params["ids"] if id_ in rows])
        if statement.startswith("MATCH (n:Claim {id: $id})") and "RETURN n.id AS id" in statement:
            key = params["id"]
            self.calls.append(("neo4j:preview", key))
            return SimpleNamespace(single=lambda: {"id": key} if key == PERSONAL["id"] else None)
        self.calls.append(("neo4j:unexpected",))
        _blocked()

    def chunks(self, statement, *, parameters):
        from common.read_clickhouse import _FETCH_SQL

        self.calls.append(("clickhouse:fetch", tuple(parameters.get("ids", ()))))
        assert statement == _FETCH_SQL
        return SimpleNamespace(column_names=(), result_rows=[])


@pytest.fixture
def role_lab(monkeypatch, tmp_path):
    _block_sockets(monkeypatch)
    from common.deletion_fence import Fence

    lab = _Lab(tmp_path)
    Fence.create(lab.fence)
    lab.generation = Fence(lab.fence).snapshot()
    agents = tmp_path / "agents.yaml"
    profiles = {}
    for role in ROLES:
        token_env = f"ROLE_LAB_{role.upper()}"
        monkeypatch.setenv(token_env, _authorization(role).removeprefix("Bearer "))
        profiles[f"lab-{role}"] = dict(token_env=token_env, scope=role, approval="queue",
                                       trust="low", share_personal=(role != "read"))
    agents.write_text(json.dumps({"agents": profiles}), encoding="utf-8")  # JSON is a subset of YAML.
    packs = tmp_path / "packs"
    packs.mkdir()
    for key, value in dict(
        AGENTS_CONFIG=str(agents), PACKS_DIR=str(packs), SQLITE_PATH=str(lab.l1),
        BL_DELETE_FENCE=str(lab.fence), BL_KAFKA_TLS_DIR=str(tmp_path),
        KAFKA_BOOTSTRAP_SERVERS="synthetic.invalid:1", OLLAMA_URL="http://synthetic.invalid",
        NEO4J_URI="bolt://synthetic.invalid:1", NEO4J_USER="synthetic", NEO4J_PASSWORD="",
        CLICKHOUSE_HOST="synthetic.invalid", CLICKHOUSE_USER="synthetic", CLICKHOUSE_PASSWORD="",
        EMBED_MODEL="synthetic-embedder", EMBED_DIM="4", READ_MODE="direct", FETCH_MAX_IDS="5",
        QUERY_TIMEOUT_MS="3000", RRF_K="20", SEARCH_FLOORS="", SEARCH_STRONG="",
    ).items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("BL_DELETE_PRIVATE_KEY_FILE", raising=False)

    graph = SimpleNamespace(session=lambda: nullcontext(SimpleNamespace(run=lab.graph)))
    _stub(monkeypatch, "neo4j", GraphDatabase=SimpleNamespace(driver=lambda *_a, **_kw: graph))
    _stub(monkeypatch, "clickhouse_connect", common=SimpleNamespace(set_setting=lambda *_: None),
          get_client=lambda **_: SimpleNamespace(query=lab.chunks, command=_blocked))
    lab.broker = Mock(spec_set=["produce", "flush", "list_topics"],
                      produce=Mock(side_effect=_blocked), flush=Mock(side_effect=_blocked),
                      list_topics=Mock(side_effect=_blocked))
    _stub(monkeypatch, "confluent_kafka", Producer=lambda _: lab.broker,
          Consumer=lambda _: SimpleNamespace(subscribe=lambda *_a, **_kw: None, poll=_blocked))
    _stub(monkeypatch, "common.embeddings", check_model_digest=lambda *_: None,
          Embedder=lambda **_: SimpleNamespace(embed_one=_blocked))
    _stub(monkeypatch, "chunking", chunk_document=_blocked, detect_lang=_blocked)
    _stub(monkeypatch, "dlq_watcher", start_thread=lambda **_: None)

    # Keep real DB methods and direct routing; only the transport handles and
    # broker thread are fake. Fresh imports avoid changing other test modules.
    monkeypatch.setitem(sys.modules, "db", _load_mcp_source("db"))
    orch = _load_mcp_source("orchestrator")
    orch.threading = SimpleNamespace(Event=threading.Event, Lock=threading.Lock,
                                     Thread=lambda **_: SimpleNamespace(start=lambda: None))
    monkeypatch.setitem(sys.modules, "orchestrator", orch)
    server = _load_mcp_source("server")
    mcp_app = server.app.app

    async def observe_mcp(scope, receive, send):
        if scope["type"] == "http":
            lab.entered.append(scope["path"])
        await mcp_app(scope, receive, send)

    async def observe_wire(scope, receive, send):
        if scope["type"] == "http":
            lab.wire.append(tuple(value.decode() for key, value in scope["headers"] if key == b"authorization"))
        await server.app(scope, receive, send)

    monkeypatch.setattr(server.app, "app", observe_mcp)
    try:
        with ExitStack() as stack:
            lab.clients = {}
            for role in ROLES:
                client = _Client(observe_wire, base_url="http://localhost:8765", backend_options=_portal_options(),
                                 headers={"Authorization": _authorization(role),
                                          "Accept": "application/json, text/event-stream"})
                if role == "read":
                    stack.enter_context(client)  # One lifespan for the one server.app.
                else:
                    client.portal = lab.clients["read"].portal
                    stack.callback(client.close)
                client.connect_mcp()
                lab.clients[role] = client
            assert len({client.headers["Mcp-Session-Id"] for client in lab.clients.values()}) == len(ROLES)
            yield lab
    finally:
        server.orch._pool.shutdown(wait=True)
        server.l1._conn.close()


def _fetch(lab, role, expected, *, headers=None):
    start = len(lab.calls)
    response = lab.clients[role].tool("kb_fetch", {"ids": IDS}, headers=headers)
    assert _tool_data(response, rows=True) == expected
    assert Counter(lab.calls[start:]) == Counter({
        ("neo4j:fetch", tuple(IDS)): 1, ("clickhouse:fetch", tuple(IDS)): 1,
    })


def _deny(lab, role, tool, arguments, reason):
    calls, pending, applied = list(lab.calls), lab.pending(), lab.applied()
    result = _reply(lab.clients[role].tool(tool, arguments))
    assert result.get("isError") is True, result
    part, = result["content"]
    assert part["type"] == "text" and reason in part["text"], result
    assert "structuredContent" not in result, result
    assert (lab.calls, lab.pending(), lab.applied()) == (calls, pending, applied)


def _queued_claim(lab, text):
    pending, applied, calls = lab.pending(), lab.applied(), list(lab.calls)
    result = _tool_data(lab.clients["write"].tool("kb_ingest_claim", {**CLAIM, "text": text}))
    pid, claim_id = result["pending_approval"], result["claim_id"]
    assert type(pid) is int and pid > 0 and text in result["preview"]
    agent, tool, key, status, event, ledger = lab.request_row(pid)
    assert (agent, tool, key, status) == ("lab-write", "kb_ingest_claim", claim_id, "pending")
    assert event["agent"] == agent and event["op"] == "upsert"
    assert event["claims"] == [{"claim_id": claim_id, "text": text, "confidence": None,
                                "origin": "llm", "derived_from": None}]
    assert ledger == {"source_id": None, "chunk_ids": [], "entity_ids": [], "claim_ids": [claim_id]}
    after = lab.pending()
    assert after[:-1] == pending and after[-1][0] == pid
    assert (lab.applied(), lab.calls) == (applied, calls)
    return pid


def test_catalog_and_personal_reads_follow_each_client(role_lab):
    lab = role_lab
    catalogs = {"read": READ_TOOLS, "write": READ_TOOLS | WRITE_TOOLS,
                "admin": READ_TOOLS | WRITE_TOOLS | {"kb_forget"}}
    assert lab.pending() == []
    applied = lab.applied()
    for role in ("read", "write", "read", "admin", "write", "read", "admin"):
        tools = _reply(lab.clients[role].rpc("tools/list", {}))["tools"]
        assert sorted(tool["name"] for tool in tools) == sorted(catalogs[role]), role
        _fetch(lab, role, [PUBLIC] if role == "read" else [PUBLIC, PERSONAL])
    assert (lab.pending(), lab.applied()) == ([], applied)


def test_known_names_are_checked_and_only_the_caller_owns_the_queue_request(role_lab):
    lab = role_lab
    _deny(lab, "read", "kb_ingest_claim", CLAIM, "не разрешена запись")
    write_pid = _queued_claim(lab, CLAIM["text"])
    _deny(lab, "read", "kb_ingest_claim", CLAIM, "не разрешена запись")
    for role in ("write", "read"):
        _deny(lab, role, "kb_forget", TARGET, "не разрешена удаление")

    pending, applied = lab.pending(), lab.applied()
    start = len(lab.calls)
    preview = _tool_data(lab.clients["admin"].tool("kb_forget", TARGET))
    assert preview["confirm_required"] is True
    assert preview["preview"] == {"found": True, "id": PERSONAL["id"], "label": "Claim"}
    assert "pending_approval" not in preview and preview["confirmation"]
    assert lab.calls[start:] == [("neo4j:preview", PERSONAL["id"])]
    assert (lab.pending(), lab.applied()) == (pending, applied)

    confirmed = {**TARGET, "confirm": True, "confirmation": preview["confirmation"]}
    for role in ("write", "read"):
        _deny(lab, role, "kb_forget", confirmed, "не разрешена удаление")
    start = len(lab.calls)
    request = _tool_data(lab.clients["admin"].tool("kb_forget", confirmed))
    pid = request["pending_approval"]
    assert type(pid) is int and pid > 0 and pid != write_pid
    assert PERSONAL["id"] in request["preview"]
    agent, tool, key, status, event, ledger = lab.request_row(pid)
    assert (agent, tool, key, status) == ("lab-admin", "kb_forget", PERSONAL["id"], "pending")
    assert event["agent"] == agent and event["op"] == "delete" and ledger is None
    assert (event["delete_kind"], event["delete_ids"], event["generation"]) == ("Claim", [key], lab.generation)
    assert "delete_signature" not in event
    after = lab.pending()
    assert after[:-1] == pending and after[-1][0] == pid
    assert lab.calls[start:] == [("neo4j:preview", key)] and lab.applied() == applied

    _queued_claim(lab, "lab-queued-claim-after-admin")
    _deny(lab, "read", "kb_ingest_claim", CLAIM, "не разрешена запись")
    _fetch(lab, "admin", [PUBLIC, PERSONAL])  # The target is still readable by its authorized client.
    assert lab.applied() == applied


@pytest.mark.parametrize("order", [("read", "write"), ("write", "read")],
                         ids=["read-then-write", "write-then-read"])
def test_ambiguous_authorization_is_rejected_before_mcp(role_lab, order):
    lab = role_lab
    pending, applied = lab.pending(), lab.applied()
    entered = len(lab.entered)
    _fetch(lab, "read", [PUBLIC])  # Same established session, one valid Bearer header.
    assert lab.wire[-1] == (_authorization("read"),) and lab.entered[entered:] == ["/mcp"]
    assert (lab.pending(), lab.applied()) == (pending, applied)

    calls, entered = len(lab.calls), len(lab.entered)
    expected_values = tuple(_authorization(role) for role in order)
    response = lab.clients["read"].tool("kb_fetch", {"ids": IDS}, headers=[
        ("Authorization", value) for value in expected_values
    ])
    # Check ASGI input, not a joined HTTPX header string or just client setup.
    assert lab.wire[-1] == expected_values
    observed = (response.status_code, response.headers.get_list("WWW-Authenticate"),
                len(lab.entered) - entered, len(lab.calls) - calls)
    unchanged = (lab.pending(), lab.applied()) == (pending, applied)
    assert (observed, unchanged) == ((401, ["Bearer"], 0, 0), True), (
        f"(HTTP, challenge, MCP entries, backend calls)={observed}; state unchanged={unchanged}"
    )
    assert response.json() == {"error": "unauthorized"}
