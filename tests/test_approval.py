"""MCP-3: подтверждение записи сервером, очередь pending_writes, share_personal."""
import importlib.util
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.routing import Mount
from starlette.testclient import TestClient

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from agents import Agent, current_agent
import approval
from approval import Rejected, hide_personal, is_personal, submit
from auth import BearerAuth
from toolctx import elicit_approve, make_threaded

ROOT = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("mcp_l1", ROOT / "mcp/l1.py")
l1mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(l1mod)

CLIENT = Agent("claude", "admin", "client", "high", True)
QUEUE = Agent("gemini", "write", "queue", "medium", True)
ELICIT = Agent("codex", "write", "elicit", "medium", True)
PRIVATE = Agent("cc-deepseek", "write", "queue", "medium", False)
EV = {"batch_id": "b1", "op": "upsert"}
LEDGER = {"source_id": None, "chunk_ids": [], "entity_ids": [], "claim_ids": ["c1"]}


def _now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Bus:
    def __init__(self, answer=None):
        self.published, self.queued, self.asked, self.answer = [], [], [], answer

    def kw(self):
        return {"publish": lambda k, e, l: self.published.append((k, e, l)),
                "enqueue": lambda *a: self.queued.append(a) or len(self.queued),
                "elicit": lambda m: self.asked.append(m) or self.answer}


def test_client_publishes_as_before():
    bus = Bus()
    assert submit(CLIENT, "kb_ingest_claim", "k", EV, LEDGER, "p", **bus.kw()) is None
    assert bus.published == [("k", EV, LEDGER)] and not bus.queued and not bus.asked


def test_queue_does_not_publish():
    bus = Bus()
    res = submit(QUEUE, "kb_ingest_claim", "k", EV, LEDGER, "мысль", **bus.kw())
    assert not bus.published and not bus.asked
    assert bus.queued == [("gemini", "kb_ingest_claim", "k", EV, LEDGER, "мысль")]
    assert res["pending_approval"] == 1 and res["preview"] == "мысль"
    assert "scripts/approve.sh approve 1" in res["notice"]


@pytest.mark.parametrize("answer,published,queued", [(True, 1, 0), (None, 0, 1)])
def test_elicit(answer, published, queued):
    bus = Bus(answer)
    submit(ELICIT, "kb_link", "k", EV, None, "связь", **bus.kw())
    assert len(bus.asked) == 1 and "codex" in bus.asked[0] and "связь" in bus.asked[0]
    assert (len(bus.published), len(bus.queued)) == (published, queued)


def test_elicit_rejected():
    bus = Bus(False)
    with pytest.raises(Rejected, match="отклонена человеком"):
        submit(ELICIT, "kb_link", "k", EV, None, "связь", **bus.kw())
    assert not bus.published and not bus.queued


def test_personal_filter():
    items = [{"id": "e", "origin": None}, {"id": "llm", "origin": "llm"},
             {"id": "human", "origin": "human"}, {"id": "unknown", "origin": ""}]
    assert [i["id"] for i in hide_personal(PRIVATE, items)] == ["e", "llm"]
    assert hide_personal(QUEUE, items) == items
    assert is_personal("human") and is_personal("") and not is_personal(None) and not is_personal("llm")


def test_pending_journal(tmp_path):
    l1 = l1mod.L1Store(str(tmp_path / "l1.db"), 4)
    a = l1.pending_add("gemini", "kb_ingest_claim", "k", EV, LEDGER, "p1")
    b = l1.pending_add("codex", "kb_link", "k2", EV, LEDGER, "p2")
    assert [p["id"] for p in l1.pending_list()] == [a, b]
    assert l1.pending_decide(a, "rejected", "не надо") == 1
    def forbidden(*_args):
        pytest.fail("решённую запись нельзя публиковать повторно")

    with pytest.raises(ValueError):
        approval.approve_pending_v1(l1, a, forbidden, lambda: ("c", "b"), _now)
    l1._conn.execute("UPDATE pending_writes SET created_at = datetime('now', '-25 hours') WHERE id = ?", (b,))
    assert l1.pending_list() == []                                # истекла через 24 ч
    assert l1.pending_get(b)["status"] == "expired"
    with pytest.raises(ValueError):
        approval.approve_pending_v1(l1, b, forbidden, lambda: ("c", "b"), _now)
    assert l1.pending_get(a)["reason"] == "не надо"


def test_elicit_unsupported_client_goes_to_queue():
    """Клиент без capabilities.elicitation → elicit_approve None → очередь."""
    mcp = FastMCP("t", stateless_http=True, json_response=True,
                  transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    threaded, _ = make_threaded(mcp)
    bus = Bus()

    @mcp.tool()
    @threaded("write")
    def write_it() -> dict:
        """тестовая запись"""
        return submit(current_agent.get(), "write_it", "k", EV, None, "p", publish=bus.kw()["publish"],
                      enqueue=bus.kw()["enqueue"], elicit=lambda m: elicit_approve(mcp, m))

    @asynccontextmanager
    async def lifespan(_app):
        async with mcp.session_manager.run():
            yield
    app = BearerAuth(Starlette(routes=[Mount("/", app=mcp.streamable_http_app())], lifespan=lifespan),
                     {"codex": (ELICIT, "tok")})
    with TestClient(app) as c:
        r = c.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": "tools/call",
                                 "params": {"name": "write_it", "arguments": {}}},
                   headers={"Authorization": "Bearer tok", "Accept": "application/json, text/event-stream"})
    res = r.json()["result"]
    assert not res.get("isError"), res
    assert '"pending_approval":1' in res["content"][0]["text"].replace(" ", "")
    assert not bus.published and len(bus.queued) == 1


def test_approve_pending_republishes_fresh(tmp_path):
    l1 = l1mod.L1Store(str(tmp_path / "l1.db"), 4)
    old = {"v": 1, "batch_id": "old-b", "correlation_id": "old-c", "ts": "2026-01-01T00:00:00Z",
           "op": "upsert", "claims": [{"claim_id": "c1"}]}
    pid = l1.pending_add("gemini", "kb_ingest_claim", "c1", old, LEDGER, "p")
    sent = []
    timestamp = _now()
    res = approval.approve_pending_v1(l1, pid, lambda k, e: sent.append((k, e)),
                                      lambda: ("new-c", "new-b"), lambda: timestamp)
    assert res == {"approved": pid, "batch_id": "new-b", "agent": "gemini", "tool": "kb_ingest_claim"}
    (key, ev), = sent
    assert key == "c1" and ev["batch_id"] == "new-b" and ev["correlation_id"] == "new-c"
    assert ev["ts"] == timestamp and ev["ts"] != old["ts"] and ev["claims"] == old["claims"]
    assert l1.ledger_get("new-b")["claim_ids"] == ["c1"]
    assert l1.pending_get(pid)["status"] == "approved"
    assert approval.approve_pending_v1(l1, pid, lambda k, e: sent.append(1),
                                       lambda: ("a", "b"), _now) == res
    assert len(sent) == 1
    assert l1.ledger_get("b") is None


def test_approve_failed_publish_keeps_approved_delivery_uncertain(tmp_path):
    path = str(tmp_path / "l1.db")
    l1 = l1mod.L1Store(path, 4)
    pid = l1.pending_add("gemini", "kb_link", "k", EV, None, "p")
    sent = []

    def boom(k, e):
        sent.append((k, e))
        raise RuntimeError("брокер не подтвердил")

    with pytest.raises(RuntimeError):
        approval.approve_pending_v1(l1, pid, boom, lambda: ("c", "b"), _now)
    fresh = l1mod.L1Store(path, 4)
    assert fresh.pending_get(pid)["status"] == "approved"
    job = fresh.approval_job(pid)
    assert job["state"] in {"unknown", "sending"}
    assert (job["batch_id"], job["correlation_id"]) == ("b", "c")
    assert fresh.ledger_get("b") is None
    with pytest.raises(RuntimeError):
        approval.approve_pending_v1(fresh, pid, boom, lambda: ("different-c", "different-b"), _now)
    assert len(sent) == 1 and sent[0][0] == "k"
    assert fresh.approval_job(pid) == job


def test_event_gets_agent_and_ledger_agent(tmp_path):
    bus = Bus()
    ev = dict(EV)
    submit(QUEUE, "kb_ingest_claim", "k", ev, LEDGER, "p", **bus.kw())
    assert bus.queued[0][3]["agent"] == "gemini"
    ev2 = dict(EV)
    submit(CLIENT, "kb_link", "k", ev2, None, "p", **bus.kw())
    assert bus.published[0][1]["agent"] == "claude"
    l1 = l1mod.L1Store(str(tmp_path / "l1.db"), 4)
    pid = l1.pending_add("gemini", "kb_ingest_claim", "c1", EV, LEDGER, "p")
    res = approval.approve_pending_v1(l1, pid, lambda k, e: None, lambda: ("c", "b"), _now)
    assert l1.ledger_get(res["batch_id"])["agent"] == "gemini"


def test_claim_origin_by_trust():
    assert approval.claim_origin(CLIENT, "human") == ("human", None)
    origin, notice = approval.claim_origin(QUEUE, "human")
    assert origin == "llm" and "gemini" in notice
    assert approval.claim_origin(QUEUE, "llm") == ("llm", None)


def test_ledger_agent_migration(tmp_path):
    import sqlite3
    db = tmp_path / "l1.db"
    old = sqlite3.connect(db)   # журнал партий до MCP-4 — без колонки agent
    old.execute("CREATE TABLE ingest_batches (batch_id TEXT PRIMARY KEY, source_id TEXT, chunk_ids TEXT NOT NULL, "
                "entity_ids TEXT NOT NULL, claim_ids TEXT NOT NULL, queued_at TEXT DEFAULT (datetime('now')))")
    old.execute("INSERT INTO ingest_batches VALUES ('b0', 's', '[]', '[]', '[]', datetime('now'))")
    old.commit(); old.close()
    l1 = l1mod.L1Store(str(db), 4)
    assert l1.ledger_get("b0")["agent"] is None
    l1.ledger_put("b1", "s", [], [], [], "codex")
    assert l1.ledger_get("b1")["agent"] == "codex"
