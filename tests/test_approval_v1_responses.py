"""T03b-v1/T13: exercise production tool response bodies without server startup."""
import ast
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from agents import Agent, current_agent
from approval import Rejected, claim_origin, submit
from common.ids import make_id, normalize
from common.sections import assign_sections
from l1 import L1Store as L1

from test_approval_delivery import ledger_snapshot, sql, utc_now


SERVER = Path(__file__).resolve().parents[1] / "mcp" / "server.py"


@pytest.fixture
def v1(tmp_path):
    path = str(tmp_path / "v1.db")
    db = L1(path, 4)
    ch, sent = {}, []
    seq = iter(range(1, 10))

    def new_ids():
        n = next(seq)
        return f"correlation-{n}", f"batch-{n}"

    def publish(topic, *, key, event):
        assert topic == "graphrag.ingest.v1"
        sent.append((key, event))

    # Only the tool bodies and their helpers: importing server.py would start
    # background workers, open production-style connections and load models.
    selected = {"_publish", "_submit", "_ledger", "kb_ingest_claim", "kb_ingest_document", "kb_ingest_status"}
    tree = ast.parse(SERVER.read_text(encoding="utf-8"), filename=str(SERVER))
    functions = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name in selected]
    assert {node.name for node in functions} == selected
    for node in functions:
        node.decorator_list = []  # Auth/scope and HTTP wiring have their own tests.
    ns = dict(l1=db, current_agent=current_agent, claim_origin=claim_origin, submit=submit,
              make_id=make_id, normalize=normalize, assign_sections=assign_sections,
              _new_ids=new_ids, _now=utc_now, mcp=None, orch=SimpleNamespace(publish_ingest=publish),
              chunk_document=lambda text: [text], detect_lang=lambda _text: "mixed",
              pack_registry=SimpleNamespace(get=lambda _pack: object()),
              db=SimpleNamespace(existing_chunk_ids=lambda ids: set(ids) & ch.keys(),
                                 existing_entity_claim_ids=lambda _ids: set()))
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(SERVER), "exec"), ns)
    return ns, db, ch, sent, path


@pytest.mark.parametrize("mode,answer,expect", [("client", None, "direct"), ("elicit", True, "direct"),
                                              ("elicit", False, "refused"), ("elicit", None, "pending"),
                                              ("queue", None, "pending")])
def test_t13_v1_write_responses(v1, mode, answer, expect):
    ns, db, _, sent, path = v1
    asked = []
    ns["elicit_approve"] = lambda _mcp, msg: asked.append(msg) or answer
    token = current_agent.set(Agent("writer", "write", mode, "high", True))
    try:
        if expect == "refused":
            with pytest.raises(Rejected):
                ns["kb_ingest_claim"]("compatible synthetic claim")
        else:
            result = json.loads(json.dumps(ns["kb_ingest_claim"]("compatible synthetic claim")))
    finally:
        current_agent.reset(token)
    assert len(asked) == int(mode == "elicit")
    pending = db.pending_list(status=None)
    if expect == "direct":
        key, event = sent[0]
        assert len(sent) == 1 and pending == []
        assert result == {"claim_id": key}
        assert event["agent"] == "writer" and db.ledger_get(event["batch_id"])["agent"] == "writer"
    elif expect == "pending":
        assert sent == [] and ledger_snapshot(path) == []
        (row,) = pending
        assert set(result) == {"pending_approval", "preview", "notice", "claim_id"}
        assert result["pending_approval"] == row["id"] and result["claim_id"] == row["key"]
        assert result["preview"] == row["preview"] and f"approve {row['id']}" in result["notice"]
        assert row["agent"] == "writer" and row["status"] == "pending"
    else:
        assert sent == [] and pending == [] and ledger_snapshot(path) == []


def test_t03b_v1_one_clickhouse_chunk_same_id_after_title_only_change(v1):
    ns, db, ch, sent, path = v1
    uri, text = "synthetic://chapter", "unchanged content"
    token = current_agent.set(Agent("writer", "write", "client", "high", True))
    try:
        original = ns["kb_ingest_document"](uri, text, title="Original")
        _, event = sent[-1]
        assert event["entities"] == [] and event["relations"] == []
        (chunk,) = event["chunks"]
        ch[chunk["chunk_id"]] = event["source"]["title"]  # Only ClickHouse caught up.
        first = ns["kb_ingest_status"](original["batch_id"])
        changed = ns["kb_ingest_document"](uri, text, title="Corrected")
        _, revision = sent[-1]
        second = ns["kb_ingest_status"](changed["batch_id"])
    finally:
        current_agent.reset(token)

    assert original == {"batch_id": event["batch_id"], "chunks_queued": 1}
    assert changed == {"batch_id": revision["batch_id"], "chunks_queued": 1}
    assert original["batch_id"] != changed["batch_id"]
    assert revision["source"] == dict(event["source"], title="Corrected")
    assert revision["chunks"] == [chunk] and revision["entities"] == revision["relations"] == []
    assert ch == {chunk["chunk_id"]: "Original"}  # The corrected metadata did not arrive.
    for result, write in [(first, original), (second, changed)]:
        assert result == {"batch_id": write["batch_id"], "done": 1, "pending": 0, "failed": 0, "agent": "writer"}
    # The exact v1 shape is a counter, not a graph/revision readiness signal or permission.
    assert len(sent) == len(ledger_snapshot(path)) == 2
    assert all(event["op"] == "upsert" for _, event in sent) and db.pending_list() == []


def test_t13_unavailable_ledger_does_not_invent_status(v1):
    ns, _, _, sent, path = v1
    with pytest.raises(ValueError, match="missing-batch"):
        ns["kb_ingest_status"]("missing-batch")
    # Real SQLite fault: an unavailable local ledger cannot produce success counters.
    import sqlite3
    sql(path, "DROP TABLE ingest_batches")
    with pytest.raises((sqlite3.DatabaseError, RuntimeError, ValueError)):
        ns["kb_ingest_status"]("missing-batch")
    assert sent == []
