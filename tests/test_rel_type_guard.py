"""WRK-3: связь с мусорным типом не применяется, а уходит в DLQ; остальные применены."""
import json

from test_missing_endpoints import neo  # noqa: F401 — фикстура


def test_bad_rel_type_to_dlq(neo):  # noqa: F811
    mod, tx, reported = neo
    ev = {"op": "upsert", "batch_id": "B1", "correlation_id": "C1", "relations": [
        {"from": "e1", "rel": "USES", "to": "e2"},
        {"from": "e1", "rel": "хрень; DROP", "to": "e2"},
        {"from": "e3", "rel": "PART_OF", "to": "e1"},
    ]}
    mod.process_batch([ev])
    assert tx.merged == [("e1", "USES", "e2"), ("e3", "PART_OF", "e1")]
    assert len(reported) == 1
    assert reported[0]["rel"] == "хрень; DROP" and reported[0]["kind"] == "bad_rel_type"


def test_dlq_payload_kind(monkeypatch):
    from test_batch_order import _load_worker
    mod = _load_worker("worker_neo4j")
    sent = []

    class P:
        def produce(self, topic, key, value, callback):
            sent.append(json.loads(value))
            callback(None, None)
        def flush(self, t): pass
    monkeypatch.setattr(mod, "_dlq_producer", lambda: P())
    mod.report_missing_endpoints([
        {"from": "a", "rel": "bad rel", "to": "b", "batch_id": "B", "correlation_id": "C", "kind": "bad_rel_type"},
        {"from": "a", "rel": "USES", "to": "x", "batch_id": "B", "correlation_id": "C", "absent": ["x"]},
    ])
    kinds = sorted(p["failure"]["kind"] for p in sent)
    assert kinds == ["bad_rel_type", "missing_endpoints"]
    bad = next(p for p in sent if p["failure"]["kind"] == "bad_rel_type")
    assert bad["relations"] == [{"from": "a", "rel": "bad rel", "to": "b"}]
