"""A15: связь с несуществующим концом не теряется молча — применяются
остальные, потерянные уходят в DLQ отчётом, событие целиком не падает."""
import pytest

from test_batch_order import FakeEmbedder, _load_worker


class Rec:
    def __init__(self, ids):
        self._ids = ids

    def single(self):
        return {"ids": self._ids}


class Tx:
    def __init__(self, mod, existing):
        self.mod, self.existing, self.merged, self.log = mod, set(existing), [], []

    def run(self, query, **kw):
        if query is self.mod._EXISTING_IDS:
            return Rec([i for i in kw["ids"] if i in self.existing])
        if query is self.mod._MERGE_RELATIONS:
            self.merged = [(r["from"], r["rel"], r["to"]) for r in kw["rows"]]
        self.log.append(query)


@pytest.fixture
def neo(monkeypatch):
    mod = _load_worker("worker_neo4j")
    tx = Tx(mod, existing={"e1", "e2", "e3", "c-src"})
    reported = []

    class Session:
        def __enter__(self): return self
        def __exit__(self, *a): return False
        def execute_write(self, fn): return fn(tx)

    class Driver:
        def session(self): return Session()

    monkeypatch.setattr(mod, "driver", lambda: Driver())
    monkeypatch.setattr(mod, "embedder", lambda: FakeEmbedder())
    monkeypatch.setattr(mod, "report_missing_endpoints", reported.extend)
    return mod, tx, reported


def test_one_of_three_relations_missing(neo):
    mod, tx, reported = neo
    ev = {"op": "upsert", "batch_id": "B1", "correlation_id": "C1", "relations": [
        {"from": "e1", "rel": "USES", "to": "e2"},
        {"from": "e2", "rel": "REQUIRES", "to": "GHOST"},
        {"from": "e3", "rel": "PART_OF", "to": "e1"},
    ]}
    mod.process_batch([ev])
    assert tx.merged == [("e1", "USES", "e2"), ("e3", "PART_OF", "e1")]
    assert len(reported) == 1
    assert reported[0]["to"] == "GHOST" and reported[0]["absent"] == ["GHOST"] and reported[0]["batch_id"] == "B1"


def test_claim_derived_from_missing(neo):
    mod, tx, reported = neo
    ev = {"op": "upsert", "batch_id": "B2", "claims": [
        {"claim_id": "cl1", "text": "ок", "derived_from": "c-src"},
        {"claim_id": "cl2", "text": "потерян", "derived_from": "NOWHERE"},
    ]}
    mod.process_batch([ev])
    assert [(m["from"], m["rel"], m["to"]) for m in reported] == [("cl2", "DERIVED_FROM", "NOWHERE")]
    assert mod._UPSERT_CLAIMS in tx.log  # сами утверждения записаны


def test_all_present_nothing_reported(neo):
    mod, tx, reported = neo
    mod.process_batch([{"op": "upsert", "relations": [{"from": "e1", "rel": "USES", "to": "e2"}]}])
    assert tx.merged == [("e1", "USES", "e2")] and reported == []
