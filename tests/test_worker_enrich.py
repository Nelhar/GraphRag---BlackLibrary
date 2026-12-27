"""T3.2: worker-enrich строит NEXT и MENTIONS теми же функциями, что пересборка."""
import pytest

from test_batch_order import _load_worker


@pytest.fixture
def we(monkeypatch):
    mod = _load_worker("worker_enrich")
    # сущность «Bulkhead» без спецификации: имя → матчер, scope all
    monkeypatch.setattr(mod, "target", lambda force=False: {
        "Bulkhead": {"id": "E1", "name": "Bulkhead", "aliases": [], "match": None,
                     "scope": "all", "source_ids": set()}})
    monkeypatch.setattr(mod, "_neighbours", lambda sid, idx: dict(mod._recent.get(sid, {})))
    mod._recent.clear()
    sent = []

    class P:
        def produce(self, topic, key, value, callback):
            callback(None, None)
            sent.append((key.decode(), __import__("json").loads(value)))

        def flush(self, t):
            return 0

    monkeypatch.setattr(mod, "producer", lambda: P())
    return mod, sent


def ev(sid, idxs, text="The Bulkhead pattern isolates failures between pools of resources, so that one "
       "exhausted dependency cannot take down the whole system."):
    return {"op": "upsert", "origin": "human", "batch_id": "B",
            "source": {"source_id": sid, "uri": "u", "title": "t"},
            "chunks": [{"chunk_id": f"{sid}-{i}", "index": i, "text": text} for i in idxs]}


def rels(sent):
    return sorted((r["from"], r["rel"], r["to"]) for _, body in sent for r in body["relations"])


def test_next_and_mentions_within_event(we):
    mod, sent = we
    mod.process_batch([ev("S", [0, 1, 2])])
    assert ("S-0", "NEXT", "S-1") in rels(sent) and ("S-1", "NEXT", "S-2") in rels(sent)
    assert ("S-0", "MENTIONS", "E1") in rels(sent)
    assert sent[0][0] == "S" and sent[0][1]["origin"] == "enrich"   # ключ = source_id


def test_next_bridges_to_previous_event(we):
    mod, sent = we
    mod.process_batch([ev("S", [0, 1])])
    sent.clear()
    mod.process_batch([ev("S", [2, 3])])
    assert ("S-1", "NEXT", "S-2") in rels(sent)


def test_no_next_across_gap(we):
    mod, sent = we
    mod.process_batch([ev("S", [0])])
    sent.clear()
    mod.process_batch([ev("S", [5])])
    assert not [r for r in rels(sent) if r[1] == "NEXT"]


def test_noise_chunk_gets_no_mentions(we):
    mod, sent = we
    toc = "Bulkhead . . . . . . . 98\nCircuit Breaker . . . . . . . 95\n" + "x" * 80
    mod.process_batch([ev("S", [0], text=toc)])
    assert not [r for r in rels(sent) if r[1] == "MENTIONS"]


def test_own_and_delete_events_ignored(we):
    mod, sent = we
    own = ev("S", [0]); own["origin"] = "enrich"
    mod.process_batch([own, {"op": "delete", "source": {"source_id": "S"}}, {"op": "upsert", "relations": []}])
    assert sent == []


def test_published_events_signed_enrich(we):
    """WRK-4: события worker-enrich подписаны agent=enrich → created_by рёбер."""
    mod, sent = we
    mod.process_batch([ev("S", [0, 1])])
    assert sent and all(body["agent"] == "enrich" for _, body in sent)


def test_own_events_ignored_by_agent(we):
    mod, sent = we
    own = ev("S", [0]); own["agent"] = "enrich"
    mod.process_batch([own])
    assert sent == []
