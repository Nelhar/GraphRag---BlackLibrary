"""T2.2: классификатор шума и проброс флага (аудит A9)."""

from test_batch_order import FakeEmbedder, FakeSession, FakeTx, _load_worker

from common.quality import classify

PROSE = ("A service-level agreement (SLA) is a contractual agreement about how well the organization "
         "must deliver its services. You cannot offer a better SLA than the worst of your dependencies.")


def test_prose_ok():
    assert classify(PROSE) == "ok"


def test_tiny():
    assert classify("Business Process Model and Notation (BPMN), v2.0.2 xiii") == "tiny"


def test_toc():
    t = "4.9 Slow Responses . . . . . . . . . 100\n4.10 SLA Inversion . . . . . . . . 102\n" + PROSE
    assert classify(t) == "toc"


def test_index():
    t = ("Cascading Failures, 65–67 and timeouts, 26, 34 Capacity, 97f, 96–99 Chain Reactions, 61–64 "
         "Circuit Breaker, 95, 98, 102 Costs, 162, 169–172 Database, 196–198, 201 Deadlocks, 44, 58, 71")
    assert classify(t) == "index"


def test_content_mentioning_credit_card_or_license_is_ok():
    # одно юридическое слово или «credit card» в тексте книги — содержание, не шум
    assert classify("The payment service validates the credit card before charging. " + PROSE) == "ok"
    assert classify("The software is licensed per core, which changes capacity planning. " + PROSE) == "ok"


def test_legal_front_matter():
    t = ("Copyright 2013 Object Management Group. All rights reserved. The copyright holders grant a "
         "license; DISCLAIMER OF WARRANTY — the specification is provided as is. " + PROSE)
    assert classify(t) == "boilerplate"


def test_diagram_labels_are_not_nav():
    t = "\n".join(["Send Message", "Decision?", "No", "Yes", "Receive Message", "Participant B",
                   "Participant C", "M1", "M2", "M3", "Gateway", "End Event", "Start"]) + "\n" + PROSE
    assert classify(t) == "ok"


def test_neo4j_applies_chunk_quality_event(monkeypatch):
    mod = _load_worker("worker_neo4j")
    names = {getattr(mod, n): n for n in dir(mod) if n.startswith(("_UPSERT_", "_DELETE_", "_MERGE_", "_SET_"))}
    tx = FakeTx(names)

    class Driver:
        def session(self):
            return FakeSession(tx, ordinary=True)

    monkeypatch.setattr(mod, "driver", lambda: Driver())
    monkeypatch.setattr(mod, "embedder", lambda: FakeEmbedder())
    mod.process_batch([{"op": "upsert", "chunk_quality": [{"chunk_id": "c1", "quality": "toc"}]}])
    assert tx.log == ["_SET_CHUNK_QUALITY"]
