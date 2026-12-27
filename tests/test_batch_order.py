"""A1: операции батча применяются строго по порядку событий.
Раньше все delete выполнялись после всех insert, и «перезалить документ»
(kb_forget + kb_ingest_document в одном батче) стирал новые данные."""
import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
WORKERS = ROOT / "workers"


def _load_worker(name: str):
    # Воркеры импортируют соседние модули по короткому имени (как в образе).
    sys.path.insert(0, str(WORKERS))
    try:
        spec = importlib.util.spec_from_file_location(f"test_{name}", WORKERS / f"{name}.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod
    finally:
        sys.path.remove(str(WORKERS))


class FakeEmbedder:
    def embed_batch(self, texts):
        return [[0.0] * 4 for _ in texts]


def upsert(sid, text="t"):
    return {"op": "upsert", "source": {"source_id": sid, "uri": f"kb://{sid}", "title": sid, "pack": "p"},
            "chunks": [{"chunk_id": f"{sid}-{text}", "index": 0, "text": text}],
            "entities": [{"entity_id": f"e-{sid}", "name": sid, "kind": "concept"}]}


def delete(sid):
    return {"op": "delete", "source": {"source_id": sid}}


# ---------- ClickHouse ----------

class FakeCH:
    def __init__(self):
        self.calls = []

    def insert(self, table, data, column_names):
        self.calls.append(("insert", [row[column_names.index("source_id")] for row in data]))

    def command(self, sql, parameters):
        assert "mutations_sync = 2" in sql
        self.calls.append(("delete", parameters["source_id"]))


@pytest.fixture
def ch(monkeypatch):
    mod = _load_worker("worker_clickhouse")
    fake = FakeCH()
    monkeypatch.setattr(mod, "client", lambda: fake)
    monkeypatch.setattr(mod, "embedder", lambda: FakeEmbedder())
    return mod, fake


def test_ch_reingest_upsert_delete_upsert(ch):
    mod, fake = ch
    mod.process_batch([upsert("A", "old"), delete("A"), upsert("A", "new")])
    assert fake.calls == [("insert", ["A"]), ("delete", "A"), ("insert", ["A"])]


def test_ch_delete_then_upsert(ch):
    mod, fake = ch
    mod.process_batch([delete("A"), upsert("A")])
    assert fake.calls == [("delete", "A"), ("insert", ["A"])]


def test_ch_consecutive_upserts_merged(ch):
    mod, fake = ch
    mod.process_batch([upsert("A"), upsert("B"), delete("B")])
    assert fake.calls == [("insert", ["A", "B"]), ("delete", "B")]


# ---------- Neo4j ----------

class FakeTx:
    def __init__(self, names):
        self.names, self.log = names, []

    def run(self, query, **kw):
        self.log.append(self.names.get(query, "?"))


class FakeSession:
    def __init__(self, tx):
        self.tx = tx

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute_write(self, fn):
        fn(self.tx)


@pytest.fixture
def neo(monkeypatch):
    mod = _load_worker("worker_neo4j")
    names = {getattr(mod, n): n for n in dir(mod) if n.startswith(("_UPSERT_", "_DELETE_", "_MERGE_"))}
    tx = FakeTx(names)

    class Driver:
        def session(self):
            return FakeSession(tx)

    monkeypatch.setattr(mod, "driver", lambda: Driver())
    monkeypatch.setattr(mod, "embedder", lambda: FakeEmbedder())
    return mod, tx


UPSERT_Q = ["_UPSERT_SOURCES", "_UPSERT_CHUNKS", "_UPSERT_ENTITIES"]


def test_neo_reingest_upsert_delete_upsert(neo):
    mod, tx = neo
    mod.process_batch([upsert("A", "old"), delete("A"), upsert("A", "new")])
    assert tx.log == UPSERT_Q + ["_DELETE_SOURCE"] + UPSERT_Q


def test_neo_delete_then_upsert(neo):
    mod, tx = neo
    mod.process_batch([delete("A"), upsert("A")])
    assert tx.log == ["_DELETE_SOURCE"] + UPSERT_Q


def test_neo_consecutive_upserts_merged(neo):
    mod, tx = neo
    mod.process_batch([upsert("A"), upsert("B"), delete("B")])
    assert tx.log == UPSERT_Q + ["_DELETE_SOURCE"]


def test_segment_ops_shape():
    sys.path.insert(0, str(WORKERS))
    try:
        from kafka_worker import segment_ops
    finally:
        sys.path.remove(str(WORKERS))
    segs = segment_ops([upsert("A"), upsert("B"), delete("B"), delete("C"), upsert("D")])
    assert [(op, len(evs)) for op, evs in segs] == [("upsert", 2), ("delete", 1), ("delete", 1), ("upsert", 1)]
