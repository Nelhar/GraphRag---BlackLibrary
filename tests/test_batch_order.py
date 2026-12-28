"""A1: операции батча применяются строго по порядку событий.
Раньше все delete выполнялись после всех insert, и «перезалить документ»
(kb_forget + kb_ingest_document в одном батче) стирал новые данные."""
import importlib.util
import sys
from pathlib import Path

import pytest
from neo4j.exceptions import ServiceUnavailable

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

    def request(self, method, url, *, fields, headers, retries, redirect, preload_content):
        from urllib3.response import HTTPResponse

        assert method == "POST" and retries is False and redirect is False and preload_content
        assert "source_id = {source_id:String}" in fields["query"]
        assert "mutations_sync = 2" in fields["query"]
        self.calls.append(("delete", fields["param_source_id"]))
        return HTTPResponse(status=200)


@pytest.fixture
def ch(monkeypatch):
    mod = _load_worker("worker_clickhouse")
    fake = FakeCH()
    monkeypatch.setattr(mod, "client", lambda: fake)
    monkeypatch.setattr(mod, "_delete_transport", lambda: (fake, "http://clickhouse.invalid/", {}))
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
        self.fail_at = None

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def _record(self, step):
        self.log.append(step)
        if step == self.fail_at:
            raise ServiceUnavailable(f"Сбой Neo4j: {step}")

    def run(self, query, **kw):
        self._record(self.names.get(query, "?"))

    def commit(self):
        self._record("commit")


class FakeSession:
    def __init__(self, tx, *, ordinary=False):
        self.tx = tx
        self.ordinary = ordinary

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def begin_transaction(self):
        self.tx.log.append("begin")
        return self.tx

    def execute_write(self, fn):
        if self.ordinary:
            return fn(self.tx)
        pytest.fail("Батч с удалением не должен использовать execute_write с автоповтором")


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
    assert tx.log == ["begin"] + UPSERT_Q + ["_DELETE_SOURCE"] + UPSERT_Q + ["commit"]


def test_neo_delete_then_upsert(neo):
    mod, tx = neo
    mod.process_batch([delete("A"), upsert("A")])
    assert tx.log == ["begin", "_DELETE_SOURCE"] + UPSERT_Q + ["commit"]


def test_neo_consecutive_upserts_merged(neo):
    mod, tx = neo
    mod.process_batch([upsert("A"), upsert("B"), delete("B")])
    assert tx.log == ["begin"] + UPSERT_Q + ["_DELETE_SOURCE", "commit"]


def test_neo_delete_failure_stops_batch_without_commit_or_retry(neo):
    mod, tx = neo
    tx.fail_at = "_DELETE_SOURCE"

    with pytest.raises(ServiceUnavailable, match="Сбой Neo4j: _DELETE_SOURCE"):
        mod.process_batch([upsert("A", "old"), delete("A"), upsert("A", "new")])

    assert tx.log == ["begin"] + UPSERT_Q + ["_DELETE_SOURCE"]


def test_neo_commit_failure_propagates_without_retry(neo):
    mod, tx = neo
    tx.fail_at = "commit"

    with pytest.raises(ServiceUnavailable, match="Сбой Neo4j: commit"):
        mod.process_batch([upsert("A", "old"), delete("A"), upsert("A", "new")])

    assert tx.log == ["begin"] + UPSERT_Q + ["_DELETE_SOURCE"] + UPSERT_Q + ["commit"]


def test_segment_ops_shape():
    sys.path.insert(0, str(WORKERS))
    try:
        from kafka_worker import segment_ops
    finally:
        sys.path.remove(str(WORKERS))
    segs = segment_ops([upsert("A"), upsert("B"), delete("B"), delete("C"), upsert("D")])
    assert [(op, len(evs)) for op, evs in segs] == [("upsert", 2), ("delete", 1), ("delete", 1), ("upsert", 1)]
