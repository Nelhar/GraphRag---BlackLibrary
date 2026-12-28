"""Synthetic boundaries for I22-02; no broker, sockets or native DB drivers."""

import builtins
import importlib
import json
import socket
import sys
from contextlib import nullcontext
from copy import deepcopy
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from common import isolated_ipc, read_clickhouse, read_neo4j
from common.read_port_lab import ReadPort

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "i22-source"
ENTITY = "i22-bulkhead"
CHUNK = "i22-stored-6"
SPEC_TITLE = "Synthetic notebook"
SNAPSHOT = {
    "entities": [dict(id=ENTITY, name="Bulkhead", pack="synthetic", kind="pattern",
                      aliases=["partition wall"], summary=None, sources=[SOURCE])],
    "entity_edges": [],
    "sources": [dict(id=SOURCE, title=SPEC_TITLE)],
}
GRAPH_ROW = dict(id=ENTITY, title="Bulkhead", source_uri=None, text="Graph marker", origin=None)
CHUNK_ROW = dict(id=CHUNK, title=SPEC_TITLE, source_uri="synthetic://i22", text="Chunk marker")
STATS = dict(sources=1, entities=1, claims=0, chunks=4)
DIMENSION = 4
STORED = {1: "i22-stored-1", 2: "i22-stale-2", 3: "i22-stale-3", 6: CHUNK}


def load_source(folder, name):
    # Fresh code even if an earlier test imported the deployed module name.
    spec = spec_from_file_location(f"_i22_{name}", ROOT / folder / f"{name}.py")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def stub(monkeypatch, name, **attrs):
    module = ModuleType(name)
    module.__dict__.update(attrs)
    monkeypatch.setitem(sys.modules, name, module)


def blocked(*_a, **_kw):
    pytest.fail("unexpected external I/O or worker startup in I22 reader test")


class Rows(list):
    def data(self):
        return list(self)

    def single(self):
        return self[0] if self else None


class Projections:
    def __init__(self):
        self.calls = []
        self.neo4j = SimpleNamespace(session=self.session)
        self.ch = SimpleNamespace(query=self.query)

    def session(self, **_kwargs):
        self.calls.append(("session", None))
        return nullcontext(SimpleNamespace(run=self.run))

    def run(self, query, **params):
        query = " ".join(query.split())
        self.calls.append(("neo4j", deepcopy(params)))
        if query == " ".join(read_neo4j._FETCH.split()):
            assert params.keys() == {"ids"}
            rows = [GRAPH_ROW] if ENTITY in params["ids"] else []
        elif query.startswith("OPTIONAL MATCH (s:Source) WITH count(DISTINCT s)"):
            assert not params
            rows = [dict(sources=1, entities=1, claims=0)]
        elif query.startswith("MATCH (e:Entity)") and "collect(src.id) AS sources" in query:
            rows = SNAPSHOT["entities"]
        elif query.startswith("MATCH (a:Entity)-[r]->(b:Entity) WHERE NOT type(r) IN"):
            rows = SNAPSHOT["entity_edges"]
        elif query.startswith("MATCH (s:Source) RETURN s.id AS id, s.title AS title"):
            rows = SNAPSHOT["sources"]
        elif query in (
            "MATCH (c:Chunk {source_id: $sid}) WHERE c.index IN $idx RETURN c.index AS i, c.id AS id",
            "MATCH (c:Chunk {source_id: $source_id}) WHERE c.index IN $indices RETURN c.index AS i, c.id AS id",
        ):
            source, indices = (params["sid"], params["idx"]) if "$sid" in query else (
                params["source_id"], params["indices"])
            rows = [dict(i=i, id=STORED[i]) for i in indices if source == SOURCE and i in STORED]
        else:
            pytest.fail(f"unexpected Neo4j statement: {query}")
        return Rows(deepcopy(rows))

    def query(self, query, *, parameters=None):
        self.calls.append(("clickhouse", deepcopy(parameters)))
        if " ".join(query.split()) == " ".join(read_clickhouse._FETCH_SQL.split()):
            assert parameters.keys() == {"ids"}
            rows = [tuple(CHUNK_ROW.values())] if CHUNK in parameters["ids"] else []
            return SimpleNamespace(column_names=tuple(CHUNK_ROW), result_rows=rows)
        assert query == "SELECT count() FROM graphrag.chunks FINAL" and parameters is None
        return SimpleNamespace(result_rows=[(4,)])


class Boundary:
    def __init__(self):
        self.direct = Projections()
        self.reader = Projections()
        self.driver_imports = []
        self.constructors = []
        self.clients = []
        self.ipc = []
        self.published = []
        self.flushed = []
        self.fail_op = None

    def driver(self, *_a, **_kw):
        self.constructors.append("neo4j.driver")
        return self.direct.neo4j

    def get_client(self, *_a, **_kw):
        self.constructors.append("clickhouse.get_client")
        return self.direct.ch

    def produce(self, topic, *, key, value, callback):
        self.published.append((topic, key.decode(), json.loads(value)))
        callback(None, None)

    def flush(self, timeout):
        self.flushed.append(timeout)
        return 0

    def load_worker(self, monkeypatch, isolated):
        monkeypatch.setenv("BL_PERSONAL_ISOLATED", "1" if isolated else "0")
        port = ReadPort(self.reader, dimension=DIMENSION)
        lab = self

        class Client:
            def __init__(self, channel, *, timeout):
                lab.clients.append((channel, timeout))
                self.channel = channel

            def call(self, op, args):
                lab.ipc.append((self.channel, op, deepcopy(args)))
                assert self.channel == "read-enrich"
                if op == lab.fail_op:
                    raise TimeoutError(f"synthetic IPC loss: {op}")
                return port.call("enrich", op, args)

        monkeypatch.setattr(isolated_ipc, "Client", Client)
        stub(monkeypatch, "confluent_kafka", Producer=lambda _: self, Consumer=blocked)
        stub(monkeypatch, "kafka_worker", Worker=blocked)
        original_import = builtins.__import__
        original_import_module = importlib.import_module

        def observe(name):
            if name.split(".", 1)[0] in {"neo4j", "clickhouse_connect", "clickhouse_driver", "db"} or name == "mcp.db":
                self.driver_imports.append(name)

        def observed_import(name, globals=None, locals=None, fromlist=(), level=0):
            observe(name)
            if name == "mcp" and fromlist and "db" in fromlist:
                observe("mcp.db")
            return original_import(name, globals, locals, fromlist, level)

        def observed_import_module(name, package=None):
            observe(name)
            return original_import_module(name, package)

        monkeypatch.setattr(builtins, "__import__", observed_import)
        monkeypatch.setattr(importlib, "import_module", observed_import_module)
        return load_source("workers", "worker_enrich")


@pytest.fixture
def reader_boundary(monkeypatch, tmp_path):
    for name in ("__init__", "bind", "connect", "connect_ex"):
        monkeypatch.setattr(socket.socket, name, blocked)
    for name in ("socketpair", "create_connection", "getaddrinfo", "gethostbyname"):
        monkeypatch.setattr(socket, name, blocked)
    monkeypatch.chdir(tmp_path)
    packs = tmp_path / "packs"
    packs.mkdir()
    spec = tmp_path / "graph.yaml"
    spec.write_text(f"sources:\n  notes:\n    title: {SPEC_TITLE}\n", encoding="utf-8")
    (packs / "synthetic.yaml").write_text(
        "name: synthetic\nentity_kinds:\n  - id: pattern\n", encoding="utf-8")
    for key, value in dict(
        BL_PERSONAL_ISOLATED="1", EMBED_DIM=str(DIMENSION), PACKS_DIR=str(packs),
        ENRICH_SPEC=str(spec), ENRICH_TARGET_TTL_S="300", QUERY_TIMEOUT_MS="3000",
        NEO4J_URI="bolt://synthetic.invalid:1", NEO4J_USER="synthetic", NEO4J_PASSWORD="",
        CLICKHOUSE_HOST="synthetic.invalid", CLICKHOUSE_USER="synthetic", CLICKHOUSE_PASSWORD="",
        KAFKA_BOOTSTRAP_SERVERS="synthetic.invalid:1", BL_KAFKA_TLS_DIR=str(tmp_path),
    ).items():
        monkeypatch.setenv(key, value)
    lab = Boundary()
    stub(monkeypatch, "neo4j", GraphDatabase=SimpleNamespace(driver=lab.driver))
    stub(monkeypatch, "clickhouse_connect", common=SimpleNamespace(set_setting=lambda *_: None),
         get_client=lab.get_client)
    stub(monkeypatch, "clickhouse_driver", Client=blocked)
    return lab
