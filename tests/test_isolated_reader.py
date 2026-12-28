"""I22-02: isolated enrichment and the trusted reader entry point, offline."""

import math
import sys
from collections import Counter

import pytest

from common import isolated_ipc
from common.read_port_lab import ReadPort
from isolated_reader_fixture import (
    CHUNK, CHUNK_ROW, DIMENSION, ENTITY, GRAPH_ROW, ROOT, SNAPSHOT, SOURCE, STATS, STORED,
    load_source, reader_boundary,
)

MODES = [pytest.param(False, id="legacy-control"), pytest.param(True, id="isolated")]


def event(*indices):
    return {
        "op": "upsert", "origin": "human", "batch_id": "i22-batch",
        "source": {"source_id": SOURCE},
        "chunks": [{"chunk_id": f"incoming-{index}", "index": index,
                    "text": ("A partition wall keeps the two pools of resources independent when a dependency fails. "
                             "The other pool can continue serving requests while the first recovers.")}
                   for index in indices],
    }


def mentions(*indices):
    return {(f"incoming-{i}", "MENTIONS", ENTITY): {"w": 1.0, "origin": "match"} for i in indices}


def assert_edges(rows, expected):
    assert len(rows) == len(expected), rows
    assert {(r["from"], r["rel"], r["to"]): r["props"] for r in rows} == expected


def assert_no_legacy(lab):
    assert not (lab.driver_imports or lab.constructors or lab.direct.calls), (
        f"isolated worker used legacy DB: imports={lab.driver_imports}, "
        f"constructors={lab.constructors}, queries={lab.direct.calls}; "
        f"IPC={lab.ipc}, publications={len(lab.published)}"
    )


def assert_worker_route(lab, isolated, *, snapshots, boundaries, legacy_probes):
    if isolated:
        assert_no_legacy(lab)
        assert lab.clients and all(channel == "read-enrich" and type(timeout) in (float, int)
                                   and math.isfinite(timeout) and timeout > 0
                                   for channel, timeout in lab.clients)
        assert Counter(op for _, op, _ in lab.ipc) == Counter(
            ["target_snapshot"] * snapshots + ["chunk_neighbors"] * len(boundaries))
        assert [args for _, op, args in lab.ipc if op == "target_snapshot"] == [{}] * snapshots
        assert [args for _, op, args in lab.ipc if op == "chunk_neighbors"] == [
            {"source_id": SOURCE, "indices": indices} for indices in boundaries]
        assert lab.reader.calls, "a successful IPC trace must reach the trusted reader"
    else:
        assert "neo4j" in lab.driver_imports
        assert lab.constructors == ["neo4j.driver"]
        assert not lab.ipc and not lab.clients and not lab.reader.calls
        queries = [args for name, args in lab.direct.calls if name == "neo4j"]
        assert queries.count({}) == 3 * snapshots
        assert [args for args in queries if args] == [{"sid": SOURCE, "idx": indices} for indices in legacy_probes]


@pytest.mark.parametrize("isolated", MODES)
def test_target_reads_cold_snapshot_and_uses_warm_cache(reader_boundary, monkeypatch, isolated):
    lab = reader_boundary
    worker = lab.load_worker(monkeypatch, isolated)
    target = worker.target()
    assert target["Bulkhead"]["id"] == ENTITY
    assert target["Bulkhead"]["aliases"] == ["partition wall"]
    assert target["Bulkhead"]["source_ids"] == {SOURCE}
    assert worker.target() == target
    assert_worker_route(lab, isolated, snapshots=1, boundaries=[], legacy_probes=[])


@pytest.mark.parametrize("isolated", MODES)
@pytest.mark.parametrize("indices,bounds,legacy_probe,next_edges", [
    pytest.param((5, 3, 4), [3, 5], [2, 6], [
        (STORED[2], "incoming-3"), ("incoming-3", "incoming-4"),
        ("incoming-4", "incoming-5"), ("incoming-5", CHUNK)], id="min-max"),
    pytest.param((0,), [0], [1], [("incoming-0", STORED[1])], id="one-unique-index"),
])
def test_edges_use_only_unique_boundary_indices(reader_boundary, monkeypatch, isolated,
                                                indices, bounds, legacy_probe, next_edges):
    lab = reader_boundary
    worker = lab.load_worker(monkeypatch, isolated)
    rows = worker.edges_for(event(*indices))
    assert_edges(rows, {**mentions(*indices), **{(a, "NEXT", b): None for a, b in next_edges}})
    assert_worker_route(lab, isolated, snapshots=1, boundaries=[bounds], legacy_probes=[legacy_probe])


@pytest.mark.parametrize("isolated", MODES)
def test_process_batch_publishes_next_and_mentions_preferring_local_recent(reader_boundary, monkeypatch, isolated):
    lab = reader_boundary
    worker = lab.load_worker(monkeypatch, isolated)
    worker.process_batch([event(2)])  # Cold snapshot; real planning seeds recent.
    worker.process_batch([event(5, 3, 4)])  # Remote still has a stale chunk at index 2.
    assert len(lab.published) == len(lab.flushed) == 2
    for topic, key, body in lab.published:
        assert (topic, key) == ("graphrag.ingest.v1", SOURCE)
        assert (body["origin"], body["agent"], body["batch_id"]) == ("enrich", "enrich", "i22-batch")
    assert_edges(lab.published[0][2]["relations"], {
        **mentions(2), (STORED[1], "NEXT", "incoming-2"): None, ("incoming-2", "NEXT", STORED[3]): None,
    })
    assert_edges(lab.published[1][2]["relations"], {
        **mentions(3, 4, 5), ("incoming-2", "NEXT", "incoming-3"): None,
        ("incoming-3", "NEXT", "incoming-4"): None, ("incoming-4", "NEXT", "incoming-5"): None,
        ("incoming-5", "NEXT", CHUNK): None,
    })
    assert_worker_route(lab, isolated, snapshots=1, boundaries=[[2], [3, 5]], legacy_probes=[[1, 3], [6]])


@pytest.mark.parametrize("lost_op", ["target_snapshot", "chunk_neighbors"])
def test_ipc_failure_aborts_without_publication_or_legacy_retry(reader_boundary, monkeypatch, lost_op):
    lab = reader_boundary
    lab.fail_op = lost_op
    worker = lab.load_worker(monkeypatch, True)
    error = None
    try:
        worker.process_batch([event(5, 3, 4)])
    except (TimeoutError, RuntimeError) as exc:
        error = exc
    assert_no_legacy(lab)
    assert lab.ipc and lab.ipc[-1] == ("read-enrich", lost_op, {} if lost_op == "target_snapshot" else {
        "source_id": SOURCE, "indices": [3, 5],
    })
    calls = Counter(op for _, op, _ in lab.ipc)
    assert calls[lost_op] == 1 and calls.keys() <= {"target_snapshot", "chunk_neighbors"}
    assert all(count == 1 for count in calls.values())
    assert not lab.published and not lab.flushed
    assert error is not None, "failed read returned success to the worker"


def test_reader_main_wires_one_db_and_dispatches_only_named_role_reads(reader_boundary, monkeypatch):
    lab = reader_boundary
    # Replace only the native drivers and the blocking IPC boundary. Observe the
    # real DB and ReadPort constructors without replacing either implementation.
    entry = ROOT / "mcp" / "isolated_reader.py"
    assert entry.is_file(), "entry point not implemented (availability check, not behavioral RED)"
    db_module = load_source("mcp", "db")
    monkeypatch.setitem(sys.modules, "db", db_module)
    monkeypatch.setitem(sys.modules, "mcp.db", db_module)
    databases, ports, listen, port_calls = [], [], [], []
    db_init, port_init, port_call = db_module.DB.__init__, ReadPort.__init__, ReadPort.call

    def observe_db(self, *args, **kwargs):
        databases.append(self)
        db_init(self, *args, **kwargs)

    def observe_port(self, db, *, dimension, **kwargs):
        ports.append((self, db, dimension))
        port_init(self, db, dimension=dimension, **kwargs)

    def observe_call(self, role, op, args):
        port_calls.append((self, role, op))
        return port_call(self, role, op, args)

    class ServeReached(BaseException):
        pass

    def capture_serve(channels, dispatch):
        listen.append((tuple(channels), dispatch))
        raise ServeReached  # Do not enter the real accept loop or startup after it.

    monkeypatch.setattr(db_module.DB, "__init__", observe_db)
    monkeypatch.setattr(ReadPort, "__init__", observe_port)
    monkeypatch.setattr(ReadPort, "call", observe_call)
    monkeypatch.setattr(isolated_ipc, "serve", capture_serve)
    reader = load_source("mcp", "isolated_reader")
    assert not listen and not databases and not ports and not lab.constructors
    with pytest.raises(ServeReached):
        reader.main()
    assert len(databases) == len(ports) == len(listen) == 1
    assert isinstance(ports[0][0], ReadPort)
    assert ports[0][1] is databases[0] and ports[0][2] == DIMENSION
    assert lab.constructors == ["neo4j.driver", "clickhouse.get_client"]
    assert lab.direct.calls == []
    channels, dispatch = listen[0]
    assert len(channels) == 2 and set(channels) == {"read-mcp", "read-enrich"}

    ids = [ENTITY, CHUNK, "i22-missing"]
    graph = {"backend": "neo4j", "ids": ids}
    chunks = {"backend": "clickhouse", "ids": ids}
    assert dispatch("read-mcp", "fetch", graph) == [GRAPH_ROW]
    assert dispatch("read-mcp", "fetch", chunks) == [CHUNK_ROW]
    assert dispatch("read-mcp", "stats", {}) == STATS
    assert lab.direct.calls == [("session", None), ("neo4j", {"ids": ids}),
                                ("clickhouse", {"ids": ids}), ("session", None),
                                ("neo4j", {}), ("clickhouse", None)]
    assert dispatch("read-enrich", "target_snapshot", {}) == SNAPSHOT
    neighbors = {"source_id": SOURCE, "indices": [3, 5]}
    assert dispatch("read-enrich", "chunk_neighbors", neighbors) == {2: STORED[2], 6: CHUNK}
    port = ports[0][0]
    assert port_calls == [(port, "mcp", "fetch"), (port, "mcp", "fetch"), (port, "mcp", "stats"),
                          (port, "enrich", "target_snapshot"), (port, "enrich", "chunk_neighbors")]

    checkpoint = lab.direct.calls.copy()
    for channel, op, args, rejection in (
        ("read-mcp", "target_snapshot", {}, PermissionError),
        ("read-enrich", "fetch", graph, PermissionError),
        ("read-enrich", "stats", {}, PermissionError),
        ("read-enrich", "target_snapshot", {"role": "enrich"}, ValueError),
        ("read-mcp", "fetch", {**graph, "channel": "read-enrich"}, ValueError),
        ("read-mcp", "fetch", {**graph, "op": "target_snapshot"}, ValueError),
        ("read-enrich", "fetch", {**chunks, "role": "mcp"}, (PermissionError, ValueError)),
        ("mcp", "fetch", graph, (PermissionError, ValueError)),
        ("read-mcp", "unregistered_operation", {}, PermissionError),
    ):
        with pytest.raises(rejection):
            dispatch(channel, op, args)
        assert lab.direct.calls == checkpoint, (channel, op, args)
    assert len(databases) == len(ports) == 1
    assert lab.constructors == ["neo4j.driver", "clickhouse.get_client"]
