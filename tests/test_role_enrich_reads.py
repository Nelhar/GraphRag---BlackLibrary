"""P22-05: offline contract for the enrichment role's two named reads."""

import socket
from copy import deepcopy

import pytest

from common import read_port_lab
from common.enrich import plan_entities, plan_mentions, plan_next


SOURCE = "lab source 'A'"
SNAPSHOT_LIMIT = 10
SNAPSHOT = {
    "entities": [
        dict(id="lab-e1", name="Bulkhead", pack="lab", kind="pattern",
             aliases=["partition wall"], summary=None, sources=[SOURCE]),
        dict(id="lab-e2", name="Watchtower", pack="lab", kind="pattern",
             aliases=[], summary="Synthetic control", sources=[]),
    ],
    "entity_edges": [{"from": "lab-e1", "rel": "LAB_REL", "to": "lab-e2"}],
    "sources": [{"id": SOURCE, "title": "Lab notebook"}],
}
CHUNKS = {
    SOURCE: {0: "lab-c0", 1: "lab-c1", 2: "lab-c2", 4: "lab-stale4", 5: "lab-c5"},
    "lab other source": {2: "lab-other2", 3: "lab-other3", 5: "lab-other5"},
}
# Test-owned templates: do not derive them from the port's query constants.
EXPECTED_SNAPSHOT_CYPHER = {
    "entities": (
        "MATCH (e:Entity) WITH e LIMIT $probe_limit "
        "OPTIONAL MATCH (src:Source)-[:MENTIONS]->(e) "
        "WITH e, collect(src.id) AS sources "
        "RETURN e.id AS id, e.name AS name, e.pack AS pack, e.kind AS kind, "
        "e.aliases AS aliases, e.summary AS summary, sources"
    ),
    "entity_edges": (
        "MATCH (a:Entity)-[r]->(b:Entity) "
        "WHERE NOT type(r) IN ['MENTIONS', 'NEXT', 'ABOUT', 'SUPPORTED_BY', 'SIMILAR_TO'] "
        "RETURN a.id AS `from`, type(r) AS rel, b.id AS `to` LIMIT $probe_limit"
    ),
    "sources": "MATCH (s:Source) RETURN s.id AS id, s.title AS title LIMIT $probe_limit",
}
EXPECTED_NEIGHBOR_CYPHER = (
    "MATCH (c:Chunk {source_id: $source_id}) WHERE c.index IN $indices "
    "RETURN c.index AS i, c.id AS id"
)


def _blocked(*_args, **_kwargs):
    pytest.fail("network I/O in offline enrichment test")


@pytest.fixture(autouse=True)
def _no_network(monkeypatch):
    monkeypatch.setattr(socket.socket, "__init__", _blocked)
    monkeypatch.setattr(socket, "getaddrinfo", _blocked)


class _Result(list):
    def data(self):
        return list(self)

    def fetch(self, n):
        return self[:n]


class _Neo4j:
    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.snapshot_reads = []
        self.neighbor_reads = []

    def session(self, **_kwargs):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        pass

    def run(self, query, parameters=None, **kwargs):
        query = " ".join(str(query).split())
        params = {**(parameters or {}), **kwargs}
        if query.startswith("MATCH (c:Chunk"):
            # Only model the predicates and projection of this fixed read.
            assert query == EXPECTED_NEIGHBOR_CYPHER, f"unexpected chunk_neighbors Cypher: {query}"
            assert params.keys() == {"source_id", "indices"}, params
            sid, want = params["source_id"], params["indices"]
            assert isinstance(sid, str) and isinstance(want, (list, tuple)), params
            assert sid not in query, "source_id must be bound, not interpolated"
            self.neighbor_reads.append((sid, tuple(want)))
            rows = [{"i": i, "id": cid} for i, cid in CHUNKS.get(sid, {}).items() if i in want]
        else:
            key = next((key for key, expected in EXPECTED_SNAPSHOT_CYPHER.items() if query == expected), None)
            assert key is not None, f"unexpected target_snapshot Cypher: {query}"
            assert params.keys() == {"probe_limit"}, params
            probe_limit = params["probe_limit"]
            assert type(probe_limit) is int and probe_limit == SNAPSHOT_LIMIT + 1, params
            self.snapshot_reads.append(key)
            # One extra row lets the port distinguish the limit from overflow.
            rows = self.snapshot[key][:probe_limit]
        return _Result(deepcopy(rows))


class _DB:
    def __init__(self, neo4j=None):
        self._neo4j = neo4j

    @property
    def neo4j(self):
        if self._neo4j is None:
            pytest.fail("rejected request touched the Neo4j driver")
        return self._neo4j

    @property
    def ch(self):
        pytest.fail("enrichment read touched ClickHouse")

    clickhouse = ch


def _port(driver=None):
    return read_port_lab.ReadPort(_DB(driver), dimension=4, snapshot_limit=SNAPSHOT_LIMIT)


def test_enrichment_reads_feed_real_plans():
    neo = _Neo4j(SNAPSHOT)
    port = _port(neo)
    snapshot = port.call("enrich", "target_snapshot", {})
    assert isinstance(snapshot, dict)
    assert snapshot == SNAPSHOT
    assert sorted(neo.snapshot_reads) == sorted(SNAPSHOT)

    neighbors = port.call("enrich", "chunk_neighbors", {"source_id": SOURCE, "indices": [4, 3]})
    assert isinstance(neighbors, dict)
    assert neighbors == {2: "lab-c2", 5: "lab-c5"}
    assert all(type(i) is int for i in neighbors)
    assert len(neo.neighbor_reads) == 1
    sid, requested = neo.neighbor_reads[0]
    assert sid == SOURCE and sorted(requested) == [2, 5]

    incoming = [
        dict(source_id=SOURCE, chunk_index=3, chunk_id="lab-c3", text="A partition wall is a bulkhead."),
        dict(source_id=SOURCE, chunk_index=4, chunk_id="lab-c4", text="The sky is clear."),
    ]
    boundary = [dict(source_id=SOURCE, chunk_index=i, chunk_id=cid) for i, cid in neighbors.items()]
    assert plan_next(incoming + boundary) == {
        ("lab-c2", "NEXT", "lab-c3"): None,
        ("lab-c3", "NEXT", "lab-c4"): None,
        ("lab-c4", "NEXT", "lab-c5"): None,
    }

    src_by_key = {"notebook": next(row["id"] for row in snapshot["sources"]
                                  if row["title"] == "Lab notebook")}
    target, _, report = plan_entities(
        {"relations": [("Bulkhead", "LAB_REL", "Watchtower")]},
        {"lab": {"kinds": {"pattern"}, "rels": {"LAB_REL": {"from": "pattern", "to": "pattern"}}}},
        snapshot["entities"], snapshot["entity_edges"], src_by_key,
    )
    assert not report["errors"]
    assert report["entity_edges_add"] == 0
    mentions, hits = plan_mentions(target, incoming)
    assert mentions == {("lab-c3", "MENTIONS", "lab-e1"): {"w": 2.0, "origin": "match"}}
    assert hits == {"Bulkhead": (1, 1), "Watchtower": (0, 0)}


@pytest.mark.parametrize("indices,want,expected", [
    ([0], [1], {1: "lab-c1"}),
    ([2], [1, 3], {1: "lab-c1"}),  # The right-hand index exists only in another source.
    ([2, 5], [1, 6], {1: "lab-c1"}),  # Look only outside the input boundaries.
])
def test_neighbor_boundary_indices_and_missing_rows(indices, want, expected):
    neo = _Neo4j(SNAPSHOT)
    assert _port(neo).call("enrich", "chunk_neighbors", {"source_id": SOURCE, "indices": indices}) == expected
    assert len(neo.neighbor_reads) == 1
    sid, requested = neo.neighbor_reads[0]
    assert sid == SOURCE and sorted(requested) == want
    assert neo.snapshot_reads == []


@pytest.mark.parametrize("match_clause", [
    # Checking the bound source is non-null does not restrict which chunks match.
    pytest.param("MATCH (c:Chunk) WHERE c.index IN $indices AND $source_id IS NOT NULL",
                 id="no_source_filter"),
    # The index still occurs in RETURN, but not as a filter.
    pytest.param("MATCH (c:Chunk {source_id: $source_id})", id="no_index_filter"),
])
def test_neighbor_stub_rejects_missing_filter(monkeypatch, match_clause):
    monkeypatch.setattr(read_port_lab, "_CHUNK_NEIGHBORS", f"{match_clause}\nRETURN c.index AS i, c.id AS id")
    neo = _Neo4j(SNAPSHOT)
    with pytest.raises(AssertionError, match="unexpected chunk_neighbors Cypher"):
        _port(neo).call("enrich", "chunk_neighbors", {"source_id": SOURCE, "indices": [2]})
    assert neo.neighbor_reads == []


@pytest.mark.parametrize("key,clause,replacement", [
    pytest.param("entity_edges",
                 "WHERE NOT type(r) IN ['MENTIONS', 'NEXT', 'ABOUT', 'SUPPORTED_BY', 'SIMILAR_TO']\n",
                 "", id="no_service_edge_filter"),
    # MENTIONS is still present, but as a variable rather than a relationship type.
    pytest.param("entities", "[:MENTIONS]", "[MENTIONS]", id="no_mentions_type"),
    pytest.param("entities", "WITH e LIMIT $probe_limit", "WITH e", id="no_entities_probe_limit"),
    pytest.param("sources", "\nLIMIT $probe_limit", "", id="no_sources_probe_limit"),
])
def test_snapshot_stub_rejects_missing_constraint(monkeypatch, key, clause, replacement):
    queries = dict(read_port_lab._SNAPSHOT_QUERIES)
    assert queries[key].count(clause) == 1, queries[key]
    queries[key] = queries[key].replace(clause, replacement, 1)
    monkeypatch.setattr(read_port_lab, "_SNAPSHOT_QUERIES", tuple(queries.items()))

    neo = _Neo4j(SNAPSHOT)
    with pytest.raises(AssertionError, match="unexpected target_snapshot Cypher"):
        _port(neo).call("enrich", "target_snapshot", {})
    assert key not in neo.snapshot_reads


def _rows(key, count):
    field = "to" if key == "entity_edges" else "id"
    return [{**SNAPSHOT[key][0], field: f"lab-{key}-{i}"} for i in range(count)]


def test_snapshot_accepts_limit_in_each_list_not_in_total():
    snapshot = {key: _rows(key, SNAPSHOT_LIMIT) for key in SNAPSHOT}
    neo = _Neo4j(snapshot)
    assert _port(neo).call("enrich", "target_snapshot", {}) == snapshot


@pytest.mark.parametrize("oversized", list(SNAPSHOT))
def test_snapshot_rejects_over_limit_without_truncating(oversized):
    snapshot = {**SNAPSHOT, oversized: _rows(oversized, SNAPSHOT_LIMIT + 1)}
    neo = _Neo4j(snapshot)
    with pytest.raises(RuntimeError):
        _port(neo).call("enrich", "target_snapshot", {})
    assert oversized in neo.snapshot_reads


@pytest.mark.parametrize("role,op,args", [
    ("mcp", "target_snapshot", {}),
    ("mcp", "chunk_neighbors", {"source_id": SOURCE, "indices": [0]}),
    ("other", "target_snapshot", {}),
    ("other", "chunk_neighbors", {"source_id": SOURCE, "indices": [0]}),
    ("enrich", "unregistered_read", {}),
])
def test_forbidden_role_or_operation_never_touches_drivers(role, op, args):
    with pytest.raises(PermissionError):
        _port().call(role, op, args)


@pytest.mark.parametrize("op,args", [
    pytest.param("target_snapshot", {"extra": 1}, id="snapshot_extra_field"),
    pytest.param("chunk_neighbors", {"source_id": SOURCE, "indices": [0], "extra": 1}, id="neighbors_extra_field"),
    pytest.param("target_snapshot", {"role": "enrich"}, id="snapshot_role_in_args"),
    pytest.param("chunk_neighbors", {"source_id": SOURCE, "indices": [0], "role": "enrich"}, id="neighbors_role_in_args"),
    pytest.param("target_snapshot", "RETURN 1", id="raw_query_as_args"),
    pytest.param("target_snapshot", {"query": "RETURN 1"}, id="raw_query_field"),
    pytest.param("chunk_neighbors", {"source_id": SOURCE, "indices": [0], "cypher": "RETURN 1"}, id="neighbors_raw_query_field"),
    pytest.param("target_snapshot", None, id="snapshot_none"),
    pytest.param("target_snapshot", [], id="snapshot_list"),
    pytest.param("chunk_neighbors", [], id="neighbors_list"),
    pytest.param("chunk_neighbors", {"indices": [0]}, id="missing_source"),
    pytest.param("chunk_neighbors", {"source_id": SOURCE}, id="missing_indices"),
    pytest.param("chunk_neighbors", {"source_id": "", "indices": [0]}, id="empty_source"),
    pytest.param("chunk_neighbors", {"source_id": 1, "indices": [0]}, id="non_string_source"),
])
def test_invalid_argument_shape_never_touches_drivers(op, args):
    with pytest.raises(ValueError):
        _port().call("enrich", op, args)


@pytest.mark.parametrize("indices", [[], [0, 1, 2], [2, 2], [-1], [True], [False, 1], [1.5], ["1"], (1,), 1],
                         ids=["empty", "too_many", "duplicate", "negative", "bool", "mixed_bool",
                              "float", "str", "tuple", "scalar"])
def test_invalid_indices_never_touch_drivers(indices):
    with pytest.raises(ValueError):
        _port().call("enrich", "chunk_neighbors", {"source_id": SOURCE, "indices": indices})
