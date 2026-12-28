"""P22-04: the MCP read port returns real query results and fails before driver I/O."""

import socket
import sys
import threading
from collections import Counter
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from common import read_clickhouse, read_neo4j
from revocation_helpers import _load_mcp_source, _OfflineBroker, _stub

ENTITY = "lab-entity"
CLAIM = "lab-claim"
CHUNK = "lab-chunk"
SOURCE = "lab-source"
PACK = "lab-pack"
MISSING = "lab-missing"
VECTOR = [1.0, 0, 0.25, -0.5]
GRAPH_FETCH = dict(id=ENTITY, title="Fixture entity", text="Graph-only summary", source_uri=None, origin=None)
CHUNK_FETCH = dict(id=CHUNK, title="Fixture chapter", text="Chunk-only text", source_uri="synthetic://chapter")
ENTITY_HIT = dict(id=ENTITY, kind="entity", title="Fixture entity [concept]", score=0.93,
                  snippet="Graph-only summary", source_id=ENTITY, origin=None)
CLAIM_HIT = dict(id=CLAIM, kind="claim", title="Fixture claim", score=0.89,
                 snippet="Graph claim text", source_id=CLAIM, origin="human")
CHUNK_HIT = dict(id=CHUNK, kind="chunk", title="Fixture chapter", score=0.84,
                 snippet="Chunk-only text", source_id=SOURCE)
NEIGHBOR = dict(id=CLAIM, kind="claim", name="Fixture claim", dir="in", rel="ABOUT", w=0.7,
                total=1, origin="human")
EDGE = {"from": CLAIM, "from_name": "Fixture claim", "rel": "ABOUT", "to": ENTITY,
        "name": "Fixture entity", "from_origin": "human", "origin": None}
STATS = dict(sources=1, entities=1, claims=1, chunks=1)
SOURCE_PREVIEW = dict(found=True, title="Fixture source", chunks=1, mentioned_entities=["Fixture entity"])
REPLY_TOPIC = "graphrag.reply.v1"


def _unexpected(*_args, **_kwargs):
    raise AssertionError("unexpected external I/O in the MCP read lab")


def _seeded_rows(seed, ids):
    return [seed[key].copy() for key in ids if key in seed]


class _Drivers:
    def __init__(self):
        self.calls = []
        self.neo4j = SimpleNamespace(session=self._session)
        self.ch = SimpleNamespace(query=self._chunks)

    def _session(self):
        self.calls.append(("neo4j:session", None))
        return nullcontext(SimpleNamespace(run=self._graph))

    def _graph(self, query, **params):
        self.calls.append(("neo4j:run", params))
        labels = {ENTITY: "Entity", CLAIM: "Claim"}
        if query == read_neo4j._FETCH:
            rows = _seeded_rows({ENTITY: GRAPH_FETCH}, params["ids"])
        elif query == read_neo4j._SEARCH_ENTITIES:
            rows = [ENTITY_HIT.copy()]
        elif query == read_neo4j._SEARCH_CLAIMS:
            rows = [CLAIM_HIT.copy()]
        elif query == read_neo4j._RELATED:
            rows = [dict(id=ENTITY, related=[CHUNK])]
        elif query in (read_neo4j._NEIGHBORS_1, read_neo4j._NEIGHBORS_2):
            row = NEIGHBOR if query == read_neo4j._NEIGHBORS_1 else EDGE
            rels = params["rels"]
            rows = [row.copy()] if params["id"] == ENTITY and (not rels or "ABOUT" in rels) else []
        elif "RETURN labels(n)[0] AS label" in query:
            node_id = params["id"]
            kind = "concept" if node_id == ENTITY else "claim"
            rows = [dict(label=labels[node_id], kind=kind)] if node_id in labels else []
        elif query.startswith("UNWIND $ids AS id CALL") and query.endswith("RETURN n.id AS id"):
            rows = [dict(id=node_id) for node_id in params["ids"] if node_id in labels]
        elif query.startswith("MATCH (n:") and "WHERE labels(n) = " in query:
            node_id = params["id"]
            rows = [dict(id=node_id)] if f"['{labels.get(node_id)}']" in query else []
        elif query.startswith("OPTIONAL MATCH (s:Source) WITH count(DISTINCT s)"):
            rows = [dict(sources=1, entities=1, claims=1)]
        elif query.startswith("MATCH (s:Source {id: $id})") and "AS mentioned_entities" in query:
            rows = [{key: value for key, value in SOURCE_PREVIEW.items() if key != "found"}]
            if params["id"] != SOURCE:
                rows = []
        else:
            pytest.fail(f"unexpected Neo4j statement: {query}")
        return SimpleNamespace(data=lambda: rows, single=lambda: rows[0] if rows else None)

    def _chunks(self, query, *, parameters=None):
        self.calls.append(("clickhouse:query", parameters))
        if query == read_clickhouse._FETCH_SQL:
            rows = _seeded_rows({CHUNK: CHUNK_FETCH}, parameters["ids"])
            fields = ("id", "title", "source_uri", "text")
            return SimpleNamespace(column_names=fields,
                                   result_rows=[tuple(row[key] for key in fields) for row in rows])
        if query == read_clickhouse._SEARCH_SQL:
            return SimpleNamespace(column_names=tuple(CHUNK_HIT), result_rows=[tuple(CHUNK_HIT.values())])
        if query == read_clickhouse._LEX_DF_SQL:
            assert parameters == {"toks": ["fixture"], "packs": [PACK]}
            rows = [(1, [0])]
        elif query == read_clickhouse._LEX_SCORE_SQL:
            # The dense chunk doesn't contain the synthetic search term.
            assert parameters["ids"] == [CHUNK] and parameters["toks"] == ["fixture"]
            columns = (*CHUNK_HIT, "all_hit")
            row = dict(CHUNK_HIT, score=0.0, all_hit=False)
            return SimpleNamespace(column_names=columns, result_rows=[tuple(row[key] for key in columns)])
        elif query == "SELECT count() FROM graphrag.chunks FINAL":
            rows = [(1,)]
        elif query.startswith("SELECT DISTINCT chunk_id FROM graphrag.chunks FINAL WHERE chunk_id IN "):
            rows = [(key,) for key in parameters["ids"] if key == CHUNK]
        else:
            pytest.fail(f"unexpected ClickHouse statement: {query}")
        return SimpleNamespace(result_rows=rows)


@pytest.fixture
def lab(monkeypatch):
    # No TCP/socketpair or DNS; native drivers may not even be imported or constructed.
    for name in ("__init__", "bind", "connect", "connect_ex", "sendto"):
        monkeypatch.setattr(socket.socket, name, _unexpected)
    for name in ("create_connection", "getaddrinfo", "gethostbyname", "gethostbyname_ex",
                 "gethostbyaddr", "getnameinfo", "socketpair"):
        monkeypatch.setattr(socket, name, _unexpected)
    _stub(monkeypatch, "neo4j", GraphDatabase=SimpleNamespace(driver=_unexpected))
    _stub(monkeypatch, "clickhouse_connect", common=SimpleNamespace(set_setting=lambda *_: None),
          get_client=_unexpected)
    _stub(monkeypatch, "confluent_kafka", Producer=_unexpected, Consumer=_unexpected)
    monkeypatch.setattr(read_clickhouse, "_df_cache", {})
    db_type = _load_mcp_source("db").DB
    # Bypass only the environmental connection constructor, not the DB methods.
    db = db_type.__new__(db_type)
    drivers = _Drivers()
    db.neo4j, db.ch = drivers.neo4j, drivers.ch
    from common.read_port_lab import ReadPort

    return SimpleNamespace(port=ReadPort(db, dimension=4), drivers=drivers, calls=drivers.calls)


def _search(backend="neo4j", **overrides):
    return dict({"backend": backend, "query_embedding": VECTOR.copy(), "query_text": "fixture", "packs": [PACK],
                 "limit": 8, "filters": {"kind": ["concept" if backend == "neo4j" else "chunk"], "lang": None}},
                **overrides)


def _neighbors(**overrides):
    return dict({"backend": "neo4j", "id": ENTITY, "depth": 1, "rels": ["ABOUT"], "limit": 60}, **overrides)


def _fetch(**overrides):
    return dict({"backend": "neo4j", "ids": [ENTITY]}, **overrides)


@pytest.mark.parametrize("limit", [1, 8])
@pytest.mark.parametrize("backend", ["neo4j", "clickhouse"])
def test_mcp_accepts_search(lab, backend, limit):
    args = _search(backend, limit=limit)
    expected = [dict(ENTITY_HIT, related=[CHUNK])] if backend == "neo4j" else [CHUNK_HIT]
    assert lab.port.call("mcp", "search", args) == expected
    if backend == "neo4j":
        assert lab.calls == [("neo4j:session", None),
                             ("neo4j:run", dict(qvec=VECTOR, k=limit * 3, packs=[PACK], packs_empty=False,
                                                kinds=["concept"], kinds_empty=False, limit=limit)),
                             ("neo4j:run", dict(ids=[ENTITY], per=2))]
    else:
        dense, df, lexical = lab.calls
        assert dense == ("clickhouse:query", dict(q=VECTOR, packs=[PACK], limit=limit * 2))
        assert df == ("clickhouse:query", dict(toks=["fixture"], packs=[PACK]))
        assert lexical[0] == "clickhouse:query" and lexical[1]["ids"] == [CHUNK]


def test_mcp_accepts_search_with_empty_packs_and_kinds(lab):
    args = _search(packs=[], filters={"kind": [], "lang": None})
    assert lab.port.call("mcp", "search", args) == [dict(ENTITY_HIT, related=[CHUNK]), CLAIM_HIT]


@pytest.mark.parametrize(("depth", "limit", "rels", "row"), [(1, 60, ["ABOUT"], NEIGHBOR), (2, 1, [], EDGE)])
def test_mcp_accepts_neighbors(lab, depth, limit, rels, row):
    assert lab.port.call("mcp", "neighbors", _neighbors(depth=depth, limit=limit, rels=rels)) == [row]
    params = dict(id=ENTITY, rels=rels, limit=limit)
    if depth == 1:
        params["per_rel"] = 12
    assert lab.calls == [("neo4j:session", None), ("neo4j:run", params)]


@pytest.mark.parametrize(("backend", "row"), [("neo4j", GRAPH_FETCH), ("clickhouse", CHUNK_FETCH)])
def test_mcp_accepts_single_id_fetch(lab, backend, row):
    assert lab.port.call("mcp", "fetch", _fetch(backend=backend, ids=[row["id"]])) == [row]
    assert lab.calls[-1] == ("neo4j:run" if backend == "neo4j" else "clickhouse:query", {"ids": [row["id"]]})


@pytest.mark.parametrize(("op", "args", "expected", "backends"), [
    ("stats", {}, STATS, ("neo4j", "clickhouse")),
    ("node_kind", {"node_id": ENTITY}, ("Entity", "concept"), ("neo4j",)),
    ("node_kind", {"node_id": CLAIM}, ("Claim", "claim"), ("neo4j",)),
    ("preview_node_deletion", {"node_id": ENTITY, "label": "Entity"},
     dict(found=True, id=ENTITY, label="Entity"), ("neo4j",)),
    ("preview_node_deletion", {"node_id": CLAIM, "label": "Claim"},
     dict(found=True, id=CLAIM, label="Claim"), ("neo4j",)),
    ("preview_node_deletion", {"node_id": CLAIM, "label": "Entity"},
     dict(found=False, id=CLAIM, label="Entity"), ("neo4j",)),
    ("preview_source_deletion", {"source_id": SOURCE}, SOURCE_PREVIEW, ("neo4j",)),
    ("preview_source_deletion", {"source_id": MISSING}, {"found": False}, ("neo4j",)),
    ("existing_chunk_ids", {"ids": [CHUNK, MISSING]}, {CHUNK}, ("clickhouse",)),
    ("existing_entity_claim_ids", {"ids": [ENTITY, MISSING, CLAIM]}, {ENTITY, CLAIM}, ("neo4j",)),
], ids=["stats", "entity-kind", "claim-kind", "entity-preview", "claim-preview", "label-scope", "source-preview",
        "missing-source", "chunk-status", "graph-status"])
def test_mcp_accepts_service_reads(lab, op, args, expected, backends):
    assert lab.port.call("mcp", op, args) == expected
    assert tuple(name.split(":")[0] for name, _ in lab.calls if name != "neo4j:session") == backends


@pytest.mark.parametrize(("op", "key", "call"), [("existing_chunk_ids", CHUNK, "clickhouse:query"),
                                                  ("existing_entity_claim_ids", ENTITY, "neo4j:run")])
def test_mcp_accepts_empty_and_max_status_id_batches(lab, op, key, call):
    assert lab.port.call("mcp", op, {"ids": []}) == set()
    assert not lab.calls
    ids = [key] + [f"lab-missing-{i}" for i in range(1023)]
    assert lab.port.call("mcp", op, {"ids": ids}) == {key}
    assert [params for name, params in lab.calls if name == call] == [{"ids": ids}]


@pytest.mark.parametrize("mode", ["direct", "auto", "kafka"])
def test_mcp_accepts_equivalent_fetch_via_orchestrator(lab, monkeypatch, mode):
    ids = [ENTITY, CHUNK, MISSING, "lab-absent-a", "lab-absent-b"]
    expected = {"neo4j": [GRAPH_FETCH], "clickhouse": [CHUNK_FETCH]}
    accepted = {backend: lab.port.call("mcp", "fetch", _fetch(backend=backend, ids=ids.copy()))
                for backend in expected}
    assert accepted == expected
    lab.calls.clear()
    orch_module = _load_mcp_source("orchestrator")
    broker = _OfflineBroker(lab.drivers)

    def broker_unavailable(*, timeout):
        lab.calls.append(("kafka:metadata", timeout))
        raise ConnectionError("synthetic broker unavailable")

    def direct(backend, event):
        assert event == {"op": "fetch", "ids": ids}  # Orchestrator fields, not a Kafka envelope.
        lab.calls.append((f"direct:{backend}", tuple(event["ids"])))
        return lab.port.call("mcp", "fetch", _fetch(backend=backend, ids=event["ids"]))

    broker.list_topics = broker_unavailable
    orch_module.Producer = orch_module.Consumer = lambda _config: broker
    # As in revocation_helpers: flush pumps the actual reply loop for a finite batch.
    orch_module.threading = SimpleNamespace(Event=threading.Event, Lock=threading.Lock,
                                            Thread=lambda **_: SimpleNamespace(start=lambda: None))
    monkeypatch.setenv("BL_KAFKA_TLS_DIR", "synthetic-not-accessed")
    orch = orch_module.Orchestrator(bootstrap_servers="synthetic.invalid:1", reply_topic=REPLY_TOPIC,
                                    query_timeout_ms=3000, read_mode=mode,
                                    direct={backend: lambda event, backend=backend: direct(backend, event)
                                            for backend in expected})
    broker.orchestrator = orch
    orch._kafka_ok = (float("-inf"), True)  # Force the real auto metadata check, regardless of host uptime.
    try:
        result = orch.query(op="fetch", ids=ids)
    finally:
        orch._pool.shutdown(wait=True)
    assert result["degraded"] == (["kafka"] if mode == "auto" else [])
    assert result["items"] == accepted["neo4j"] + accepted["clickhouse"]
    assert orch_module.merge_fetch(result["items"], 5) == [
        dict(id=ENTITY, title="Fixture entity", text="Graph-only summary", source_uri=None), CHUNK_FETCH,
    ]
    events = Counter(name for name, _ in lab.calls)
    driver_calls = {"neo4j:session": 1, "neo4j:run": 1, "clickhouse:query": 1}
    if mode == "kafka":
        transport = {"kafka:neo4j": 1, "kafka:clickhouse": 1}
    else:
        transport = {"direct:neo4j": 1, "direct:clickhouse": 1}
        if mode == "auto":
            transport["kafka:metadata"] = 1
    assert events == Counter({**driver_calls, **transport})
    assert [params for name, params in lab.calls if name in {"neo4j:run", "clickhouse:query"}] == [{"ids": ids}] * 2


def _assert_refused_before_driver(lab, error, role, op, args):
    try:
        with pytest.raises(error):
            lab.port.call(role, op, args)
    finally:
        # Also report the I/O if the call returned normally or rejected after dispatch.
        assert lab.calls == [], f"driver contacted before rejection: {lab.calls!r}"


@pytest.mark.parametrize(("role", "op", "args"), [
    pytest.param("enrich", "stats", {}, id="foreign-role"),
    pytest.param("enrich", "fetch", _fetch(role="mcp"), id="body-cannot-select-role"),
    pytest.param("MCP", "stats", {}, id="role-case-sensitive"),
    pytest.param(None, "stats", {}, id="missing-role"),
    pytest.param("mcp", "unknown", {}, id="unknown-op"),
    pytest.param("mcp", "query", {"query": "RETURN 1"}, id="raw-query-op"),
    pytest.param("mcp", "RETURN 1", {}, id="raw-statement-as-op"),
    pytest.param("mcp", "delete", {"id": ENTITY}, id="write-op"),
])
def test_mcp_rejects_role_or_operation_before_driver(lab, role, op, args):
    _assert_refused_before_driver(lab, PermissionError, role, op, args)


class _DictSubclass(dict):
    pass


@pytest.mark.parametrize(("op", "args"), [
    pytest.param("fetch", "RETURN 1", id="raw-statement-as-args"),
    pytest.param("fetch", _DictSubclass(_fetch()), id="args-not-exact-dict"),
    pytest.param("stats", None, id="stats-args-none"),
    pytest.param("stats", {"extra": True}, id="stats-extra-field"),
    pytest.param("fetch", _fetch(role="mcp"), id="fetch-injected-role"),
    pytest.param("fetch", _fetch(reply_to="synthetic-extra-topic"), id="fetch-injected-reply-to"),
    pytest.param("fetch", _fetch(op="fetch"), id="fetch-injected-op"),
    pytest.param("fetch", _fetch(query="RETURN 1"), id="fetch-extra-field"),
    pytest.param("fetch", _fetch(backend="clickhouse", ids=[CHUNK], query="SELECT 1"), id="ch-fetch-extra-field"),
    pytest.param("fetch", {"ids": [ENTITY]}, id="fetch-missing-backend"),
    pytest.param("fetch", _fetch(backend="other"), id="fetch-unknown-backend"),
    pytest.param("fetch", _fetch(backend=["neo4j"]), id="fetch-backend-type"),
    pytest.param("fetch", {"backend": "neo4j"}, id="fetch-missing-ids"),
    pytest.param("fetch", _fetch(ids=[]), id="fetch-empty-ids"),
    pytest.param("fetch", _fetch(ids=[f"lab-{i}" for i in range(6)]), id="fetch-too-many-ids"),
    pytest.param("fetch", _fetch(ids=ENTITY), id="fetch-ids-string"),
    pytest.param("fetch", _fetch(ids=(ENTITY,)), id="fetch-ids-tuple"),
    pytest.param("fetch", _fetch(ids=[ENTITY, 17]), id="fetch-id-type"),
    pytest.param("neighbors", _neighbors(backend="clickhouse"), id="neighbors-invalid-backend"),
    pytest.param("neighbors", _neighbors(id=7), id="neighbors-id-type"),
    pytest.param("neighbors", _neighbors(depth=0), id="neighbors-depth-too-low"),
    pytest.param("neighbors", _neighbors(depth=3), id="neighbors-depth-too-high"),
    pytest.param("neighbors", _neighbors(depth=True), id="neighbors-depth-bool"),
    pytest.param("neighbors", _neighbors(depth="1"), id="neighbors-depth-string"),
    pytest.param("neighbors", _neighbors(limit=0), id="neighbors-limit-too-low"),
    pytest.param("neighbors", _neighbors(limit=61), id="neighbors-limit-too-high"),
    pytest.param("neighbors", _neighbors(limit=True), id="neighbors-limit-bool"),
    pytest.param("neighbors", _neighbors(rels="ABOUT"), id="neighbors-rels-string"),
    pytest.param("neighbors", _neighbors(rels=[True]), id="neighbors-rel-type"),
    pytest.param("neighbors", _neighbors(per_rel=50), id="neighbors-extra-field"),
    pytest.param("search", _search(limit=0), id="search-limit-too-low"),
    pytest.param("search", _search(limit=9), id="search-limit-too-high"),
    pytest.param("search", _search(limit=True), id="search-limit-bool"),
    pytest.param("search", _search(limit=2.5), id="search-limit-float"),
    pytest.param("search", _search(query_text=""), id="search-query-text-empty"),
    pytest.param("search", _search(query_text=7), id="search-query-text-type"),
    pytest.param("search", _search(query_embedding=VECTOR[:-1]), id="search-vector-short"),
    pytest.param("search", _search(query_embedding=VECTOR + [0.0]), id="search-vector-long"),
    pytest.param("search", _search(query_embedding=tuple(VECTOR)), id="search-vector-not-list"),
    pytest.param("search", _search(query_embedding=["1", *VECTOR[1:]]), id="search-vector-non-numeric"),
    pytest.param("search", _search(query_embedding=[True, *VECTOR[1:]]), id="search-vector-bool"),
    pytest.param("search", _search(query_embedding=[float("nan"), *VECTOR[1:]]), id="search-vector-nan"),
    pytest.param("search", _search(query_embedding=[float("inf"), *VECTOR[1:]]), id="search-vector-pos-inf"),
    pytest.param("search", _search(query_embedding=[float("-inf"), *VECTOR[1:]]), id="search-vector-neg-inf"),
    pytest.param("search", _search("clickhouse", query_embedding=[float("nan"), *VECTOR[1:]]), id="ch-search-vector-nan"),
    pytest.param("search", _search(packs=PACK), id="search-packs-not-list"),
    pytest.param("search", _search(packs=[None]), id="search-pack-type"),
    pytest.param("search", _search(filters=[]), id="search-filters-not-dict"),
    pytest.param("search", _search(filters={"kind": "concept", "lang": None}), id="search-kinds-not-list"),
    pytest.param("search", _search(filters={"kind": [1], "lang": None}), id="search-kind-type"),
    pytest.param("search", _search(filters={"kind": [], "lang": "ru"}), id="search-lang-not-none"),
    pytest.param("search", _search(filters={"kind": []}), id="search-lang-missing"),
    pytest.param("search", _search(filters={"kind": [], "lang": None, "extra": 1}), id="search-filter-extra"),
    pytest.param("node_kind", {"node_id": 3}, id="node-kind-id-type"),
    pytest.param("preview_node_deletion", {"node_id": ENTITY, "label": "Source"}, id="preview-unsupported-label"),
    pytest.param("preview_node_deletion", {"node_id": ENTITY, "label": "entity"}, id="preview-label-case"),
    pytest.param("preview_node_deletion", {"node_id": ENTITY, "label": ["Entity"]}, id="preview-label-type"),
    pytest.param("preview_node_deletion", {"node_id": None, "label": "Entity"}, id="preview-node-id-type"),
    pytest.param("preview_source_deletion", {"source_id": False}, id="preview-source-id-type"),
    pytest.param("preview_source_deletion", {"node_id": SOURCE}, id="preview-source-wrong-field"),
])
def test_mcp_rejects_bad_args_before_driver(lab, op, args):
    _assert_refused_before_driver(lab, ValueError, "mcp", op, args)


@pytest.mark.parametrize("op", ["existing_chunk_ids", "existing_entity_claim_ids"])
@pytest.mark.parametrize("ids", [(CHUNK,), [True], [f"lab-id-{i}" for i in range(1025)]],
                         ids=["tuple", "non-string-id", "too-many"])
def test_mcp_rejects_invalid_status_ids_before_driver(lab, op, ids):
    _assert_refused_before_driver(lab, ValueError, "mcp", op, {"ids": ids})
