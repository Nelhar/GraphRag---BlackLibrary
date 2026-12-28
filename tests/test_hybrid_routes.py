"""H22-03 / ADR-09 rev. 2: one named fetch contract behind both MCP routes."""

import pytest

from common.revocation_lab import release
from hybrid_reader_fixture import FAILING_ID
from hybrid_routes_fixture import BACKENDS, hybrid_lab  # noqa: F401
from hybrid_routes_lab import branch
from test_role_mcp_reads import CHUNK, CHUNK_FETCH, ENTITY, GRAPH_FETCH, REPLY_TOPIC

B = {key: GRAPH_FETCH[key] for key in ("id", "title", "source_uri", "text")}
C = CHUNK_FETCH
MODES = ("direct", "auto", "kafka")
BOTH = {"neo4j": [GRAPH_FETCH], "clickhouse": [CHUNK_FETCH]}
EXTRA_FIELDS = dict(role="mcp", agent="h22-spoof", backend="neo4j", reply_to=REPLY_TOPIC)
BAD_FIELDS = (
    *(dict(ids=[ENTITY], **{name: value}) for name, value in EXTRA_FIELDS.items()),
    {}, {"ids": ENTITY}, {"ids": [ENTITY, 17]}, {"ids": []}, {"ids": [" "]},
)


def wire(mode):
    return "direct" if mode == "auto" else mode


def check_permitted(lab, client, route, mode, *, ids, rows, branches, probe=()):
    mark = route.checkpoint()
    lab.assert_fetch(client.fetch(*ids), route, *rows)
    route.assert_fetch_path(mark, ids, wire=wire(mode), rows=branches, probe=probe,
                            degraded=["kafka"] if mode == "auto" else [])


@pytest.mark.parametrize("mode", MODES)
def test_fetch_releases_both_projections_via_the_named_contract(hybrid_lab, mode):
    with hybrid_lab.client(mode) as (client, route):
        check_permitted(hybrid_lab, client, route, mode, ids=(ENTITY, CHUNK), rows=(B, C), branches=BOTH,
                        probe=(False,) if mode == "auto" else ())
        mark = route.checkpoint()
        unauthorized = client.post("/mcp", headers={"Authorization": "Bearer synthetic-wrong-token"}, json={
            "jsonrpc": "2.0", "id": "no-auth", "method": "tools/call",
            "params": {"name": "kb_fetch", "arguments": {"ids": [ENTITY, CHUNK]}},
        })
        assert unauthorized.status_code == 401 and unauthorized.headers["www-authenticate"] == "Bearer"
        assert unauthorized.json() == {"error": "unauthorized"}
        assert not any(route.since(mark))


@pytest.mark.parametrize(("mode", "available", "transport", "degraded", "probe"), [
    pytest.param("direct", False, "direct", ["clickhouse"], (), id="direct"),
    pytest.param("auto", False, "direct", ["clickhouse", "kafka"], (False,), id="auto-reserve"),
    pytest.param("kafka", False, "kafka", ["clickhouse"], (), id="kafka"),
    pytest.param("auto", True, "kafka", ["clickhouse"], (True,), id="auto-no-retry-after-dispatch"),
])
def test_fetch_denies_projection_loss_without_releasing_partial_data(hybrid_lab, mode, available,
                                                                      transport, degraded, probe):
    with hybrid_lab.client(mode, broker_available=available) as (client, route):
        # A healthy control cannot account for the denial, nor can a blanket 403.
        check_permitted(hybrid_lab, client, route, "kafka" if available else mode,
                        ids=(ENTITY, CHUNK), rows=(B, C), branches=BOTH, probe=probe)
        mark = route.checkpoint()
        ids = (ENTITY, FAILING_ID)
        response = client.fetch(*ids)
        route.assert_fetch_path(mark, ids, wire=transport, rows={"neo4j": [GRAPH_FETCH], "clickhouse": None},
                                degraded=degraded)
        hybrid_lab.assert_denied(response, route)


def test_committed_revocation_cannot_be_bypassed_by_switching_transport(hybrid_lab):
    lab = hybrid_lab
    with lab.client("kafka") as (client, route):
        check_permitted(lab, client, route, "kafka", ids=(ENTITY, CHUNK), rows=(B, C), branches=BOTH)
        original_session = client.headers["Mcp-Session-Id"]
        with release(lab.path, lab.rid) as policy:
            assert policy is None
        lab.revoke(ENTITY)
        with release(lab.path, lab.rid) as policy:
            assert policy == C
        mark = route.checkpoint()
        lab.assert_denied(client.fetch(ENTITY), route)
        assert not any(route.since(mark))
        check_permitted(lab, client, route, "kafka", ids=(CHUNK,), rows=(C,),
                        branches={"neo4j": [], "clickhouse": [CHUNK_FETCH]})

    for mode in ("direct", "auto", "kafka"):
        with lab.client(mode) as (client, route):
            assert client.headers["Mcp-Session-Id"] != original_session
            mark = route.checkpoint()
            lab.assert_denied(client.fetch(ENTITY), route)
            lab.assert_denied(client.fetch(CHUNK, ENTITY), route)
            assert not any(route.since(mark)), f"revoked IDs reached the route in {mode}"
            check_permitted(lab, client, route, mode, ids=(CHUNK,), rows=(C,),
                            branches={"neo4j": [], "clickhouse": [CHUNK_FETCH]},
                            probe=(False,) if mode == "auto" else ())


@pytest.mark.parametrize("mode", MODES)
def test_guard_rejects_bad_fetch_fields_before_dispatch(hybrid_lab, mode):
    with hybrid_lab.client(mode) as (client, route):
        check_permitted(hybrid_lab, client, route, mode, ids=(ENTITY, CHUNK), rows=(B, C), branches=BOTH,
                        probe=(False,) if mode == "auto" else ())
        for fields in BAD_FIELDS:
            mark = route.checkpoint()
            hybrid_lab.assert_denied(client.tool("kb_fetch", **fields), route)
            assert not any(route.since(mark)), (mode, fields)


@pytest.mark.parametrize("mode", MODES)
def test_hybrid_fetch_rejects_bad_fields_before_query_or_publication(hybrid_lab, mode):
    with hybrid_lab.client(mode) as (client, route):
        check_permitted(hybrid_lab, client, route, mode, ids=(ENTITY, CHUNK), rows=(B, C), branches=BOTH,
                        probe=(False,) if mode == "auto" else ())
        for op, fields in [*(("fetch", fields) for fields in BAD_FIELDS),
                           ("fetch", {"ids": (ENTITY,)}), ("fetch", {"ids": [ENTITY] * 6}),
                           ("search", {"ids": [ENTITY]})]:
            mark = route.checkpoint()
            try:
                with pytest.raises((ValueError, PermissionError)):
                    route.fetch.query(op=op, **fields)
            finally:
                assert not any(route.since(mark)), (mode, op, fields)


def _branch_request(queued):
    if queued:
        return dict(v=1, correlation_id="a" * 32, ts="2026-01-01T00:00:00Z", reply_to=REPLY_TOPIC,
                    deadline_ms=6000), {"reply_topic": REPLY_TOPIC}
    return {}, {}


@pytest.mark.parametrize("queued", [False, True], ids=["direct-event", "queued-event"])
@pytest.mark.parametrize("backend", BACKENDS)
def test_branch_rejects_invalid_events_before_any_driver(hybrid_lab, queued, backend):
    meta, kwargs = _branch_request(queued)
    assert branch(hybrid_lab.reader, backend, {**meta, "op": "fetch", "ids": [ENTITY, CHUNK]}, **kwargs) == BOTH[backend]
    calls = hybrid_lab.drivers()
    assert calls == (["neo4j:session", "neo4j:run"] if backend == "neo4j" else ["clickhouse:query"])
    bad = [{**meta, "op": "fetch", **fields} for fields in BAD_FIELDS
           if not queued or "reply_to" not in fields]
    bad += [{**meta, "op": "fetch", "ids": [ENTITY] * 6}, {**meta, "op": "search", "ids": [ENTITY]}]
    if queued:
        bad += [{**meta, "op": "fetch", "ids": [ENTITY], "reply_to": "synthetic.wrong.reply"},
                {key: value for key, value in dict(meta, op="fetch", ids=[ENTITY]).items() if key != "reply_to"}]
    for event in bad:
        try:
            with pytest.raises((ValueError, PermissionError)):
                branch(hybrid_lab.reader, backend, event, **kwargs)
        finally:
            assert hybrid_lab.drivers() == calls, (backend, event)
