"""OBS-04 R22-04/R22-06: request-bound fetch IDs and nullable graph URIs."""

from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from common import read_neo4j
from revocation_helpers import B, C, CLAIM_ID, CLAIM_TEXT, ENTITY_ID, ENTITY_TITLE
from revocation_helpers import revocation_mcp  # noqa: F401
from test_revocation_boundary import RPC_ID, _call, _denied, _fetch, _no_markers, _parse, _run, _wire
from test_revocation_boundary import registry  # noqa: F401


EXTRA = dict(id="lab-fetch-extra-id", title="lab-fetch-extra-title",
             source_uri="synthetic://lab-fetch-extra-uri", text="lab-fetch-extra-text")
DUPLICATE = dict(C, text="lab-fetch-duplicate-id-text")


def _assert_copies(status, headers, body, rpc_id, *rows):
    assert status == 200, f"HTTP {status}; expected fetch rows in both MCP copies"
    (media,) = [value.split(b";", 1)[0].strip().lower()
                for name, value in headers if name.lower() == b"content-type"]
    if media == b"text/event-stream":
        (data,) = [line[6:] for line in body.splitlines() if line.startswith(b"data: ")]
    else:
        assert media == b"application/json"
        data = body
    envelope = _parse(data)
    assert envelope["jsonrpc"] == "2.0" and "error" not in envelope
    assert type(envelope["id"]) is type(rpc_id) and envelope["id"] == rpc_id
    result = envelope["result"]
    assert result.get("isError", False) is False
    assert all(item["type"] == "text" for item in result["content"])
    assert [_parse(item["text"]) for item in result["content"]] == list(rows)
    assert result["structuredContent"] == {"result": list(rows)}


@pytest.mark.parametrize("rows", [
    pytest.param((EXTRA,), id="unrequested-only"),
    pytest.param((C, EXTRA), id="mixed-with-unrequested"),
    pytest.param((C, C), id="duplicate-row"),
    pytest.param((C, DUPLICATE), id="duplicate-id-different-text"),
])
def test_fetch_rejects_unrequested_or_duplicate_ids_before_any_revoke(registry, rows):
    async def scenario():
        # _call serializes the same rows into both FastMCP copies.
        frames = await _call(registry, *rows, request=_fetch(C))
        status, headers, body = _wire(frames)
        if status == 200:  # Diagnose the RED as a release of both invalid copies.
            _assert_copies(status, headers, body, RPC_ID, *rows)
        _denied(frames, registry)
        _no_markers(headers, body, (*EXTRA.values(), DUPLICATE["text"]))

    _run(scenario)


@pytest.mark.parametrize("rows", [
    pytest.param((C,), id="subset"),
    pytest.param((C, B), id="reordered"),
])
def test_fetch_accepts_subset_or_reordered_rows_before_any_revoke(registry, rows):
    async def scenario():
        frames = await _call(registry, *rows, request=_fetch(B, C))
        _assert_copies(*_wire(frames), RPC_ID, *rows)

    _run(scenario)


def _seed_graph_fetch(monkeypatch, lab, *rows):
    seeded = {row["id"]: row for row in rows}
    original_session = lab.backend.neo4j.session

    @contextmanager
    def session():
        with original_session() as original:
            def run(query, **params):
                result = original.run(query, **params)  # Keep the existing backend.calls events.
                if query != read_neo4j._FETCH:
                    return result
                ids = params["ids"]
                return SimpleNamespace(data=lambda: result.data() + [
                    seeded[key].copy() for key in ids if key in seeded
                ])

            yield SimpleNamespace(run=run)

    monkeypatch.setattr(lab.backend.neo4j, "session", session)


@pytest.fixture(params=[
    pytest.param((dict(id=ENTITY_ID, title=ENTITY_TITLE, text="lab-entity-summary", source_uri=None), None),
                 id="entity"),
    pytest.param((dict(id=CLAIM_ID, title=CLAIM_TEXT, text=CLAIM_TEXT, source_uri=None), "human"), id="claim"),
])
def graph_row(request, monkeypatch, revocation_mcp):
    row, origin = request.param
    _seed_graph_fetch(monkeypatch, revocation_mcp, dict(row, origin=origin))
    return row


def _observe_inner(frames):
    """Record what real FastMCP sends to the guard, without replacing the response."""
    def wrap(app):
        async def observed(scope, receive, send):
            async def capture(frame):
                if scope["type"] == "http":
                    frames.append(frame.copy())
                await send(frame)

            await app(scope, receive, capture)

        return observed

    return wrap


def _assert_client_copies(response, client, *rows):
    _assert_copies(response.status_code, response.headers.raw, response.content, client.rpc_id, *rows)


def test_graph_fetch_returns_null_uri_in_both_copies_before_revoke(revocation_mcp, graph_row):
    lab, frames = revocation_mcp, []
    with lab.client(inner=_observe_inner(frames)) as client:
        frames.clear()  # Ignore initialize, notifications/initialized and tools/list.
        start = len(lab.backend.calls)
        response = client.fetch(graph_row["id"])
        lab.assert_fetch_path(start, graph_row["id"])
        _assert_copies(*_wire(frames), client.rpc_id, graph_row)
        _assert_client_copies(response, client, graph_row)


def test_graph_fetch_is_denied_before_backend_after_b_revoke(revocation_mcp, graph_row):
    lab = revocation_mcp
    with lab.client() as client:
        lab.revoke(B["id"])
        start = len(lab.backend.calls)
        response = client.fetch(graph_row["id"])
        lab.assert_denied(response, no_calls_since=start, additional_markers=(
            graph_row["id"], graph_row["title"], graph_row["text"],
        ))


def test_single_exact_c_still_returns_both_copies_after_b_revoke(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as client:
        lab.revoke(B["id"])
        start = len(lab.backend.calls)
        response = client.fetch(C["id"])
        lab.assert_fetch_path(start, C["id"])
        _assert_client_copies(response, client, C)


def test_c_with_null_uri_is_not_the_certified_c_after_b_revoke(revocation_mcp, monkeypatch):
    lab, frames = revocation_mcp, []
    changed = dict(C, source_uri=None)
    with lab.client(inner=_observe_inner(frames)) as client:
        lab.revoke(B["id"])
        # Make the changed row the sole candidate, independent of merge precedence.
        monkeypatch.delitem(lab.backend.rows, C["id"])
        _seed_graph_fetch(monkeypatch, lab, dict(changed, origin=None))
        frames.clear()
        start = len(lab.backend.calls)
        response = client.fetch(C["id"])
        lab.assert_fetch_path(start, C["id"])
        _assert_copies(*_wire(frames), client.rpc_id, changed)
        lab.assert_denied(response)
