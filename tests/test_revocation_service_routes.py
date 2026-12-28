"""OBS-04 / ADR-08: service routes and discovery at the lab ASGI boundary."""

import pytest

from revocation_helpers import (
    B, BATCH_ID, C, SEARCH_QUERY, _result, read_result, revocation_mcp,  # noqa: F401
)


DICT_READ_CALLS = {
    "kb_search": ({"query": SEARCH_QUERY}, "items"),
    "kb_neighbors": ({"id": C["id"], "depth": 1}, "edges"),
    "kb_stats": ({}, "documents"),
    "kb_ingest_status": ({"batch_id": BATCH_ID}, "done"),
}


@pytest.fixture
def inner_http():
    requests = []

    def observe(app):
        async def observed(scope, receive, send):
            if scope["type"] == "http":
                requests.append((scope["method"], scope["path"]))
            await app(scope, receive, send)

        return observed

    return requests, observe


@pytest.mark.parametrize(("method", "path"), [("GET", "/health"), ("GET", "/mcp"), ("DELETE", "/mcp")])
def test_service_routes_do_not_reach_server_app(revocation_mcp, inner_http, method, path):
    lab = revocation_mcp
    requests, observe = inner_http
    with lab.client(inner=observe) as client:
        for phase in ("before revocation", "after revocation"):
            if phase == "after revocation":
                lab.revoke(B["id"])
            requests.clear()
            start = len(lab.backend.calls)
            response = client.request(method, path, follow_redirects=False)
            assert requests == [], (phase, method, path, requests)
            lab.assert_denied(response, no_calls_since=start)
            assert response.json() == {"error": "forbidden"}

            # Positive control for the observer and for the same MCP session.
            assert _result(client.rpc("ping", {})) == {}
            assert requests == [("POST", "/mcp")]


def _check_catalog(lab, client, requests):
    requests.clear()
    start = len(lab.backend.calls)
    result = _result(client.rpc("tools/list", {}))
    assert requests == [("POST", "/mcp")]
    assert not lab.backend.calls[start:]
    assert result.keys() == {"tools"}
    tools = result["tools"]
    assert sorted(tool["name"] for tool in tools) == sorted(["kb_fetch", *DICT_READ_CALLS])
    for tool in tools:
        assert tool["annotations"]["readOnlyHint"] is True
        assert tool["annotations"]["destructiveHint"] is False


def _check_write_denied(lab, client, requests):
    requests.clear()
    start = len(lab.backend.calls)
    response = client.tool("kb_ingest_claim", text="synthetic denied write probe")
    assert requests == []
    lab.assert_denied(response, no_calls_since=start)
    assert response.json() == {"error": "forbidden"}


def test_discovery_lists_only_reads_but_does_not_authorize_them(revocation_mcp, inner_http):
    lab = revocation_mcp
    requests, observe = inner_http
    with lab.client(inner=observe, seed_routes=True) as client:
        _check_catalog(lab, client, requests)
        _check_write_denied(lab, client, requests)
        lab.check_fetch(client, B)
        lab.check_fetch(client, C)
        for name, (arguments, result_key) in DICT_READ_CALLS.items():
            start = len(lab.backend.calls)
            assert read_result(client.tool(name, **arguments))[result_key], name
            assert lab.backend.calls[start:], name

        lab.revoke(B["id"])
        _check_catalog(lab, client, requests)
        _check_write_denied(lab, client, requests)
        for name, arguments in [("kb_fetch", {"ids": [B["id"]]}), *(
            (name, args) for name, (args, _) in DICT_READ_CALLS.items()
        )]:
            start = len(lab.backend.calls)
            response = client.tool(name, **arguments)
            lab.assert_denied(response, no_calls_since=start)
            assert response.json() == {"error": "forbidden"}, name
        assert lab.backend.rows[B["id"]] == B  # The denial is not physical removal.
        lab.check_fetch(client, C)
