"""H22-03: a prepared MCP fetch must not cross ASGI after revocation."""

import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event

import anyio
import pytest
from httpx import Response

import hybrid_routes_fixture as harness
from common.revocation_lab import release
from hybrid_routes_fixture import hybrid_lab  # noqa: F401
from revocation_helpers import WAIT, _result
from test_role_mcp_reads import CHUNK_FETCH as C, GRAPH_FETCH

B = {key: GRAPH_FETCH[key] for key in ("id", "title", "source_uri", "text")}


class ReleaseCut:
    def __init__(self):
        self.ready, self.resume = Event(), Event()
        self.prepared = None
        self.resumed = False
        self.outgoing = []

    def wrap(self, guard):
        def wrap_guard(app, path, rid):
            async def inside(scope, receive, send):
                if scope["type"] != "http":
                    await app(scope, receive, send)
                    return
                starts, parts = [], []

                async def capture(frame):
                    if frame["type"] == "http.response.start":
                        starts.append(frame)
                    elif frame["type"] == "http.response.body":
                        parts.append(frame.get("body", b""))
                    await send(frame)

                await app(scope, receive, capture)
                body = b"".join(parts)
                if B["text"].encode() in body:
                    (start,) = starts
                    self.prepared = Response(start["status"], headers=start["headers"], content=body)
                    # The real app has sent both copies to guard's buffer, but
                    # guard cannot recheck or release until this wrapper returns.
                    self.ready.set()
                    self.resumed = await anyio.to_thread.run_sync(self.resume.wait, WAIT)

            guarded = guard(inside, path, rid)

            async def outside(scope, receive, send):
                async def observe(frame):
                    if scope["type"] == "http":
                        self.outgoing.append(frame.copy())
                    await send(frame)

                await guarded(scope, receive, observe)

            return outside

        return wrap_guard


@pytest.mark.parametrize("mode", ["direct", "kafka", pytest.param("auto", id="auto-failed-probe")])
def test_revocation_blocks_a_prepared_hybrid_fetch(hybrid_lab, monkeypatch, mode):
    lab = hybrid_lab
    available = mode == "kafka"
    wire = "direct" if mode == "auto" else mode
    degraded = ["kafka"] if mode == "auto" else []
    # A blanket denial of B cannot pass. Use a fresh route for the race so that
    # the auto probe belongs to the in-flight B request, not the control.
    with lab.client(mode, broker_available=available) as (client, route):
        lab.assert_fetch(client.fetch(B["id"]), route, B)

    cut = ReleaseCut()
    monkeypatch.setattr(harness, "guard", cut.wrap(harness.guard))
    with lab.client(mode, broker_available=available) as (client, route), ThreadPoolExecutor(max_workers=1) as requester:
        assert cut.outgoing, "the outer ASGI observer did not see session setup"
        cut.outgoing.clear()
        mark = route.checkpoint()
        pending = requester.submit(client.fetch, B["id"])
        try:
            assert cut.ready.wait(WAIT), "the real MCP app did not prepare B"
            assert B["id"].encode() in cut.prepared.content
            assert B["text"].encode() in cut.prepared.content
            result = _result(cut.prepared)
            (item,) = result["content"]
            assert item["type"] == "text" and json.loads(item["text"]) == B
            assert result["structuredContent"] == {"result": [B]}
            assert not cut.outgoing, "ASGI headers or body sent while B was held"
            lab.revoke(B["id"])
            with release(lab.path, lab.rid) as policy:
                assert policy == C
            assert not cut.outgoing, "ASGI headers or body sent before the release check"
        finally:
            cut.resume.set()
        response = pending.result(timeout=WAIT)
        assert cut.resumed, "the held response timed out or was cancelled before resumption"
        outgoing = tuple(cut.outgoing)
        route.assert_fetch_path(mark, (B["id"],), wire=wire, degraded=degraded,
                                rows={"neo4j": [GRAPH_FETCH], "clickhouse": []},
                                probe=(False,) if mode == "auto" else ())

        mark = route.checkpoint()
        lab.assert_fetch(client.fetch(C["id"]), route, C)
        route.assert_fetch_path(mark, (C["id"],), wire=wire, degraded=degraded,
                                rows={"neo4j": [], "clickhouse": [C]})

        lab.assert_denied(response, route)
        start, body = outgoing
        assert (start["type"], start["status"], body["type"]) == ("http.response.start", 403, "http.response.body")
        assert not body.get("more_body", False) and body["body"] == response.content
        wire_bytes = body["body"] + b"\n" + b"\n".join(key + b": " + value for key, value in start["headers"])
        assert not any(marker.encode() in wire_bytes for marker in (*B.values(), *C.values()) if marker), (
            "ASGI refusal contained a synthetic row marker"
        )
