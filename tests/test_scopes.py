"""MCP-2: scope × инструмент, аннотации, фильтр tools/list по агенту."""
import re
from contextlib import asynccontextmanager
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.routing import Mount
from starlette.testclient import TestClient

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from agents import SCOPES, Agent
from auth import BearerAuth
from toolctx import ANNOTATIONS, filter_tools_list, make_threaded

ROOT = Path(__file__).resolve().parent.parent

# Минимальный scope каждого инструмента сервера — контракт плана (MCP-2).
EXPECTED = {
    "kb_search": "read", "kb_fetch": "read", "kb_neighbors": "read", "kb_stats": "read",
    "kb_ingest_status": "read", "kb_ingest_document": "write", "kb_ingest_claim": "write",
    "kb_ingest_image": "write", "kb_link": "write", "kb_forget": "admin",
}


def test_server_declares_expected_scopes():
    src = (ROOT / "mcp/server.py").read_text(encoding="utf-8")
    found = dict((name, need) for need_a, need, name in re.findall(
        r'@mcp\.tool\(annotations=ANNOTATIONS\["(\w+)"\]\)\n@_threaded\("(\w+)"\)\ndef (\w+)\(', src)
        if need_a == need)
    assert found == EXPECTED
    assert "@mcp.tool()" not in src, "инструмент без scope и аннотаций"


PROFILES = {s: (Agent(f"ag-{s}", s, "client", "high", True), f"tok-{s}") for s in SCOPES}


@pytest.fixture(scope="module")
def client():
    mcp = FastMCP("t", stateless_http=True, json_response=True,
                  transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    threaded, scopes = make_threaded(mcp)
    for need in SCOPES:
        def body(need=need) -> str:
            return f"ok-{need}"
        body.__name__ = f"t_{need}"
        mcp.tool(annotations=ANNOTATIONS[need])(threaded(need)(body))
    filter_tools_list(mcp, scopes)

    @asynccontextmanager
    async def lifespan(_app):
        async with mcp.session_manager.run():
            yield
    app = BearerAuth(Starlette(routes=[Mount("/", app=mcp.streamable_http_app())], lifespan=lifespan), PROFILES)
    with TestClient(app) as c:
        yield c


def _rpc(c, scope, method, params):
    r = c.post("/mcp", json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, headers={
        "Authorization": f"Bearer tok-{scope}", "Accept": "application/json, text/event-stream"})
    assert r.status_code == 200, r.text
    return r.json()["result"]


@pytest.mark.parametrize("agent_scope", SCOPES)
@pytest.mark.parametrize("tool_scope", SCOPES)
def test_scope_matrix(client, agent_scope, tool_scope):
    res = _rpc(client, agent_scope, "tools/call", {"name": f"t_{tool_scope}", "arguments": {}})
    allowed = SCOPES.index(agent_scope) >= SCOPES.index(tool_scope)
    assert res.get("isError", False) is not allowed
    text = res["content"][0]["text"]
    if allowed:
        assert text == f"ok-{tool_scope}"
    else:
        assert f"агенту ag-{agent_scope} не разрешена" in text
        assert "ag-admin" not in text          # чужие профили не раскрываем


@pytest.mark.parametrize("agent_scope", SCOPES)
def test_tools_list_filtered_and_annotated(client, agent_scope):
    tools = _rpc(client, agent_scope, "tools/list", {})["tools"]
    names = {t["name"] for t in tools}
    assert names == {f"t_{s}" for s in SCOPES[:SCOPES.index(agent_scope) + 1]}
    for t in tools:
        ann = t["annotations"]
        need = t["name"][2:]
        assert ann["readOnlyHint"] is (need == "read")
        assert ann["destructiveHint"] is (need == "admin")


def test_outside_request_is_read_only_script():
    """bench.py/calibrate.py зовут инструменты без HTTP-запроса: агент script, только чтение."""
    import asyncio
    mcp = FastMCP("t")
    threaded, _ = make_threaded(mcp)
    from agents import current_agent

    @threaded("read")
    def r() -> str:
        return current_agent.get().name

    @threaded("write")
    def w() -> str:
        return "записано"

    assert asyncio.run(r()) == "script"
    with pytest.raises(PermissionError, match="агенту script не разрешена запись"):
        asyncio.run(w())
