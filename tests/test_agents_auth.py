"""MCP-1: токен → профиль агента → инструмент в потоке. /health открыт.

Сквозной тест — на настоящем FastMCP (stateless, JSON-ответы), без баз."""
from contextlib import asynccontextmanager

from starlette.applications import Starlette
from starlette.responses import PlainTextResponse
from starlette.routing import Mount, Route
from starlette.testclient import TestClient

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from agents import Agent, current_agent
from auth import BearerAuth
from toolctx import make_threaded

A = Agent("alpha", "admin", "client", "high", True)
B = Agent("beta", "read", "queue", "low", False)
PROFILES = {"alpha": (A, "tok-a"), "beta": (B, "tok-b")}


def _plain(profiles):
    ok = lambda r: PlainTextResponse("ok")  # noqa: E731
    inner = Starlette(routes=[Route("/health", ok), Route("/mcp", ok, methods=["GET", "POST"])])
    return TestClient(BearerAuth(inner, profiles))


def test_unknown_token_401():
    c = _plain(PROFILES)
    assert c.get("/mcp").status_code == 401
    assert c.get("/mcp", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert c.get("/mcp", headers={"Authorization": "Bearer tok-b"}).status_code == 200


def test_health_open():
    assert _plain(PROFILES).get("/health").status_code == 200


def test_no_profiles_denies_access():
    assert _plain({}).get("/mcp").status_code == 401


def _mcp_app(profiles):
    mcp = FastMCP("t", stateless_http=True, json_response=True,
                  transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    threaded, _ = make_threaded(mcp)

    @mcp.tool()
    @threaded("read")
    def whoami() -> str:
        """имя агента, видимое из потока"""
        return current_agent.get().name

    @asynccontextmanager
    async def lifespan(_app):
        async with mcp.session_manager.run():
            yield

    return BearerAuth(Starlette(routes=[Mount("/", app=mcp.streamable_http_app())], lifespan=lifespan), profiles)


def _call(client, token):
    hdr = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
    if token:
        hdr["Authorization"] = f"Bearer {token}"
    r = client.post("/mcp", headers=hdr, json={
        "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "whoami", "arguments": {}}})
    assert r.status_code == 200, r.text
    return r.json()["result"]["content"][0]["text"]


def test_two_tokens_two_agents_in_thread():
    with TestClient(_mcp_app(PROFILES)) as c:
        assert _call(c, "tok-a") == "alpha"
        assert _call(c, "tok-b") == "beta"
        assert _call(c, "tok-a") == "alpha"


def test_mcp_closed_without_profiles():
    with TestClient(_mcp_app({})) as c:
        assert c.post("/mcp", json={}).status_code == 401
