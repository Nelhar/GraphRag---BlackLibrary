"""Bearer-токен на /mcp* → профиль агента (аудит A13, план llm-fallback MCP-1).

Отдельный модуль — тестируется без живого стека. /health открыт: его зовёт verify.sh.

Агент кладётся в scope["state"]["agent"]: инструменты FastMCP выполняются в
задаче сессии, а не HTTP-запроса, поэтому contextvar из middleware до них не
доходит. Инструмент достаёт агента из request_context.request (см. agent_of).
"""
import hmac
import logging

from starlette.responses import JSONResponse

from agents import Agent

log = logging.getLogger("mcp.auth")

class BearerAuth:
    """profiles: {имя: (Agent, токен)} из agents.load_profiles."""

    def __init__(self, app, profiles: dict):
        self.app = app
        self.tokens = [(f"Bearer {tok}".encode(), agent) for agent, tok in profiles.values()]
        if not self.tokens:
            log.warning("нет активных профилей, доступ к /mcp закрыт")

    def _match(self, got: bytes):
        found = None
        for expected, agent in self.tokens:   # без раннего выхода — время не зависит от позиции
            if hmac.compare_digest(got, expected):
                found = agent
        return found

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http" and scope["path"].startswith("/mcp"):
            # Не сворачиваем заголовки в dict: дубликаты должны отвергаться.
            authorization = [value for name, value in scope["headers"] if name.lower() == b"authorization"]
            agent = self._match(authorization[0]) if len(authorization) == 1 else None
            if agent is None:
                resp = JSONResponse({"error": "unauthorized"}, status_code=401,
                                    headers={"WWW-Authenticate": "Bearer"})
                await resp(scope, receive, send)
                return
            scope.setdefault("state", {})["agent"] = agent
        await self.app(scope, receive, send)


def agent_of(request) -> Agent | None:
    """Агент из Starlette Request (request_context.request инструмента)."""
    if request is None:
        return None
    return request.scope.get("state", {}).get("agent")
