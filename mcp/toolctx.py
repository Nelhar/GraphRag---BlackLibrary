"""Обёртка инструментов: агент вызова, права, выполнение в пуле потоков.

Отдельный модуль, чтобы путь «токен → агент → права → инструмент в потоке»
проверялся тестом на настоящем FastMCP без баз (tests/test_agents_auth.py,
tests/test_scopes.py).
"""
import functools
import logging

import anyio
from mcp.types import ToolAnnotations
from pydantic import BaseModel, Field

from agents import Agent, current_agent
from auth import agent_of

log = logging.getLogger("mcp.server")

# Аннотации MCP по минимальному scope инструмента (MCP-2). Клиенты по ним
# решают, спрашивать ли человека; сервер права проверяет сам, не доверяя им.
ANNOTATIONS = {
    "read": ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False),
    "write": ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=True, openWorldHint=False),
    "admin": ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=False),
}
_DENIED = {"write": "запись", "admin": "удаление"}


# Вызов инструмента не из HTTP-запроса — скрипт внутри контейнера mcp
# при импорте server. Только чтение: запись идёт
# через шину (approve.py, enrich), а не через инструменты в обход сервера.
SCRIPT = Agent("script", "read", "client", "high", True)


def request_agent(mcp):
    try:
        ctx = mcp.get_context().request_context
    except ValueError:          # "Context is not available outside of a request"
        return SCRIPT
    return agent_of(ctx.request)


def make_threaded(mcp):
    """Возвращает (threaded, scopes): threaded(need) — декоратор инструмента,
    scopes — {имя инструмента: минимальный scope} для фильтра tools/list."""
    scopes: dict[str, str] = {}

    def threaded(need: str):
        if need not in ANNOTATIONS:
            raise ValueError(f"неизвестный scope {need}")

        def deco(fn):
            """Синхронный инструмент → async, тело в пуле потоков.

            Синхронные инструменты FastMCP выполняет прямо в event loop: вызовы шли
            строго по одному, а /health ждал вместе со всеми (аудит A3). wraps
            сохраняет сигнатуру и docstring — схема инструмента не меняется
            (FastMCP читает её через __wrapped__). Потокобезопасность компонентов:
            Orchestrator и L1 под lock, Producer librdkafka и httpx.Client
            потокобезопасны, Neo4j — сессия на вызов, ClickHouse — без автосессии (db.py).

            Агент вызова (MCP-1) берём из HTTP-запроса здесь, в event loop, и
            ставим в contextvar — to_thread копирует контекст в поток."""
            scopes[fn.__name__] = need

            @functools.wraps(fn)
            async def wrapper(*args, **kwargs):
                agent = request_agent(mcp)
                if agent is None:
                    raise PermissionError("вызов без агента — авторизация не пройдена")
                if not agent.allows(need):
                    log.warning("tool %s agent %s: отказано (нужен %s)", fn.__name__, agent.name, need)
                    raise PermissionError(f"агенту {agent.name} не разрешена {_DENIED[need]}")
                current_agent.set(agent)
                log.info("tool %s agent %s", fn.__name__, agent.name)
                return await anyio.to_thread.run_sync(functools.partial(fn, *args, **kwargs))
            return wrapper
        return deco

    return threaded, scopes


class _Approve(BaseModel):
    approve: bool = Field(description="Записать в базу знаний?")


def elicit_approve(mcp, message: str):
    """Спросить человека через elicitation из потока инструмента.

    True/False — ответ; None — клиент не заявил capabilities.elicitation
    (тогда запись уходит в очередь). Отмена/закрытие окна = отказ."""
    ctx = mcp.get_context()
    params = ctx.request_context.session.client_params
    if params is None or params.capabilities.elicitation is None:
        return None
    result = anyio.from_thread.run(ctx.elicit, message, _Approve)
    return result.action == "accept" and bool(result.data.approve)


def filter_tools_list(mcp, scopes: dict[str, str]):
    """tools/list показывает агенту только разрешённые ему инструменты:
    меньше соблазна и токенов. Проверка на вызове остаётся главной.

    Приватный API FastMCP 1.30 (_mcp_server, перерегистрация обработчика) —
    закреплён тестом tests/test_scopes.py."""
    async def list_tools():
        tools = await mcp.list_tools()
        agent = request_agent(mcp)
        if agent is None:
            return tools
        return [t for t in tools if agent.allows(scopes.get(t.name, "admin"))]
    mcp._mcp_server.list_tools()(list_tools)
