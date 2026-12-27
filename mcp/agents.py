"""Профили агентов (config/agents.yaml): кто ходит на сервер и что ему можно.

Отдельный модуль без зависимостей от стека — тестируется без баз. Права и
политика живут на сервере, а не в клиенте (план llm-fallback, F1/F10).
"""
import contextvars
import logging
from dataclasses import dataclass

import yaml

from common.provenance import is_agent_name

log = logging.getLogger("mcp.agents")

SCOPES = ("read", "write", "admin")          # по возрастанию прав
APPROVALS = ("client", "elicit", "queue")
TRUSTS = ("low", "medium", "high")
_FIELDS = {"token_env", "scope", "approval", "trust", "share_personal"}


@dataclass(frozen=True)
class Agent:
    name: str
    scope: str
    approval: str
    trust: str
    share_personal: bool

    def allows(self, need: str) -> bool:
        return SCOPES.index(self.scope) >= SCOPES.index(need)


# Агент текущего вызова. BearerAuth ставит его на запрос; anyio.to_thread
# копирует контекст в поток, поэтому инструменты в _threaded его видят.
current_agent: contextvars.ContextVar = contextvars.ContextVar("graphrag_agent", default=None)


def load_profiles(path: str, env) -> dict[str, tuple[Agent, str]]:
    """{имя: (Agent, токен)} для профилей с заданным токеном.

    Ошибка в файле → ValueError: сервер не стартует с непонятными правами.
    Профиль без переменной токена выключен (предупреждение в логе).
    Одинаковые токены у двух профилей — ошибка: сервер не различил бы агентов."""
    with open(path, encoding="utf-8") as f:
        doc = yaml.safe_load(f) or {}
    raw = doc.get("agents")
    if not isinstance(raw, dict) or not raw:
        raise ValueError(f"{path}: нет раздела agents")
    out, seen = {}, {}
    for name, p in raw.items():
        where = f"{path}: агент '{name}'"
        if not is_agent_name(name):
            raise ValueError(f"{where}: имя должно быть вида [a-z][a-z0-9-]{{1,31}}")
        if not isinstance(p, dict):
            raise ValueError(f"{where}: ожидался словарь полей")
        if set(p) != _FIELDS:
            raise ValueError(f"{where}: поля должны быть ровно {sorted(_FIELDS)}, "
                             f"лишние {sorted(set(p) - _FIELDS)}, нет {sorted(_FIELDS - set(p))}")
        for field, allowed in (("scope", SCOPES), ("approval", APPROVALS), ("trust", TRUSTS)):
            if p[field] not in allowed:
                raise ValueError(f"{where}: {field}={p[field]!r}, допустимо {list(allowed)}")
        if not isinstance(p["share_personal"], bool):
            raise ValueError(f"{where}: share_personal — true или false")
        if not isinstance(p["token_env"], str) or not p["token_env"]:
            raise ValueError(f"{where}: token_env — имя переменной окружения")
        token = (env.get(p["token_env"]) or "").strip()
        if not token:
            log.warning("агент %s выключен: переменная %s не задана", name, p["token_env"])
            continue
        if token in seen:
            raise ValueError(f"{where}: тот же токен, что у '{seen[token]}' — агентов не различить")
        seen[token] = name
        out[name] = (Agent(name, p["scope"], p["approval"], p["trust"], p["share_personal"]), token)
    return out


def configured(path: str, env) -> dict[str, bool]:
    """{имя: задан ли токен} — для /health и verify.sh. Без токенов."""
    with open(path, encoding="utf-8") as f:
        raw = (yaml.safe_load(f) or {}).get("agents") or {}
    return {n: bool((env.get(p.get("token_env", "")) or "").strip()) for n, p in raw.items()}
