"""Происхождение записей: имена агентов и допустимые типы связей.

Одна реализация для mcp/ (профили, событие ingest) и воркеров (created_by,
защита от мусорных типов связей) — как make_id в common/ids.py.
"""
import re

# Имя агента = имя профиля в config/agents.yaml и значение created_by в базах.
AGENT_NAME_RE = re.compile(r"^[a-z][a-z0-9-]{1,31}$")

# Системные агенты: пишут без профиля и токена (не через MCP).
SYSTEM_AGENTS = frozenset({"enrich", "script"})

# Тип связи Neo4j: apoc.merge.relationship принимает любую строку как тип —
# без этой проверки опечатка или инъекция в rel становится новым типом ребра.
REL_TYPE_RE = re.compile(r"^[A-Z][A-Z0-9_]{1,40}$")


def is_agent_name(name) -> bool:
    return isinstance(name, str) and bool(AGENT_NAME_RE.match(name))


def is_rel_type(rel) -> bool:
    return isinstance(rel, str) and bool(REL_TYPE_RE.match(rel))
