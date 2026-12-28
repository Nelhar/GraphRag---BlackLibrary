"""Подтверждение записи сервером и фильтр личных утверждений (план llm-fallback, MCP-3).

Без зависимостей от стека: публикация, очередь и elicitation передаются
функциями — логика проверяется тестом (tests/test_approval.py).
"""
import json
import sqlite3

from agents import Agent

APPROVE_CMD = "bash scripts/approve.sh approve {id}"
APPROVAL_CLI_PROTOCOL = "approval-cli-v3"


class Rejected(PermissionError):
    """Человек отказал в записи (elicitation)."""


def submit(agent: Agent, tool: str, key: str, event: dict, ledger: dict, preview: str,
           *, publish, enqueue, elicit) -> dict | None:
    """Запись агента: опубликовать сразу, спросить человека или поставить в очередь.

    publish(key, event, ledger) — публикация и журнал партий;
    enqueue(agent, tool, key, event, ledger, preview) -> id — строка pending_writes;
    elicit(message) -> True/False, или None, если клиент elicitation не умеет.
    Возвращает None, если опубликовано (инструмент отвечает как раньше),
    иначе ответ «ждёт подтверждения».

    Событие получает agent (MCP-4): воркеры пишут его в created_by."""
    event["agent"] = agent.name
    if agent.approval == "client":
        publish(key, event, ledger)
        return None
    if agent.approval == "elicit":
        answer = elicit(f"Агент {agent.name} просит записать в базу знаний ({tool}):\n{preview}")
        if answer is True:
            publish(key, event, ledger)
            return None
        if answer is False:
            raise Rejected("запись отклонена человеком")
        # None — клиент не умеет elicitation: в очередь, как queue
    pid = enqueue(agent.name, tool, key, event, ledger, preview)
    return {
        "pending_approval": pid,
        "preview": preview,
        "notice": f"Запись ждёт подтверждения человека: {APPROVE_CMD.format(id=pid)}. "
                  "Скажи человеку эту команду; сама запись ещё не сделана.",
    }


def claim_origin(agent: Agent, origin: str) -> tuple[str, str | None]:
    """origin=human весит ×1.3 в поиске и считается мыслью человека — ставить
    его может только агент с trust=high. Остальным — llm и объяснение (MCP-4)."""
    if origin == "llm" or agent.trust == "high":
        return origin, None
    return "llm", (f"origin={origin!r} заменён на 'llm': агенту {agent.name} "
                   "не доверено записывать мысли человека")


# ---- личные утверждения (share_personal) ----
# Узел Claim с origin != 'llm' (human или не указан) считается мыслью человека.
# Закрыто по умолчанию: непонятное происхождение не уходит агенту без доступа.
# У не-Claim origin в выдаче — None (запросы read_neo4j отдают его только для Claim).

def is_personal(origin) -> bool:
    return origin is not None and origin != "llm"


def hide_personal(agent: Agent, items: list[dict], field: str = "origin") -> list[dict]:
    if agent.share_personal:
        return items
    return [it for it in items if not is_personal(it.get(field))]


# ---- решение человека (scripts/approve.py, SCR-2) ----

def approve_pending_v1(l1, pid: int, publish, new_ids, now) -> dict:
    """Выполнить только устойчивую queued. publish возвращается лишь после ACK."""
    try:
        job = l1.prepare_approval(pid, new_ids, now)
    except sqlite3.Error:
        raise RuntimeError(f"запись #{pid}: решение не зафиксировано (ошибка SQLite)") from None
    key = f"запись #{pid}, batch_id={job['batch_id']}, correlation_id={job['correlation_id']}"
    if job["state"] == "queued":
        try:
            won = l1.claim_approval(pid)
            if not won:
                job = l1.approval_job(pid)
        except ValueError as exc:
            raise RuntimeError(f"{key}: {exc}") from None
        except (sqlite3.Error, RuntimeError):
            raise RuntimeError(f"{key}: захват не подтверждён; сверить работу") from None
        if won:
            try:
                publish(job["key"], json.loads(job["event_json"]))
            except Exception:
                _mark_unknown(l1, pid)
                raise RuntimeError(f"{key}: доставка неизвестна; сверить транспорт, не переотправлять") from None
            try:
                job = l1.finish_approval(pid)
            except Exception:
                _mark_unknown(l1, pid)
                raise RuntimeError(f"{key}: ACK получен, локальное завершение не подтверждено; не переотправлять") from None
    state = job["state"] if job else None
    if state == "acknowledged":
        return {"approved": pid, "batch_id": job["batch_id"], "agent": job["agent"], "tool": job["tool"]}
    if state == "conflict":
        raise RuntimeError(f"{key}: ACK получен, конфликт локального завершения; не переотправлять")
    if state == "sending":
        raise RuntimeError(f"{key}: занято или доставка неизвестна (sending); не переотправлять")
    raise RuntimeError(f"{key}: доставка неизвестна; сверить транспорт, не переотправлять")


def _mark_unknown(l1, pid):
    try:
        l1.mark_approval_unknown(pid)
    except (sqlite3.Error, RuntimeError):
        # Устойчивый sending сам запрещает повтор; чужие терминальные состояния не трогаем.
        pass
