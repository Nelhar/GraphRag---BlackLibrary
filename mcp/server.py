"""MCP-сервер + оркестратор. Транспорт — streamable HTTP на 0.0.0.0:8765/mcp
(README.md: stdio через
границу контейнера не работает). Плюс GET /health для scripts/verify.sh.
"""
import json
import logging
import os
import sys
import time
import uuid

from contextlib import asynccontextmanager

import uvicorn
from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Mount, Route

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from agents import current_agent, load_profiles
from toolctx import ANNOTATIONS as _DEFAULT_ANNOTATIONS
from toolctx import elicit_approve, filter_tools_list, make_threaded
from approval import claim_origin, hide_personal, submit
from auth import BearerAuth
from chunking import chunk_document, detect_lang
from common.sections import assign_sections
from common.embeddings import Embedder, check_model_digest
from common.ids import make_id, normalize
from orchestrator import Orchestrator, merge_fetch, rank_and_trim
from packs import PackRegistry

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
log = logging.getLogger("mcp.server")

EMBED_MODEL = os.environ.get("EMBED_MODEL", "bge-m3")
EMBED_DIM = int(os.environ.get("EMBED_DIM", "1024"))
SEARCH_MAX_RESULTS = int(os.environ.get("SEARCH_MAX_RESULTS", "8"))
SEARCH_SNIPPET_CHARS = int(os.environ.get("SEARCH_SNIPPET_CHARS", "200"))
SEARCH_TOTAL_CHARS = int(os.environ.get("SEARCH_TOTAL_CHARS", "4000"))
FETCH_MAX_IDS = int(os.environ.get("FETCH_MAX_IDS", "5"))
AGENTS_CONFIG = os.environ.get("AGENTS_CONFIG", "/config/agents.yaml")
_ISOLATED = os.environ.get("BL_PERSONAL_ISOLATED") == "1"
# При потере ответа повтор записи может создать вторую заявку.
ANNOTATIONS = {
    scope: hints.model_copy(update={"idempotentHint": False})
    if _ISOLATED and scope in ("write", "admin") else hints
    for scope, hints in _DEFAULT_ANNOTATIONS.items()
}
_isolated = None
if _ISOLATED:
    # Штатный Dockerfile не включает изолированные адаптеры.
    from isolated_mcp import IsolatedMCP, validate_profiles

    # Именованные проекции принимают не больше восьми результатов.
    SEARCH_MAX_RESULTS = min(SEARCH_MAX_RESULTS, 8)
    PROFILES = load_profiles(AGENTS_CONFIG, os.environ)
    validate_profiles(PROFILES)
else:
    import dlq_watcher
    from db import DB
    from l1 import L1Store as L1
    from common import read_clickhouse, read_neo4j

    KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

check_model_digest(os.environ["OLLAMA_URL"], EMBED_MODEL)  # fail-fast до того, как начнём отвечать
embedder = Embedder(base_url=os.environ["OLLAMA_URL"], model=EMBED_MODEL, dim=EMBED_DIM)
pack_registry = PackRegistry(os.environ.get("PACKS_DIR", "/packs"))
if _ISOLATED:
    _isolated = IsolatedMCP(
        PROFILES, bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS"),
        query_timeout_ms=int(os.environ.get("QUERY_TIMEOUT_MS", "8000")),
        read_mode=os.environ.get("READ_MODE", "auto"),
    )
    db, orch = _isolated.reads, _isolated.orch  # db — только клиент именованных чтений.
else:
    l1 = L1(os.environ.get("SQLITE_PATH", "/data/l1.db"), EMBED_DIM)
    db = DB()
    orch = Orchestrator(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        reply_topic="graphrag.reply.v1",
        query_timeout_ms=int(os.environ.get("QUERY_TIMEOUT_MS", "8000")),
        direct={"neo4j": lambda ev: read_neo4j.handle_query(db.neo4j, ev),
                "clickhouse": lambda ev: read_clickhouse.handle_query(db.ch, ev)},
        read_mode=os.environ.get("READ_MODE", "auto"),
    )
    dlq_watcher.start_thread(bootstrap_servers=KAFKA_BOOTSTRAP, topic="graphrag.dlq.v1", l1=l1)

# Защита (аудит A13). Порт слушает только 127.0.0.1, но браузер на этой же
# машине может достучаться до него через DNS rebinding: чужой сайт резолвит
# свой домен в 127.0.0.1 и зовёт write-инструменты. Отсекаем по Host/Origin
# и по обязательному Bearer.
_ALLOWED_HOSTS = ["127.0.0.1:8765", "localhost:8765"]
mcp = FastMCP("graphrag", transport_security=TransportSecuritySettings(
    enable_dns_rebinding_protection=True,
    allowed_hosts=_ALLOWED_HOSTS,
    allowed_origins=[f"http://{h}" for h in _ALLOWED_HOSTS],
))
# Профили агентов (CFG-1). Ошибка в файле — исключение и отказ стартовать:
# сервер с непонятными правами хуже лежащего.
if not _ISOLATED:
    PROFILES = load_profiles(AGENTS_CONFIG, os.environ)
log.info("агенты с токеном: %s", sorted(PROFILES) or "нет")


_threaded, TOOL_SCOPES = make_threaded(mcp)


def _now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _new_ids() -> tuple[str, str]:
    return uuid.uuid4().hex, uuid.uuid4().hex  # correlation_id, batch_id


def _publish(key: str, event: dict, ledger: dict | None):
    orch.publish_ingest("graphrag.ingest.v1", key=key, event=event)
    if ledger is not None:
        l1.ledger_put(event["batch_id"], ledger["source_id"], ledger["chunk_ids"],
                       ledger["entity_ids"], ledger["claim_ids"], event.get("agent"))


def _submit(tool: str, key: str, event: dict, preview: str, ledger: dict | None = None) -> dict | None:
    """Запись по профилю агента (MCP-3): approval=client — публикация как
    раньше (None); elicit/queue — человек решает, ответ pending_approval."""
    # Тела legacy-инструментов используются и отдельно, без запуска модуля.
    if (isolated := globals().get("_isolated")) is not None:
        return isolated.submit(current_agent.get(), tool, key, event, ledger)
    return submit(current_agent.get(), tool, key, event, ledger, preview,
                  publish=_publish, enqueue=l1.pending_add,
                  elicit=lambda message: elicit_approve(mcp, message))


def _ledger(source_id=None, chunk_ids=(), entity_ids=(), claim_ids=()) -> dict:
    return {"source_id": source_id, "chunk_ids": list(chunk_ids),
            "entity_ids": list(entity_ids), "claim_ids": list(claim_ids)}


# =========================== READ ===========================

@mcp.tool(annotations=ANNOTATIONS["read"])
@_threaded("read")
def kb_search(query: str, packs: list[str] | None = None, kinds: list[str] | None = None, limit: int = 8) -> dict:
    """Фаза 1 двухфазного чтения: дешёвые кандидаты (id, заголовок, сниппет, score).
    Не зови kb_fetch на все id из выдачи — если нужны все, запрос был слишком широким.
    У сущности может быть related — id чанков, где о ней написано больше всего:
    kb_fetch по ним даёт доказательство без повторного поиска."""
    packs, kinds = packs or [], kinds or []
    limit = max(1, min(int(limit), SEARCH_MAX_RESULTS))
    qvec = embedder.embed_one(query)

    l1_pack = packs[0] if packs else None
    l1_hits = (_isolated.search_patterns(qvec, l1_pack, limit) if _isolated is not None
               else l1.search(qvec, pack=l1_pack, limit=limit))
    l1_items = [{
        "id": h["id"], "kind": f"l1_{h['kind']}", "title": h["name"], "score": h["score"],
        "snippet": json.dumps(h["payload"], ensure_ascii=False)[:SEARCH_SNIPPET_CHARS],
        "source_id": h["id"], "_l1": True,
    } for h in l1_hits]

    # query_text — для лексической ветки ClickHouse (точные термины, аудит A8).
    result = orch.query(op="search", query_embedding=qvec, query_text=query, packs=packs, limit=limit,
                         filters={"kind": kinds, "lang": None})

    if not (l1_items or result["items"]) and len(set(result["degraded"]) - {"kafka"}) >= 2:
        raise RuntimeError("обе ветки поиска недоступны — искать не в чем")

    found = hide_personal(current_agent.get(), result["items"])   # share_personal (MCP-3)
    items, strong = rank_and_trim(l1_items + found, limit, SEARCH_SNIPPET_CHARS, SEARCH_TOTAL_CHARS)
    out = {"items": items, "degraded": result["degraded"], "took_ms": result["took_ms"]}
    if not strong:
        # Темы в базе, скорее всего, нет: выдача урезана, не выдумывай по ней ответ.
        out["no_strong_match"] = True
    return out


@mcp.tool(annotations=ANNOTATIONS["read"])
@_threaded("read")
def kb_fetch(ids: list[str]) -> list[dict]:
    """Полный текст по id, максимум 5 за вызов (фаза 2 двухфазного чтения)."""
    if _isolated is not None:
        if len(ids) > FETCH_MAX_IDS:
            raise ValueError(f"fetch: максимум {FETCH_MAX_IDS} идентификаторов")
        result = _isolated.fetch.query(op="fetch", ids=ids)
    else:
        ids = list(ids)[:FETCH_MAX_IDS]
        result = orch.query(op="fetch", ids=ids)
    return merge_fetch(hide_personal(current_agent.get(), result["items"]), FETCH_MAX_IDS)


@mcp.tool(annotations=ANNOTATIONS["read"])
@_threaded("read")
def kb_neighbors(id: str, depth: int = 1, rels: list[str] | None = None) -> dict:
    """Рёбра вокруг узла (не объекты целиком): rel, dir (out/in), id/kind/name второго конца.
    Не больше 12 рёбер на тип связи, сначала самые весомые; сколько отрезано — в truncated.
    Полезные rels: MENTIONS (сущность → чанки о ней), NEXT (соседний чанк),
    ABOUT/SUPPORTED_BY (утверждение ↔ сущность/чанк), SIMILAR_TO (мосты между книгами).
    depth=2 даёт взрывной рост — обычно не нужен."""
    rels = rels or []
    depth = max(1, min(int(depth), 2))
    result = orch.query(op="neighbors", id=id, depth=depth, rels=rels, limit=60)
    if not result["items"] and "neo4j" in result["degraded"]:
        raise RuntimeError("граф недоступен")
    agent = current_agent.get()
    rows = hide_personal(agent, hide_personal(agent, result["items"]), "from_origin")
    if depth == 2:
        out = {"edges": [{k: r[k] for k in ("from", "from_name", "rel", "to", "name")}
                         for r in rows]}
        if result["degraded"]:
            out["degraded"] = result["degraded"]      # ["kafka"]: прочитано напрямую
        return out

    edges, shown, totals = [], {}, {}
    hidden = {}
    for r in result["items"]:
        if r not in rows:
            hidden[r["rel"]] = hidden.get(r["rel"], 0) + 1
    for r in rows:
        e = {"rel": r["rel"], "dir": r["dir"], "id": r["id"], "kind": r["kind"], "name": r["name"]}
        if r.get("w") is not None:
            e["w"] = round(r["w"], 2)
        edges.append(e)
        shown[r["rel"]] = shown.get(r["rel"], 0) + 1
        totals[r["rel"]] = r["total"] - hidden.get(r["rel"], 0)
    out = {"edges": edges}
    truncated = {rel: totals[rel] - n for rel, n in shown.items() if totals[rel] > n}
    if truncated:
        out["truncated"] = truncated
    if result["degraded"]:
        out["degraded"] = result["degraded"]
    return out


@mcp.tool(annotations=ANNOTATIONS["read"])
@_threaded("read")
def kb_stats() -> dict:
    """Агрегаты по базе и список активных паков."""
    stats = db.stats()
    stats["packs"] = pack_registry.names()
    return stats


# =========================== WRITE (только по прямой команде человека) ===========================

@mcp.tool(annotations=ANNOTATIONS["write"])
@_threaded("write")
def kb_ingest_document(
    uri: str, text: str, title: str = "", author: str = "", media: str = "book",
    pack: str = "solution-architecture", entities: list[dict] | None = None, relations: list[dict] | None = None,
) -> dict:
    """Документ → чанки → шина. Публикуй только когда человек прямо попросил
    сохранить/залить. entities/relations — то, что ты уже извлёк из текста
    (это делаешь ты, не воркер); типы должны быть из активного пака."""
    pk = pack_registry.get(pack)
    if pk is None:
        raise ValueError(f"неизвестный пак: {pack}. известные: {pack_registry.names()}")
    entities, relations = entities or [], relations or []
    for e in entities:
        if not pk.has_kind(e.get("kind", "")):
            raise ValueError(f"тип '{e.get('kind')}' не описан в паке {pack} — новый тип или опечатка?")

    if not uri.strip():
        raise ValueError("пустой URI")
    source_id = make_id(uri)
    for r in relations:
        if not r.get("from") or not r.get("to") or not pk.relation(r.get("rel")):
            raise ValueError("связь требует from, to и rel из словаря пака")
    if globals().get("_isolated") is not None:
        relations = [{k: r[k] for k in ("from", "rel", "to")} for r in relations]
        if any(not isinstance(value, str) or not value.strip() for r in relations for value in r.values()):
            raise ValueError("поля связи должны быть непустыми строками")
        for e in entities:
            aliases = e.get("aliases", [])
            if (not isinstance(aliases, list) or not all(isinstance(a, str) for a in aliases)
                    or not isinstance(e.get("summary", ""), str)):
                raise ValueError("сущность требует список строк aliases и строку summary")
    pieces = chunk_document(text)
    if not pieces:
        raise ValueError("после чанкинга получилось 0 чанков — пустой документ?")
    sections = assign_sections(pieces)  # контекст главы для эмбеддинга (T2.4)
    chunk_rows = [{
        "chunk_id": make_id(source_id, str(i), piece),
        "index": i, "text": piece, "modality": "text", "lang": detect_lang(piece),
        "section": sections[i],
    } for i, piece in enumerate(pieces)]

    entity_rows = [{
        "entity_id": make_id(pack, e["kind"], normalize(e["name"])),
        "kind": e["kind"], "name": e["name"], "pack": pack,
        "aliases": e.get("aliases", []), "summary": e.get("summary", ""),
    } for e in entities]

    correlation_id, batch_id = _new_ids()
    event = {
        "v": 1, "correlation_id": correlation_id, "ts": _now(), "batch_id": batch_id,
        "op": "upsert", "origin": "human",
        "source": {
            "source_id": source_id, "uri": uri, "title": title or uri.rsplit("/", 1)[-1],
            "author": author, "media": media, "pack": pack,
        },
        "chunks": chunk_rows, "entities": entity_rows, "relations": relations,
    }
    preview = (f"документ «{event['source']['title']}» ({uri}), пак {pack}: {len(chunk_rows)} чанков, "
               f"сущности {[e['name'] for e in entity_rows][:20]}, связей {len(relations)}")
    pending = _submit("kb_ingest_document", source_id, event, preview, _ledger(
        source_id, [c["chunk_id"] for c in chunk_rows], [e["entity_id"] for e in entity_rows]))
    if pending:
        return {**pending, "chunks_queued": 0}
    return {"batch_id": batch_id, "chunks_queued": len(chunk_rows)}


@mcp.tool(annotations=ANNOTATIONS["write"])
@_threaded("write")
def kb_ingest_claim(text: str, confidence: float | None = None, origin: str = "human",
                     derived_from: str | None = None) -> dict:
    """Одна мысль человека → узел Claim. Только по прямой команде ('запомни этот вывод').
    origin='llm' — если утверждение извлёк ты сам из текста, а не сказал человек напрямую."""
    # origin=human весит ×1.3 в поиске — ставить его может только агент с trust=high (MCP-4).
    origin, notice = claim_origin(current_agent.get(), origin)
    claim_id = make_id("claim", normalize(text))
    correlation_id, batch_id = _new_ids()
    event = {
        "v": 1, "correlation_id": correlation_id, "ts": _now(), "batch_id": batch_id,
        "op": "upsert", "origin": origin,
        "claims": [{"claim_id": claim_id, "text": text, "confidence": confidence,
                     "origin": origin, "derived_from": derived_from}],
    }
    pending = _submit("kb_ingest_claim", claim_id, event, f"утверждение ({origin}): {text[:300]}",
                      _ledger(claim_ids=[claim_id]))
    out = {**pending, "claim_id": claim_id} if pending else {"claim_id": claim_id}
    if notice:
        out["notice"] = notice + (". " + out["notice"] if pending else "")
    return out


@mcp.tool(annotations=ANNOTATIONS["write"])
@_threaded("write")
def kb_ingest_image(uri: str, description: str, pack: str = "solution-architecture", title: str = "") -> dict:
    """Структурированное описание изображения (см. README.md)
    → чанк с modality='image'. Файл не копируется, в базе только описание и source_uri."""
    if pack_registry.get(pack) is None:
        raise ValueError(f"неизвестный пак: {pack}")
    if not description.strip():
        raise ValueError("пустое описание")
    if not uri.strip():
        raise ValueError("пустой URI")
    source_id = make_id(uri)
    chunk_id = make_id(source_id, "0", description)
    correlation_id, batch_id = _new_ids()
    event = {
        "v": 1, "correlation_id": correlation_id, "ts": _now(), "batch_id": batch_id,
        "op": "upsert", "origin": "human",
        "source": {"source_id": source_id, "uri": uri, "title": title or uri.rsplit("/", 1)[-1],
                    "author": "", "media": "image", "pack": pack},
        "chunks": [{"chunk_id": chunk_id, "index": 0, "text": description,
                     "modality": "image", "lang": detect_lang(description)}],
    }
    pending = _submit("kb_ingest_image", source_id, event, f"изображение {uri}: {description[:300]}",
                      _ledger(source_id, [chunk_id]))
    return {**pending, "chunk_id": chunk_id} if pending else {"batch_id": batch_id, "chunk_id": chunk_id}


@mcp.tool(annotations=ANNOTATIONS["write"])
@_threaded("write")
def kb_link(from_id: str, rel: str, to_id: str, pack: str = "solution-architecture") -> dict:
    """Явная связь между двумя существующими узлами. Тип связи и допустимые
    kind на концах берутся из словаря пака — произвольные типы не проходят."""
    pk = pack_registry.get(pack)
    if pk is None:
        raise ValueError(f"неизвестный пак: {pack}")
    rel_def = pk.relation(rel)
    if rel_def is None:
        raise ValueError(f"связь '{rel}' не описана в паке {pack}. известные: {list(pk.relations.keys())}")

    a = db.node_kind(from_id)
    b = db.node_kind(to_id)
    if a is None:
        raise ValueError(f"узел {from_id} не найден")
    if b is None:
        raise ValueError(f"узел {to_id} не найден")

    from_kinds = rel_def.get("from")
    from_kinds = [from_kinds] if isinstance(from_kinds, str) else (from_kinds or [])
    to_kinds = rel_def.get("to") or []
    if isinstance(to_kinds, str):
        to_kinds = [to_kinds]
    if from_kinds and a[1] not in from_kinds:
        raise ValueError(f"'{rel}' ждёт from типа {from_kinds}, у {from_id} kind={a[1]}")
    if to_kinds and b[1] not in to_kinds:
        raise ValueError(f"'{rel}' ждёт to одного из {to_kinds}, у {to_id} kind={b[1]}")

    correlation_id, batch_id = _new_ids()
    event = {
        "v": 1, "correlation_id": correlation_id, "ts": _now(), "batch_id": batch_id,
        "op": "upsert", "origin": "human", "relations": [{"from": from_id, "rel": rel, "to": to_id}],
    }
    pending = _submit("kb_link", from_id, event, f"связь {from_id} ({a[1]}) -[{rel}]-> {to_id} ({b[1]}), пак {pack}")
    return {**pending, "from": from_id, "rel": rel, "to": to_id} if pending else {"from": from_id, "rel": rel, "to": to_id}


@mcp.tool(annotations=ANNOTATIONS["admin"])
@_threaded("admin")
def kb_forget(source_id: str | None = None, entity_id: str | None = None,
              claim_id: str | None = None, confirm: bool = False,
              confirmation: str | None = None) -> dict:
    """Сначала запроси превью. После подтверждения человека передай confirm=true и
    полученное confirmation. Результат — заявка оператору, не факт удаления."""
    from common.delete_authority import generation, preview_id
    agent = current_agent.get()
    if agent.scope != 'admin':
        raise PermissionError('admin required')
    targets = [(k, v) for k, v in [('source', source_id), ('entity', entity_id), ('claim', claim_id)] if v]
    if len(targets) != 1:
        raise ValueError('укажи ровно один из: source_id, entity_id, claim_id')
    kind, key = targets[0]
    epoch = generation()
    if source_id:
        preview = db.preview_source_deletion(key)
        target = {'source': {'source_id': key}}
    else:
        label = 'Entity' if kind == 'entity' else 'Claim'
        preview = db.preview_node_deletion(key, label)
        target = {'delete_ids': [key], 'delete_kind': label}
    if not preview['found'] or epoch != generation():
        raise ValueError('цель не найдена или изменилась; повторите просмотр')
    token = preview_id(epoch, agent.name, kind, key, preview)
    if not confirm:
        return {'confirm_required': True, 'preview': preview, 'confirmation': token}
    if token != confirmation:
        raise ValueError('требуется актуальное подтверждение удаления')
    op_id, batch_id = _new_ids()
    event = {'v': 1, 'op_id': op_id, 'generation': epoch, 'correlation_id': op_id,
             'ts': _now(), 'batch_id': batch_id, 'op': 'delete', **target}
    if (isolated := globals().get("_isolated")) is not None:
        return isolated.submit(agent, 'kb_forget', key, event, None)
    event['agent'] = agent.name
    description = f'УДАЛЕНИЕ {kind} {key}: {preview}'
    pid = l1.pending_add(agent.name, 'kb_forget', key, event, None, description)
    return {'pending_approval': pid, 'preview': description,
            'notice': f'Требуется решение оператора: bash scripts/approve.sh approve {pid}'}


@mcp.tool(annotations=ANNOTATIONS["read"])
@_threaded("read")
def kb_ingest_status(batch_id: str) -> dict:
    """Статус партии: done/pending/failed. Индексация асинхронна — вызывай,
    если человек хочет дождаться, а не сразу после kb_ingest_*."""
    isolated = globals().get("_isolated")
    ledger = isolated.batch_status(batch_id) if isolated is not None else l1.ledger_get(batch_id)
    if ledger is None:
        raise ValueError(f"неизвестный batch_id: {batch_id}")
    existing_chunks = db.existing_chunk_ids(ledger["chunk_ids"])
    existing_nodes = db.existing_entity_claim_ids(ledger["entity_ids"] + ledger["claim_ids"])
    total = len(ledger["chunk_ids"]) + len(ledger["entity_ids"]) + len(ledger["claim_ids"])
    done = len(existing_chunks) + len(existing_nodes)
    failed = ledger["failed"] if isolated is not None else len(l1.failures_for(batch_id))
    pending = max(total - done - failed, 0)
    return {"batch_id": batch_id, "done": done, "pending": pending, "failed": failed, "agent": ledger["agent"]}


filter_tools_list(mcp, TOOL_SCOPES)


# =========================== ASGI-приложение ===========================

async def health(request):
    return JSONResponse({
        "status": "ok", "service": "graphrag-mcp",
        "embed_model": EMBED_MODEL, "embed_dim": EMBED_DIM,
        "packs": pack_registry.names(),
    })


@asynccontextmanager
async def lifespan(_app):
    # streamable-http сессии FastMCP держат свой task group в session_manager —
    # без run() он не инициализирован, и любой запрос к /mcp падает 500
    # ("Task group is not initialized"), т.к. смонтированный Mount("/", ...)
    # не получает ASGI lifespan сам по себе.
    async with mcp.session_manager.run():
        yield


app = BearerAuth(Starlette(
    routes=[
        Route("/health", health, methods=["GET"]),
        Mount("/", app=mcp.streamable_http_app()),
    ],
    lifespan=lifespan,
), PROFILES)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8765, log_level="info")
