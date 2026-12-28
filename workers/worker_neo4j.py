"""Консьюмер graphrag.ingest.v1 → граф. Эмбеддинги считает сам (не приходят в событии).

Ядро схемы не знает про домен: пишет только Source/Chunk/Entity/Claim
и связи: системные (HAS_CHUNK/MENTIONS/DERIVED_FROM/NEXT/ABOUT/SUPPORTED_BY/
SIMILAR_TO) и <из пака>. Типы связей из паков проверяет MCP-сервер; воркер —
вторая линия: тип вне common.provenance.REL_TYPE_RE не применяется
(apoc.merge.relationship создал бы ребро любого типа), а уходит в DLQ.
"""
import functools
import json
import logging
import os
import sys
import threading
import time

from neo4j import GraphDatabase

from common.destructive import is_destructive
from common.embeddings import Embedder, check_model_digest
from common.kafka_security import kafka_bootstrap_servers, kafka_tls
from common.provenance import is_rel_type
from kafka_worker import Worker, segment_ops
import query_responder
from common import read_neo4j
from common.read_neo4j import _node_by_id
from common.quality import classify

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
log = logging.getLogger("worker.neo4j")


# Лениво: модуль должен импортироваться без живого Neo4j (тесты).
@functools.cache
def driver():
    return GraphDatabase.driver(
        os.environ["NEO4J_URI"],
        auth=(os.environ.get("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"]),
    )

@functools.cache
def embedder():
    return Embedder(
        base_url=os.environ["OLLAMA_URL"],
        model=os.environ.get("EMBED_MODEL", "bge-m3"),
        dim=int(os.environ.get("EMBED_DIM", "1024")),
    )

# Кто записал (план llm-fallback, WRK-1): created_by — при создании, навсегда;
# updated_by/updated_at — при повторном upsert. row.agent = null (событие без
# agent: до 2026-10, inject.py, reindex) — ничего из этого не трогаем.
_UPDATED = """{v}.updated_by = coalesce(row.agent, {v}.updated_by),
              {v}.updated_at = CASE WHEN row.agent IS NULL THEN {v}.updated_at ELSE datetime() END"""

_UPSERT_SOURCES = """
UNWIND $rows AS row
MERGE (s:Source {id: row.id})
ON CREATE SET s.uri = row.uri, s.title = row.title, s.author = row.author,
              s.media = row.media, s.ingested_at = datetime(), s.created_by = row.agent
ON MATCH  SET s.title = row.title, s.author = row.author, s.media = row.media,
              """ + _UPDATED.format(v="s") + """
"""

_UPSERT_CHUNKS = """
UNWIND $rows AS row
MATCH (s:Source {id: row.source_id})
MERGE (c:Chunk {id: row.id})
ON CREATE SET c.source_id = row.source_id, c.index = row.index,
              c.text_preview = row.text_preview, c.modality = row.modality, c.created_by = row.agent
ON MATCH  SET c.text_preview = row.text_preview,
              """ + _UPDATED.format(v="c") + """
SET c.quality = row.quality
MERGE (s)-[h:HAS_CHUNK]->(c)
ON CREATE SET h.created_by = row.agent
"""

# Разметка качества уже существующих чанков (scripts/quality_apply.py, A9).
_SET_CHUNK_QUALITY = """
UNWIND $rows AS row
MATCH (c:Chunk {id: row.chunk_id})
SET c.quality = row.quality
"""

_UPSERT_ENTITIES = """
UNWIND $rows AS row
MERGE (e:Entity {id: row.id})
ON CREATE SET e.pack = row.pack, e.kind = row.kind, e.name = row.name,
              e.aliases = row.aliases, e.summary = row.summary,
              e.embedding = row.embedding, e.created_at = datetime(), e.created_by = row.agent
ON MATCH  SET e.summary = coalesce(row.summary, e.summary), e.pack = row.pack,
              e.aliases = row.aliases, e.embedding = row.embedding,
              e.updated_at = datetime(), e.updated_by = coalesce(row.agent, e.updated_by)
WITH e, row
UNWIND coalesce(row.source_ids, CASE WHEN row.source_id IS NULL THEN [] ELSE [row.source_id] END) AS sid
MATCH (s:Source {id: sid})
MERGE (s)-[m:MENTIONS]->(e)
ON CREATE SET m.created_by = row.agent
"""

_UPSERT_CLAIMS = """
UNWIND $rows AS row
MERGE (cl:Claim {id: row.id})
ON CREATE SET cl.text = row.text, cl.confidence = row.confidence,
              cl.origin = row.origin, cl.embedding = row.embedding,
              cl.created_at = datetime(), cl.created_by = row.agent
ON MATCH  SET cl.confidence = row.confidence, cl.embedding = row.embedding,
              """ + _UPDATED.format(v="cl") + """
WITH cl, row WHERE row.derived_from IS NOT NULL
""" + _node_by_id("n", "row.derived_from", "row") + """
MERGE (cl)-[d:DERIVED_FROM]->(n)
ON CREATE SET d.created_by = row.agent
RETURN count(*)
"""

# props на ребре: вес/происхождение (w, origin, inferred). Для системных рёбер,
# которые пересчитываются скриптом, свежие props перезаписывают старые.
# create_props = props + created_by: только при создании (WRK-1), при
# повторном merge created_by не перетирается.
_MERGE_RELATIONS = """
UNWIND $rows AS row
""" + _node_by_id("a", "row.from", "row") + """
""" + _node_by_id("b", "row.to", "row, a") + """
CALL apoc.merge.relationship(a, row.rel, {}, coalesce(row.create_props, {}), b, coalesce(row.props, {})) YIELD rel
RETURN count(rel)
"""

_EXISTING_IDS = """
UNWIND $ids AS id
""" + _node_by_id("n", "id", "id") + """
RETURN collect(DISTINCT n.id) AS ids
"""

_DELETE_ENTITIES = """
UNWIND $ids AS id
MATCH (n:Entity {id: id}) WHERE labels(n) = ['Entity']
DETACH DELETE n
"""

_DELETE_CLAIMS = """
UNWIND $ids AS id
MATCH (n:Claim {id: id}) WHERE labels(n) = ['Claim']
DETACH DELETE n
"""

_NODE_DELETE_QUERIES = {"Entity": _DELETE_ENTITIES, "Claim": _DELETE_CLAIMS}

# Удаление конкретного ребра (ошибочная связь, пересчёт системных рёбер).
_DELETE_RELATIONS = """
UNWIND $rows AS row
""" + _node_by_id("a", "row.from", "row") + """
MATCH (a)-[r]->(b {id: row.to}) WHERE type(r) = row.rel
DELETE r
"""

_DELETE_SOURCE = """
MATCH (s:Source {id: $source_id})
WHERE NOT (s:Entity AND s:Claim)
OPTIONAL MATCH (s)-[:MENTIONS]->(cand:Entity)
WHERE NOT cand:Claim
WITH s, collect(DISTINCT cand) AS candidates
OPTIONAL MATCH (s)-[:HAS_CHUNK]->(c:Chunk)
WHERE NOT (c:Entity AND c:Claim)
WITH s, candidates, collect(c) AS chunks
FOREACH (x IN chunks | DETACH DELETE x)
DETACH DELETE s
WITH candidates
UNWIND candidates AS e
WITH e WHERE e IS NOT NULL AND COUNT { (e)--() } = 0
DETACH DELETE e
RETURN count(e) AS orphans_deleted
"""


def _text_for_entity(e: dict) -> str:
    summary = e.get("summary") or ""
    return f"{e['name']}: {summary}" if summary else e["name"]


def _collect_upsert(events: list[dict]) -> dict:
    seg = {"sources": [], "chunks": [], "entities": [], "claims": [], "relations": [], "delete_relations": [],
           "chunk_quality": []}
    for ev in events:
        agent = ev.get("agent")   # кто записал (MCP-4); None — не трогаем created_by
        src = ev.get("source")
        if src:
            seg["sources"].append({
                "id": src["source_id"], "uri": src["uri"], "title": src.get("title", ""),
                "author": src.get("author", ""), "media": src.get("media", "note"), "agent": agent,
            })
            for c in ev.get("chunks") or []:
                seg["chunks"].append({
                    "id": c["chunk_id"], "source_id": src["source_id"], "index": c["index"],
                    "text_preview": c["text"][:300], "modality": c.get("modality", "text"),
                    "quality": classify(c["text"]), "agent": agent,
                })
            for e in ev.get("entities") or []:
                seg["entities"].append({**e, "id": e["entity_id"], "source_id": src["source_id"], "agent": agent})
        else:
            # Событие без источника (обогащение графа): MENTIONS — из source_ids сущности, если есть.
            for e in ev.get("entities") or []:
                seg["entities"].append({**e, "id": e["entity_id"], "source_id": None, "agent": agent})
        for cl in ev.get("claims") or []:
            seg["claims"].append({**cl, "id": cl["claim_id"], "_ev": _ev_ref(ev), "agent": agent})
        for r in ev.get("relations") or []:
            if not isinstance(r, dict) or "rel" not in r:
                raise ValueError("Связь должна быть объектом с полем rel")
            for key in ("from", "to"):
                endpoint = r.get(key)
                if not isinstance(endpoint, str) or not endpoint.strip():
                    raise ValueError(f"Поле {key} связи должно быть непустой строкой")
            props = r.get("props")
            # NEXT от worker-enrich передаёт null: APOC получает пустую карту.
            if props is not None and not isinstance(props, dict):
                raise ValueError("Свойства связи должны быть объектом или null")
            seg["relations"].append({**r, "_ev": _ev_ref(ev), "props": props,
                                     "create_props": {**(props or {}), "created_by": agent} if agent else props})
        seg["delete_relations"].extend(ev.get("delete_relations") or [])
        seg["chunk_quality"].extend(ev.get("chunk_quality") or [])
    return seg


def _embed(segments: list[tuple[str, dict]]) -> None:
    """Эмбеддинги — одним вызовом на весь батч по каждому типу, не по сегменту."""
    entities = [e for op, seg in segments if op == "upsert" for e in seg["entities"]]
    claims = [c for op, seg in segments if op == "upsert" for c in seg["claims"]]
    if entities:
        for e, v in zip(entities, embedder().embed_batch([_text_for_entity(e) for e in entities]), strict=True):
            e["embedding"] = v
            e.setdefault("aliases", [])
            e.setdefault("source_ids", None)
    if claims:
        for cl, v in zip(claims, embedder().embed_batch([cl["text"] for cl in claims]), strict=True):
            cl["embedding"] = v
            cl.setdefault("confidence", None)
            cl.setdefault("origin", "human")
            cl.setdefault("derived_from", None)


def _ev_ref(ev: dict) -> dict:
    return {"batch_id": ev.get("batch_id"), "correlation_id": ev.get("correlation_id")}


def _existing_ids(tx, ids: set[str]) -> set[str]:
    if not ids:
        return set()
    rec = tx.run(_EXISTING_IDS, ids=sorted(ids)).single()
    return set(rec["ids"]) if rec else set()


def _run_upsert(tx, seg: dict) -> list[dict]:
    """Пишет сегмент; возвращает связи/DERIVED_FROM, у которых нет конца.

    MATCH по отсутствующему id даёт 0 строк без ошибки — раньше такая связь
    молча не создавалась (аудит A15). Проверяем после записи узлов сегмента:
    транзакция видит свои записи, так что концы из этого же батча найдутся."""
    if seg["sources"]:
        tx.run(_UPSERT_SOURCES, rows=seg["sources"])
    if seg["chunks"]:
        tx.run(_UPSERT_CHUNKS, rows=seg["chunks"])
    # Сущности без source тоже пишутся (kb_ingest без документа), MENTIONS — если есть откуда.
    if seg["entities"]:
        tx.run(_UPSERT_ENTITIES, rows=seg["entities"])
    if seg["claims"]:
        tx.run(_UPSERT_CLAIMS, rows=seg["claims"])

    wanted = {x for r in seg["relations"] for x in (r["from"], r["to"])}
    wanted |= {c["derived_from"] for c in seg["claims"] if c.get("derived_from")}
    present = _existing_ids(tx, wanted)
    missing = [
        {"from": c["id"], "rel": "DERIVED_FROM", "to": c["derived_from"], **c["_ev"]}
        for c in seg["claims"] if c.get("derived_from") and c["derived_from"] not in present
    ]

    rels = []
    for r in seg["relations"]:
        if not is_rel_type(r["rel"]):
            missing.append({"from": r["from"], "rel": str(r["rel"])[:80], "to": r["to"], **r["_ev"],
                            "kind": "bad_rel_type"})
        elif r["from"] in present and r["to"] in present:
            r.setdefault("props", None)
            rels.append(r)
        else:
            missing.append({"from": r["from"], "rel": r["rel"], "to": r["to"], **r["_ev"],
                            "absent": [x for x in (r["from"], r["to"]) if x not in present]})
    if rels:
        tx.run(_MERGE_RELATIONS, rows=rels)
    if seg["delete_relations"]:
        tx.run(_DELETE_RELATIONS, rows=seg["delete_relations"])
    if seg["chunk_quality"]:
        tx.run(_SET_CHUNK_QUALITY, rows=seg["chunk_quality"])
    return missing


def _run_delete(tx, ev: dict) -> None:
    if 'delete_ids' in ev or 'delete_kind' in ev:
        kind = ev.get('delete_kind')
        query = _NODE_DELETE_QUERIES.get(kind) if isinstance(kind, str) else None
        if query is None or not ev.get('delete_ids') or 'source' in ev:
            raise ValueError('invalid node delete kind or target')
        tx.run(query, ids=ev['delete_ids'])
        return
    src = ev.get("source") or {}
    if src.get("source_id"):
        tx.run(_DELETE_SOURCE, source_id=src["source_id"])


def process_batch(events: list[dict]) -> None:
    prepare_batch(events)()


def prepare_batch(events: list[dict]):
    # Сегменты применяются строго по порядку событий в одной транзакции:
    # delete, пришедший после upsert того же источника, не должен стереть
    # upsert, пришедший после него (аудит A1).
    segments = [(op, _collect_upsert(evs) if op == "upsert" else evs[0]) for op, evs in segment_ops(events)]
    _embed(segments)
    destructive = any(is_destructive(ev) for ev in events)
    return lambda: _write_segments(segments, destructive)


def _write_segments(segments, destructive):
    def tx_fn(tx):
        # execute_write может повторить функцию — копим заново на каждой попытке.
        missing = []
        for op, payload in segments:
            if op == "upsert":
                missing.extend(_run_upsert(tx, payload))
            else:
                _run_delete(tx, payload)
        return missing

    with driver().session() as session:
        if destructive:
            # Потеря ответа на commit не разрешает повторить удаление.
            with session.begin_transaction() as tx:
                missing = tx_fn(tx)
                tx.commit()
        else:
            missing = session.execute_write(tx_fn)
    if missing:
        # После коммита: остальное событие уже записано, в DLQ — только потерянное.
        report_missing_endpoints(missing)


@functools.cache
def _dlq_producer():
    from confluent_kafka import Producer
    return Producer({"bootstrap.servers": kafka_bootstrap_servers(), "acks": "all", **kafka_tls()})


_FAILURE_TEXT = {
    "missing_endpoints": "связей без существующего конца — не созданы",
    "bad_rel_type": "связей с недопустимым типом (не ^[A-Z][A-Z0-9_]{1,40}$) — не созданы",
}


def report_missing_endpoints(missing: list[dict]) -> None:
    """Частичный отказ: связи без конца или с мусорным типом — в DLQ, событие
    целиком не роняем. Ретрай не помогает: конец может прийти из другой
    партиции когда угодно, а ожидание блокирует партицию. Человек доводит
    связь через kb_link."""
    by_batch: dict[tuple, list[dict]] = {}
    for m in missing:
        by_batch.setdefault((m.get("batch_id"), m.get("correlation_id"), m.get("kind", "missing_endpoints")),
                            []).append({k: m[k] for k in ("from", "rel", "to", "absent") if k in m})
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    if not by_batch:
        return
    producer = _dlq_producer()
    receipts = []
    for (batch_id, correlation_id, kind), rels in by_batch.items():
        payload = {
            "v": 1, "batch_id": batch_id, "correlation_id": correlation_id, "op": "upsert",
            "relations": rels,
            "failure": {"worker": "neo4j", "kind": kind, "attempts": 0,
                        "last_error": f"{len(rels)} {_FAILURE_TEXT[kind]}",
                        "failed_at": now},
        }
        # У разных групп может совпадать ключ Kafka. Подтверждение относится
        # только к своему вызову produce, независимо от порядка ответов.
        receipt = []
        receipts.append(receipt)
        producer.produce(
            "graphrag.dlq.v1",
            callback=lambda err, msg, receipt=receipt: receipt.append(err),
            key=(correlation_id or batch_id or "").encode(),
            value=json.dumps(payload, ensure_ascii=False).encode(),
        )
        log.warning("%s n=%d", kind, len(rels))
    if producer.flush(10) or any(len(r) != 1 or r[0] is not None for r in receipts):
        raise RuntimeError("Ошибка доставки частичного отказа в DLQ")


def handle_query(ev: dict) -> list[dict]:
    # Запросы чтения — в common/read_neo4j.py: их же вызывает MCP в режиме
    # чтения без Kafka (T3.3).
    return read_neo4j.handle_query(driver(), ev)


if __name__ == "__main__":
    # Эмбеддер ленивый — сверяем модель явно при старте, а не на первом батче.
    check_model_digest(os.environ["OLLAMA_URL"], os.environ.get("EMBED_MODEL", "bge-m3"))
    threading.Thread(
        target=query_responder.run,
        kwargs=dict(
            backend="neo4j",
            group_id="graphrag-neo4j-query",
            topic="graphrag.query.neo4j.v1",
            default_reply_topic="graphrag.reply.v1",
            handle=handle_query,
        ),
        daemon=True,
    ).start()

    Worker(
        name="neo4j",
        group_id="graphrag-neo4j",
        topics=["graphrag.ingest.v1"],
        dlq_topic="graphrag.dlq.v1",
        process_batch=process_batch,
        prepare_batch=prepare_batch,
        batch_size=64,
        batch_timeout_s=5.0,
        max_retries=int(os.environ.get("MAX_RETRIES", "3")),
    ).run()
