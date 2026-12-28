"""Инкрементальное обогащение графа (T3.2, аудит A10).

Своя группа на graphrag.ingest.v1. На событие с источником и чанками сразу
строит точные, локальные рёбра — теми же функциями, что полная пересборка
(common/enrich.py), поэтому `enrich.sh plan` после них показывает 0:
  NEXT      — между соседними chunk_index (граница с уже залитыми — из Neo4j
              или из недавних событий того же источника);
  MENTIONS  — чанк → сущность по матчерам из graph_v2.yaml и паков.
SIMILAR_TO / ABOUT / SUPPORTED_BY зависят от всего корпуса (top-k, пороги)
и инкрементально не сходятся с пересборкой — их строит `enrich.sh apply`,
а verify.sh предупреждает, когда граф устарел.

Рёбра публикуются обратно в ingest с ключом source_id: та же партиция, что
у исходного события, поэтому worker-neo4j применит их после создания чанков.
Свои события (origin=enrich) и события без чанков пропускаются — без цикла.
"""
import functools
import json
import logging
import os
import sys
import time
import uuid
from collections import OrderedDict

import yaml
from confluent_kafka import Producer

from common.enrich import load_packs, plan_entities, plan_mentions, plan_next
from common.kafka_security import kafka_bootstrap_servers, kafka_tls
from common.quality import classify
from kafka_worker import Worker

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", stream=sys.stdout)
log = logging.getLogger("worker.enrich")

TOPIC = "graphrag.ingest.v1"
TARGET_TTL_S = int(os.environ.get("ENRICH_TARGET_TTL_S", "300"))
RECENT_SOURCES = 64          # сколько источников помнить для границ NEXT
_ISOLATED = os.environ.get("BL_PERSONAL_ISOLATED") == "1"


@functools.cache
def driver():
    if _ISOLATED:
        raise RuntimeError("в изолированном режиме прямое чтение Neo4j запрещено")
    from neo4j import GraphDatabase

    return GraphDatabase.driver(
        os.environ["NEO4J_URI"], auth=(os.environ.get("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"]))


@functools.cache
def _read_client():
    from common import isolated_ipc

    timeout = int(os.environ.get("QUERY_TIMEOUT_MS", "5000")) / 1000
    return isolated_ipc.Client("read-enrich", timeout=timeout)


@functools.cache
def producer():
    return Producer({"bootstrap.servers": kafka_bootstrap_servers(), "acks": "all",
                     "enable.idempotence": True, "compression.type": "zstd", **kafka_tls()})


_target: dict = {}
_target_at = 0.0
_recent: "OrderedDict[str, dict[int, str]]" = OrderedDict()   # source_id -> {chunk_index: chunk_id}


def target(force: bool = False) -> dict:
    """Целевой набор сущностей — как в полной пересборке (plan_entities).
    Обновляется по TTL и когда в события приходят новые сущности."""
    global _target, _target_at
    if not force and _target_at and time.monotonic() - _target_at < TARGET_TTL_S:
        return _target
    with open(os.environ.get("ENRICH_SPEC", "/spec/graph_v2.yaml"), encoding="utf-8") as stream:
        spec = yaml.safe_load(stream)
    packs = load_packs(os.environ.get("PACKS_DIR", "/packs"))
    if _ISOLATED:
        snapshot = _read_client().call("target_snapshot", {})
        fields = ("entities", "entity_edges", "sources")
        if (type(snapshot) is not dict or snapshot.keys() != set(fields)
                or any(type(snapshot[key]) is not list for key in fields)):
            raise RuntimeError("некорректный снимок обогащения")
        entities, ent_edges, sources = (snapshot[key] for key in fields)
    else:
        with driver().session() as s:
            entities = s.run(
                "MATCH (e:Entity) OPTIONAL MATCH (src:Source)-[:MENTIONS]->(e) "
                "RETURN e.id AS id, e.name AS name, e.pack AS pack, e.kind AS kind, "
                "e.aliases AS aliases, e.summary AS summary, collect(src.id) AS sources").data()
            ent_edges = s.run(
                "MATCH (a:Entity)-[r]->(b:Entity) WHERE NOT type(r) IN "
                "['MENTIONS','NEXT','ABOUT','SUPPORTED_BY','SIMILAR_TO'] "
                "RETURN a.id AS from, type(r) AS rel, b.id AS to").data()
            sources = s.run("MATCH (s:Source) RETURN s.id AS id, s.title AS title").data()
    src_by_key = {}
    for key, sp in spec["sources"].items():
        m = [x for x in sources if sp["title"] in (x["title"] or "")]
        if len(m) == 1:
            src_by_key[key] = m[0]["id"]
    new, _events, rep = plan_entities(spec, packs, entities, ent_edges, src_by_key)
    if rep.get("errors"):
        log.error("спецификация графа с ошибками (%d) — оставляю прежний набор: %s",
                  len(rep["errors"]), rep["errors"][:3])
        if not _target:
            raise RuntimeError("нет рабочего набора сущностей для MENTIONS")
        return _target
    _target, _target_at = new, time.monotonic()
    log.info("набор сущностей обновлён: %d", len(_target))
    return _target


def _neighbours(source_id: str, indices: list[int]) -> dict[int, str]:
    known = dict(_recent.get(source_id, {}))
    first, last = min(indices), max(indices)
    if _ISOLATED:
        bounds = [first] if first == last else [first, last]
        remote = _read_client().call("chunk_neighbors", {"source_id": source_id, "indices": bounds})
        if type(remote) is not dict or remote.keys() - {first - 1, last + 1}:
            raise RuntimeError("некорректные границы чанков")
        # Проекция может отставать от событий, уже увиденных этим воркером.
        return {**remote, **known}

    want = [i for i in (first - 1, last + 1) if i >= 0 and i not in known]
    if want:
        with driver().session() as s:
            for r in s.run("MATCH (c:Chunk {source_id: $sid}) WHERE c.index IN $idx "
                           "RETURN c.index AS i, c.id AS id", sid=source_id, idx=want):
                known[r["i"]] = r["id"]
    return known


def edges_for(ev: dict) -> list[dict]:
    src = ev["source"]
    sid = src["source_id"]
    rows = [{"chunk_id": c["chunk_id"], "source_id": sid, "chunk_index": c["index"],
             "text": c["text"], "quality": classify(c["text"])} for c in ev["chunks"]]
    known = _neighbours(sid, [r["chunk_index"] for r in rows])
    mine = {r["chunk_index"]: r["chunk_id"] for r in rows}
    all_rows = rows + [{"chunk_id": cid, "source_id": sid, "chunk_index": i}
                       for i, cid in known.items() if i not in mine]
    out = []
    current_ids = set(mine.values())
    for (a, rel, b) in plan_next(all_rows):
        if a in current_ids or b in current_ids:
            out.append({"from": a, "rel": rel, "to": b, "props": None})
    for (a, rel, b), props in plan_mentions(target(), rows)[0].items():
        out.append({"from": a, "rel": rel, "to": b, "props": props})
    _recent[sid] = {**known, **mine}
    _recent.move_to_end(sid)
    while len(_recent) > RECENT_SOURCES:
        _recent.popitem(last=False)
    return out


def _plan_batch(events: list[dict]):
    for ev in events:
        if ev.get("origin") == "enrich" or ev.get("agent") == "enrich" or ev.get("op") == "delete" or not ev.get("source") or not ev.get("chunks"):
            continue
        rels = edges_for(ev)
        if rels:
            yield ev, rels


def process_batch(events: list[dict]) -> None:
    if any(ev.get("entities") for ev in events):
        target(force=True)       # новые сущности — новые матчеры
    plans = _plan_batch(events)
    if _ISOLATED:
        # Сбой чтения даже последнего события не должен выпустить часть батча.
        recent_before = _recent.copy()
        try:
            plans = list(plans)
        except Exception:
            _recent.clear()
            _recent.update(recent_before)
            raise

    errors = []
    published = 0
    for ev, rels in plans:
        body = {"v": 1, "correlation_id": uuid.uuid4().hex, "batch_id": ev.get("batch_id"),
                "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "op": "upsert",
                "origin": "enrich", "agent": "enrich", "relations": rels}   # agent → created_by (WRK-4)
        producer().produce(TOPIC, callback=lambda err, msg: err and errors.append(err), key=ev["source"]["source_id"].encode(),
                           value=json.dumps(body, ensure_ascii=False).encode())
        published += len(rels)
    if published:
        if producer().flush(30) or errors:
            raise RuntimeError("не все события рёбер доставлены в Kafka")
        log.info("опубликовано рёбер: %d", published)


if __name__ == "__main__":
    target(force=True)
    Worker(
        name="enrich",
        group_id="graphrag-enrich",
        topics=[TOPIC],
        dlq_topic="graphrag.dlq.v1",
        process_batch=process_batch,
        batch_size=64,
        batch_timeout_s=5.0,
        max_retries=int(os.environ.get("MAX_RETRIES", "3")),
    ).run()
