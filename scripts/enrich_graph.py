"""Обогащение графа: приводит граф к scripts/data/graph_v2.yaml и строит
системные рёбра. Запуск — через scripts/enrich.sh (сервис bl-maint).

    plan   — посчитать и показать, ничего не публикуя (по умолчанию)
    apply  — опубликовать изменения в graphrag.ingest.v1

Шаги (--steps, по умолчанию все):
    entities    миграция pack/kind + новые сущности + связи Entity→Entity
    mentions    Chunk-MENTIONS->Entity по имени/алиасам/match в тексте чанка
    next        Chunk-NEXT->Chunk по chunk_index внутри источника
    claims      Claim-ABOUT->Entity, Claim-SUPPORTED_BY->Chunk
    similar     Entity-SIMILAR_TO->Entity, Chunk-SIMILAR_TO->Chunk (inferred)
    repack      перенос чанков в ClickHouse в пак источника (прямая запись,
                pack — ключ партиционирования, через ingest его не сменить)

Запись идёт через Kafka, как любой ingest: воркер — единственный, кто пишет
в Neo4j. Все события — с одним ключом, то есть в одну партицию и строго по
порядку: сущности раньше рёбер к ним, удаление старых id — после создания новых.

Repack выполняется только после ACK всех сообщений этой партии, если они есть.
Системные рёбра пересчитываются целиком: чего нет в новом расчёте — удаляется.
При частичном результате сверить batch_id, не повторять вслепую.
"""
import argparse
import json
import os
import re
import sys
import time
import uuid
from collections import defaultdict

import clickhouse_connect
import httpx
import numpy as np
import yaml
from confluent_kafka import Producer
from neo4j import GraphDatabase

from common.enrich import (REL_BATCH, entity_matcher, load_packs, plan_entities,  # noqa: F401
                           plan_mentions, plan_next)
from common.kafka_security import kafka_bootstrap_servers, kafka_tls

KEY = "graph-enrich"
TOPIC = "graphrag.ingest.v1"
SYSTEM_RELS = ("MENTIONS", "NEXT", "ABOUT", "SUPPORTED_BY", "SIMILAR_TO")
ENRICH_STATE = os.environ.get("ENRICH_STATE", "/data/enrich_state.json")  # общий том sqlite_data

# Пороги (bge-m3, cosine). Подобраны по распределению в plan; менять вместе.
ABOUT_SIM = 0.72          # утверждение ↔ сущность, если имя в тексте не встретилось
SUPPORT_SIM = 0.62        # утверждение ↔ чанк своего источника
ENTITY_SIM = 0.74         # мост между сущностями разных источников
CHUNK_SIM = 0.73
CHUNK_SIM_MAX = 0.90
CHUNK_SIM_TOP = 2         # не больше стольких мостов на чанк
MIN_CHUNK_CHARS = 200     # огрызки и навигация сайтов мостами не становятся
# Служебный текст спецификаций и сайтов: лицензии, оглавления, подписки.
BOILERPLATE = re.compile(
    r"copyright|licens|disclaimer|trademark|table of contents|all rights reserved|"
    r"c\.f\.r\.|\.{10,}|free trial|sign up now|credit card",
    re.I,
)


def log(*a):
    print(*a, file=sys.stderr, flush=True)


# ------------------------------------------------------------------ загрузка

def load_state(neo, ch):
    with neo.session() as s:
        entities = s.run(
            "MATCH (e:Entity) OPTIONAL MATCH (src:Source)-[:MENTIONS]->(e) "
            "RETURN e.id AS id, e.name AS name, e.pack AS pack, e.kind AS kind, "
            "e.aliases AS aliases, e.summary AS summary, collect(src.id) AS sources"
        ).data()
        ent_edges = s.run(
            "MATCH (a:Entity)-[r]->(b:Entity) WHERE NOT type(r) IN $sys "
            "RETURN a.id AS from, type(r) AS rel, b.id AS to", sys=list(SYSTEM_RELS)
        ).data()
        sys_edges = s.run(
            "MATCH (a)-[r]->(b) WHERE type(r) IN $sys AND NOT a:Source "
            "RETURN a.id AS from, type(r) AS rel, b.id AS to", sys=list(SYSTEM_RELS)
        ).data()
        sources = s.run("MATCH (s:Source) RETURN s.id AS id, s.title AS title").data()
        claims = s.run(
            "MATCH (c:Claim) OPTIONAL MATCH (c)-[:DERIVED_FROM]->(src:Source) "
            "RETURN c.id AS id, c.text AS text, c.embedding AS emb, src.id AS source_id"
        ).data()
    res = ch.query(
        "SELECT chunk_id, source_id, chunk_index, text, embedding, quality FROM graphrag.chunks FINAL"
    )
    chunks = [dict(zip(res.column_names, r)) for r in res.result_rows]
    return entities, ent_edges, sys_edges, sources, claims, chunks


# ------------------------------------------------------------------ векторы

def _norm(m):
    if not len(m):
        return np.empty((0, 0), dtype=np.float32)
    m = np.asarray(m, dtype=np.float32)
    return m / np.clip(np.linalg.norm(m, axis=1, keepdims=True), 1e-9, None)


def embed_entities(target, ollama_url, model):
    ordered = list(target.values())
    texts = [f"{t['name']}: {t['summary']}" if t["summary"] else t["name"] for t in ordered]
    vecs = []
    with httpx.Client(timeout=120) as cl:
        for i in range(0, len(texts), 64):
            r = cl.post(f"{ollama_url}/api/embed", json={"model": model, "input": texts[i:i + 64]})
            r.raise_for_status()
            vecs += r.json()["embeddings"]
    return ordered, _norm(vecs)


def plan_claims(target, claims, chunks, ent_list, ent_mat, mention_edges_unused=None):
    edges = {}
    if not claims:
        return edges, []
    cl_mat = _norm([c["emb"] for c in claims])
    sims = cl_mat @ ent_mat.T if ent_list else None
    dist = []
    for i, c in enumerate(claims):
        if sims is None:
            break
        found = set()
        for t in ent_list:
            ci, cs = entity_matcher(t)
            if (ci and ci.search(c["text"])) or (cs and cs.search(c["text"])):
                edges[(c["id"], "ABOUT", t["id"])] = {"w": 1.0, "origin": "match"}
                found.add(t["id"])
        order = np.argsort(-sims[i])[:3]
        dist.append(float(sims[i][order[0]]))
        for j in order[:2]:
            if sims[i][j] >= ABOUT_SIM and ent_list[j]["id"] not in found:
                edges[(c["id"], "ABOUT", ent_list[j]["id"])] = {"w": round(float(sims[i][j]), 3), "inferred": True}
    # SUPPORTED_BY: лучший чанк своего источника
    by_src = defaultdict(list)
    for c in chunks:
        by_src[c["source_id"]].append(c)
    for i, c in enumerate(claims):
        cands = by_src.get(c["source_id"]) or []
        if not cands:
            continue
        m = _norm([x["embedding"] for x in cands])
        s = m @ cl_mat[i]
        for j in np.argsort(-s)[:2]:
            if s[j] >= SUPPORT_SIM:
                edges[(c["id"], "SUPPORTED_BY", cands[j]["chunk_id"])] = {"w": round(float(s[j]), 3), "inferred": True}
    return edges, dist


def plan_similar(target, chunks, ent_list, ent_mat, explicit=frozenset()):
    edges = {}
    # Сущности: мосты между разными источниками, если явной связи нет.
    sims = ent_mat @ ent_mat.T
    ent_sims = []
    for i, a in enumerate(ent_list):
        order = np.argsort(-sims[i])
        k = 0
        for j in order:
            if j == i:
                continue
            if sims[i][j] < ENTITY_SIM or k >= 3:
                break
            b = ent_list[j]
            if a["source_ids"] & b["source_ids"] or tuple(sorted((a["id"], b["id"]))) in explicit:
                continue
            key = tuple(sorted((a["id"], b["id"])))
            edges[(key[0], "SIMILAR_TO", key[1])] = {"w": round(float(sims[i][j]), 3), "inferred": True}
            ent_sims.append(float(sims[i][j]))
            k += 1
    # Чанки: top-N ближайших из других источников.
    ok = [c for c in chunks if c.get("quality", "ok") == "ok"
          and len(c["text"]) >= MIN_CHUNK_CHARS and not BOILERPLATE.search(c["text"])]
    m = _norm([c["embedding"] for c in ok])
    src = np.array([c["source_id"] for c in ok])
    best = []
    n_chunk = 0
    for i in range(0, len(ok), 512):
        block = m[i:i + 512] @ m.T
        for bi, row in enumerate(block):
            gi = i + bi
            row[src == src[gi]] = -1
            if np.any(src != src[gi]):
                best.append(row.max())
            k = min(CHUNK_SIM_TOP, len(row))
            top = np.argpartition(-row, k - 1)[:k]
            for j in top:
                if CHUNK_SIM <= row[j] < CHUNK_SIM_MAX:
                    a, b = sorted((ok[gi]["chunk_id"], ok[j]["chunk_id"]))
                    if (a, "SIMILAR_TO", b) not in edges:
                        edges[(a, "SIMILAR_TO", b)] = {"w": round(float(row[j]), 3), "inferred": True}
                        n_chunk += 1
    return edges, ent_sims, n_chunk, _best_cross(sims, [frozenset(t["source_ids"]) for t in ent_list]), _quantiles(best)


def _best_cross(sims, srcsets):
    best = []
    for i in range(len(srcsets)):
        row = [sims[i][j] for j in range(len(srcsets)) if j != i and not (srcsets[i] & srcsets[j])]
        if row:
            best.append(max(row))
    return _quantiles(best)


def _quantiles(best):
    return np.quantile(best, [0.5, 0.9, 0.99]).round(3).tolist() if best else None


# ------------------------------------------------------------------ repack

def plan_repack(ch, spec, sources):
    moves = []
    for key, s in spec["sources"].items():
        src = next((x for x in sources if s["title"] in (x["title"] or "")), None)
        cur = ch.query(
            "SELECT pack, count() FROM graphrag.chunks FINAL WHERE source_id = {s:String} GROUP BY pack",
            parameters={"s": src["id"]},
        ).result_rows
        for pack, n in cur:
            if pack != s["pack"]:
                moves.append((src["id"], pack, s["pack"], n, key))
    return moves


def _check_repack_authority(moves):
    # A direct ClickHouse DELETE cannot be authorized by an ingest signature.
    if moves:
        raise SystemExit('repack disabled: direct deletion outside the projection fence')


def apply_repack(ch, moves):
    _check_repack_authority(moves)
    cols = "chunk_id, source_id, source_uri, title, author, pack, modality, lang, chunk_index, text, embedding, ingested_at, quality, section, created_by"
    for sid, old, new, n, key in moves:
        ch.command(
            f"INSERT INTO graphrag.chunks ({cols}) SELECT chunk_id, source_id, source_uri, title, author, "
            # Без «AS pack»: в ClickHouse псевдоним виден в WHERE и затенил бы колонку —
            # условие pack = old стало бы всегда ложным. INSERT сопоставляет по позиции.
            "{new:String}, modality, lang, chunk_index, text, embedding, ingested_at, quality, section, created_by "
            "FROM graphrag.chunks FINAL WHERE source_id = {s:String} AND pack = {old:String}",
            parameters={"new": new, "s": sid, "old": old},
        )
        got = ch.query(
            "SELECT count() FROM graphrag.chunks FINAL WHERE source_id = {s:String} AND pack = {new:String}",
            parameters={"s": sid, "new": new},
        ).result_rows[0][0]
        if got < n:
            raise SystemExit(f"repack {key}: скопировано {got} из {n} — старые строки не трогаю")
        # pack — ключ партиционирования: старая копия живёт в другой партиции
        # и сама не схлопнется, удаляем явно и синхронно.
        ch.command(
            "ALTER TABLE graphrag.chunks DELETE WHERE source_id = {s:String} AND pack = {old:String} "
            "SETTINGS mutations_sync = 2",
            parameters={"s": sid, "old": old},
        )
        log(f"  repack {key}: {n} чанков {old} → {new}")


# ------------------------------------------------------------------ публикация

def diff_system(have, want, rels):
    have_d = {e for e in have if e[1] in rels}
    # Уже существующие рёбра не переписываем: вес считается из неизменного
    # текста чанка и между запусками не меняется.
    add = [(k, v) for k, v in want.items() if k not in have_d]
    drop = sorted(have_d - set(want))
    return add, drop


def rel_events(pairs, drop):
    ev = []
    rows = [{"from": f, "rel": r, "to": t, "props": p} for (f, r, t), p in pairs]
    ev += [{"relations": rows[i:i + REL_BATCH]} for i in range(0, len(rows), REL_BATCH)]
    drows = [{"from": f, "rel": r, "to": t} for f, r, t in drop]
    ev += [{"delete_relations": drows[i:i + REL_BATCH]} for i in range(0, len(drows), REL_BATCH)]
    return ev


def publish(events, bootstrap=None):
    from common.destructive import is_destructive
    if any(is_destructive(event) or 'delete_signature' in event for event in events):
        raise ValueError('destructive maintenance requires operator review; nothing published')
    batch_id = uuid.uuid4().hex
    acknowledged = set()
    failed = set()

    def on_delivery(err, _msg, index):
        (acknowledged if err is None else failed).add(index)

    try:
        p = Producer({"bootstrap.servers": kafka_bootstrap_servers(bootstrap), "compression.type": "zstd",
                      "enable.idempotence": True, "acks": "all", "message.max.bytes": 900000,
                      **kafka_tls()})
        log(f"Kafka: отправка {len(events)} событий, batch_id={batch_id}")
        for i, ev in enumerate(events):
            body = {"v": 1, "correlation_id": uuid.uuid4().hex, "batch_id": batch_id,
                    "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                    "op": "upsert", "origin": "llm", "agent": "script", **ev}
            p.produce(TOPIC, key=KEY.encode(), value=json.dumps(body, ensure_ascii=False).encode(),
                      callback=lambda err, msg, index=i: on_delivery(err, msg, index))
            p.poll(0)
        left = p.flush(60)
    except Exception as exc:
        raise SystemExit(f"Kafka: {type(exc).__name__}, ACK {len(acknowledged)}/{len(events)}, batch_id={batch_id}; "
                         "ClickHouse не изменён. Сверьте партию перед повтором.") from exc
    if left != 0 or failed or len(acknowledged) != len(events):
        raise SystemExit(f"Kafka: ACK {len(acknowledged)}/{len(events)}, ошибок {len(failed)}, осталось {left}, "
                         f"batch_id={batch_id}; ClickHouse не изменён. Сверьте партию перед повтором.")
    return batch_id


# ------------------------------------------------------------------ main

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["plan", "apply"], nargs="?", default="plan")
    ap.add_argument("--spec", default="/tmp/enrich/graph_v2.yaml")
    ap.add_argument("--steps", default="entities,mentions,next,claims,similar,repack")
    ap.add_argument("--show-hits", action="store_true", help="таблица попаданий по сущностям")
    ap.add_argument("--prune-entity-edges", action="store_true",
                    help="удалить связи Entity→Entity, которых нет в YAML (в т.ч. сделанные kb_link)")
    args = ap.parse_args()
    steps = set(args.steps.split(","))
    allowed = {"entities", "mentions", "next", "claims", "similar", "repack"}
    if steps - allowed:
        ap.error("неизвестные шаги: " + str(sorted(steps - allowed)))

    with open(args.spec, encoding="utf-8") as stream:
        spec = yaml.safe_load(stream)
    packs = load_packs(os.environ.get("PACKS_DIR", "/packs"))
    neo = GraphDatabase.driver(os.environ["NEO4J_URI"],
                               auth=(os.environ.get("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"]))
    ch = clickhouse_connect.get_client(host=os.environ["CLICKHOUSE_HOST"],
                                       username=os.environ.get("CLICKHOUSE_USER", "graphrag"),
                                       password=os.environ["CLICKHOUSE_PASSWORD"], database="graphrag")

    snapshot = ch.query("SELECT toString(max(ingested_at)) FROM graphrag.chunks FINAL").result_rows[0][0]
    entities, ent_edges, sys_edges, sources, claims, chunks = load_state(neo, ch)
    src_by_key = {}
    for key, s in spec["sources"].items():
        m = [x for x in sources if s["title"] in (x["title"] or "")]
        if len(m) != 1:
            raise SystemExit(f"источник {key} ('{s['title']}'): найдено {len(m)} совпадений")
        src_by_key[key] = m[0]["id"]
    log(f"граф: {len(entities)} сущностей, {len(claims)} утверждений, {len(chunks)} чанков")

    target, ent_events, rep = plan_entities(spec, packs, entities, ent_edges, src_by_key,
                                            prune_edges=args.prune_entity_edges)
    if rep["errors"]:
        for e in rep["errors"]:
            log("  ОШИБКА", e)
        raise SystemExit(f"{len(rep['errors'])} ошибок в спецификации — ничего не делаю")
    summary = {"entities": {k: v for k, v in rep.items() if k != "errors"}}
    events = ent_events if "entities" in steps else []

    have_sys = {(e["from"], e["rel"], e["to"]) for e in sys_edges}
    want_sys = {}
    if "mentions" in steps:
        m_edges, hits = plan_mentions(target, chunks)
        want_sys.update(m_edges)
        weak = {n: h for n, h in hits.items() if h[0] < 2}
        summary["mentions"] = {"edges": len(m_edges), "entities_weak(<2 в своём источнике)": len(weak)}
        if weak:
            log("  слабые попадания (свой источник, всего):",
                "; ".join(f"{n} {h}" for n, h in sorted(weak.items())))
        if args.show_hits:
            for n, h in sorted(hits.items(), key=lambda x: -x[1][1]):
                log(f"    {h[0]:5} {h[1]:5}  {n}")
    if "next" in steps:
        n_edges = plan_next(chunks)
        want_sys.update(n_edges)
        summary["next"] = len(n_edges)
    if steps & {"claims", "similar"}:
        ent_list, ent_mat = embed_entities(target, os.environ["OLLAMA_URL"], os.environ.get("EMBED_MODEL", "bge-m3"))
    if "claims" in steps:
        c_edges, dist = plan_claims(target, claims, chunks, ent_list, ent_mat)
        want_sys.update(c_edges)
        summary["claims"] = {
            "ABOUT": sum(1 for k in c_edges if k[1] == "ABOUT"),
            "SUPPORTED_BY": sum(1 for k in c_edges if k[1] == "SUPPORTED_BY"),
            "claims_without_ABOUT": len({c["id"] for c in claims} - {k[0] for k in c_edges if k[1] == "ABOUT"}),
        }
    if "similar" in steps:
        explicit = frozenset(tuple(sorted((f, t))) for f, _r, t in
                             ((e["from"], e["rel"], e["to"]) for e in ent_edges))
        s_edges, ent_sims, n_chunk, ent_q, chunk_q = plan_similar(target, chunks, ent_list, ent_mat, explicit)
        want_sys.update(s_edges)
        summary["similar"] = {"entity": len(s_edges) - n_chunk, "chunk": n_chunk,
                              "best_cross_entity_p50/p90/p99": ent_q,
                              "best_cross_chunk_p50/p90/p99": chunk_q}

    # Системные рёбра пересчитываются только для шагов, которые реально считали.
    # Старые id сущностей удаляются целиком (DETACH) — их рёбра не трогаем явно.
    rels_in_scope = set()
    if "mentions" in steps:
        rels_in_scope.add("MENTIONS")
    if "next" in steps:
        rels_in_scope.add("NEXT")
    if "claims" in steps:
        rels_in_scope |= {"ABOUT", "SUPPORTED_BY"}
    if "similar" in steps:
        rels_in_scope.add("SIMILAR_TO")
    old_ids = {t["old_id"] for t in target.values() if t["old_id"] and t["old_id"] != t["id"]}
    have_sys = {e for e in have_sys if e[0] not in old_ids and e[2] not in old_ids}
    add, drop = diff_system(have_sys, want_sys, rels_in_scope)
    summary["system_edges"] = {"upsert": len(add), "drop": len(drop)}
    events += rel_events(add, drop)

    moves = plan_repack(ch, spec, sources) if "repack" in steps else []
    summary["repack"] = [f"{k}: {n} {o}→{nw}" for _, o, nw, n, k in moves]
    summary["events"] = len(events)
    print(json.dumps(summary, ensure_ascii=False, indent=1))

    if args.mode == "apply":
        _check_repack_authority(moves)
        if events:
            bid = publish(events)
            log(f"Kafka: подтверждено {len(events)} событий, batch_id={bid}")
        if moves:
            apply_repack(ch, moves)
        # Отметка «граф согласован с корпусом по состоянию на»: verify.sh считает
        # чанки новее неё — для них SIMILAR_TO/ABOUT/SUPPORTED_BY ещё не пересчитаны
        # (worker-enrich строит только NEXT и MENTIONS, T3.2).
        if steps != allowed:
            return
        with open(ENRICH_STATE, "w", encoding="utf-8") as f:
            json.dump({"chunks_max_ingested_at": snapshot,
                       "applied_at": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())}, f)
        log(f"полный план отправлен для снимка на {snapshot}")


if __name__ == "__main__":
    main()
