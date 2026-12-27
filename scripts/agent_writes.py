"""Что записал агент и откат его записей (план llm-fallback, SCR-1).

Внутри контейнера mcp:
    docker compose exec -T mcp python - list --agent gemini [--since 2026-10-01] < scripts/agent_writes.py
    docker compose exec -T mcp python - revert --agent gemini [--since ...] < scripts/agent_writes.py           # dry-run
    docker compose exec -T mcp python - revert --agent gemini [--since ...] --apply < scripts/agent_writes.py   # ЗАПИСЬ

list   — источники, сущности, утверждения (Neo4j, created_by), рёбра, чанки (ClickHouse);
         отдельно — созданное агентом, но потом обновлённое другим (updated_by).
revert — события удаления через шину (как kb_forget). Не трогает созданное
         агентом, но обновлённое другим, — это решает человек вручную.
         У рёбер нет даты: с --since рёбра только показываются, откатываются
         рёбра без --since (все рёбра агента между неудаляемыми узлами).
--apply — ЗАПИСЬ: только по явному «да» человека.
"""
import json
import logging
import os
import sys
import time
import uuid

logging.basicConfig(level=logging.WARNING, stream=sys.stderr)
sys.path.insert(0, "/app")
from common.provenance import is_agent_name  # noqa: E402
from db import DB  # noqa: E402


def _arg(name, default=None):
    a = sys.argv[1:]
    return a[a.index(name) + 1] if name in a and a.index(name) + 1 < len(a) else default


args = sys.argv[1:]
cmd = args[0] if args else ""
AGENT, SINCE, APPLY = _arg("--agent"), _arg("--since"), "--apply" in args
if cmd not in ("list", "revert") or not AGENT:
    sys.exit(__doc__)
if not (is_agent_name(AGENT) or AGENT.replace("_", "-").islower()):
    sys.exit(f"странное имя агента: {AGENT!r}")

# Дата создания: Source.ingested_at, Entity/Claim.created_at. Узлы без даты при --since не берём.
DATE = {"Source": "ingested_at", "Entity": "created_at", "Claim": "created_at"}
NODE_Q = """
MATCH (n:{label}) WHERE n.created_by = $agent
  AND ($since IS NULL OR (n.{date} IS NOT NULL AND n.{date} >= datetime($since)))
RETURN n.id AS id, coalesce(n.name, n.title, left(n.text, 80)) AS name, n.kind AS kind,
       n.updated_by AS updated_by, toString(n.{date}) AS at
ORDER BY at
"""
EDGE_Q = """
MATCH (a)-[r]->(b) WHERE r.created_by = $agent
RETURN a.id AS `from`, type(r) AS rel, b.id AS `to`,
       coalesce(a.name, a.title, left(a.text, 40), a.id) AS from_name,
       coalesce(b.name, b.title, left(b.text, 40), b.id) AS to_name
"""

db = DB()
since = f"{SINCE}T00:00:00Z" if SINCE else None
out = {"agent": AGENT, "since": SINCE, "nodes": {}, "touched_by_others": [], "edges": [], "chunks": {}}
with db.neo4j.session() as s:
    for label, date in DATE.items():
        rows = s.run(NODE_Q.format(label=label, date=date), agent=AGENT, since=since).data()
        mine = [r for r in rows if r["updated_by"] in (None, AGENT)]
        out["touched_by_others"] += [{**r, "label": label} for r in rows if r not in mine]
        out["nodes"][label] = mine
    out["edges"] = s.run(EDGE_Q, agent=AGENT).data()
src_ids = [r["id"] for r in out["nodes"]["Source"]]
cond = "created_by = {a:String}" + (" AND ingested_at >= parseDateTimeBestEffort({s:String})" if SINCE else "")
out["chunks"] = {
    "total": db.ch.query(f"SELECT count() FROM graphrag.chunks FINAL WHERE {cond}",
                         parameters={"a": AGENT, "s": since or ""}).result_rows[0][0],
    "by_source": dict(db.ch.query(f"SELECT title, count() FROM graphrag.chunks FINAL WHERE {cond} "
                                  "GROUP BY title ORDER BY count() DESC LIMIT 30",
                                  parameters={"a": AGENT, "s": since or ""}).result_rows),
}

if cmd == "list":
    print(json.dumps({**out, "counts": {k: len(v) for k, v in out["nodes"].items()} | {
        "edges": len(out["edges"]), "touched_by_others": len(out["touched_by_others"])}},
        ensure_ascii=False, indent=1, default=str))
    sys.exit(0)

# ---- revert: события удаления ----
gone = set(src_ids) | {r["id"] for lbl in ("Entity", "Claim") for r in out["nodes"][lbl]}
events = [{"op": "delete", "source": {"source_id": sid}} for sid in src_ids]
node_ids = [r["id"] for lbl in ("Entity", "Claim") for r in out["nodes"][lbl]]
if node_ids:
    events.append({"op": "delete", "delete_ids": node_ids})
edges = [] if SINCE else [{"from": e["from"], "rel": e["rel"], "to": e["to"]} for e in out["edges"]
                          if e["from"] not in gone and e["to"] not in gone]
if edges:
    events.append({"op": "upsert", "relations": [], "delete_relations": edges})
plan = {"apply": APPLY, "sources": len(src_ids), "entities_claims": len(node_ids), "edges": len(edges),
        "edges_not_reverted_since": len(out["edges"]) if SINCE else 0,
        "skipped_touched_by_others": out["touched_by_others"], "events": events}
print(json.dumps(plan, ensure_ascii=False, indent=1, default=str))
if not APPLY or not events:
    sys.exit(0)

from confluent_kafka import Producer  # noqa: E402
p = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"], "acks": "all", "enable.idempotence": True})
errors = []
for ev in events:
    body = {"v": 1, "correlation_id": uuid.uuid4().hex, "batch_id": uuid.uuid4().hex,
            "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "agent": "script", **ev}
    key = (ev.get("source") or {}).get("source_id") or f"revert-{AGENT}"
    p.produce("graphrag.ingest.v1", key=key.encode(), value=json.dumps(body, ensure_ascii=False).encode(),
              on_delivery=lambda err, _m: err and errors.append(str(err)))
if p.flush(30) or errors:
    sys.exit(f"не все события доставлены: {errors or 'таймаут'}")
print(f"опубликовано событий: {len(events)}")
