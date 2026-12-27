"""Очередь подтверждений записей агентов (L1, pending_writes; план llm-fallback, SCR-2).

С хоста — через обёртку (скрипт копируется в контейнер mcp):
    bash scripts/approve.sh list            # ждущие: id, агент, инструмент, возраст, превью
    bash scripts/approve.sh list --all      # вместе с решёнными и истёкшими
    bash scripts/approve.sh show <id>       # событие целиком
    bash scripts/approve.sh approve <id>    # ЗАПИСЬ: публикует в graphrag.ingest.v1
    bash scripts/approve.sh reject <id> "<причина>"

approve и reject решает ЧЕЛОВЕК. Сессия-агент может показать list/show,
но approve вызывает только по прямой просьбе человека в текущем ходе.
Запись старше 24 ч истекает и подтверждению не подлежит.
"""
import json
import logging
import os
import sys
import time
import uuid

logging.basicConfig(level=logging.WARNING, stream=sys.stderr)
sys.path.insert(0, "/app")
from approval import approve_pending  # noqa: E402
from l1 import L1  # noqa: E402

l1 = L1(os.environ.get("SQLITE_PATH", "/data/l1.db"), int(os.environ.get("EMBED_DIM", "1024")))
args = sys.argv[1:]
cmd = args[0] if args else "list"


def _publish(key: str, event: dict):
    from confluent_kafka import Producer
    errors = []
    p = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"], "acks": "all",
                  "enable.idempotence": True})
    p.produce("graphrag.ingest.v1", key=key.encode(), value=json.dumps(event, ensure_ascii=False).encode(),
              on_delivery=lambda err, _msg: err and errors.append(err))
    if p.flush(15) or errors:
        raise RuntimeError(f"брокер не подтвердил публикацию: {errors or 'таймаут'} — статус не меняю")


if cmd == "list":
    rows = l1.pending_list(status=None if "--all" in args else "pending")
    print(f"{'всего' if '--all' in args else 'ждут подтверждения'}: {len(rows)}")
    for r in rows:
        extra = "" if r["status"] == "pending" else f"  [{r['status']} {r['decided_at']} {r['reason'] or ''}]"
        print(f"\n#{r['id']}  {r['created_at']} UTC  агент={r['agent']}  {r['tool']}{extra}")
        print("   ", r["preview"].replace("\n", " ")[:400])
elif cmd == "count":
    print(len(l1.pending_list()))
elif cmd == "count-stale":
    # Ждущих дольше 23 ч (скоро истекут) — для verify.sh.
    print(sum(1 for r in l1.pending_list()
              if time.time() - time.mktime(time.strptime(r["created_at"], "%Y-%m-%d %H:%M:%S")) > 23 * 3600))
elif cmd == "show" and len(args) == 2:
    r = l1.pending_get(int(args[1]))
    if r is None:
        sys.exit(f"нет записи #{args[1]}")
    r["event"] = json.loads(r.pop("event_json"))
    r["ledger"] = json.loads(r.pop("ledger_json"))
    print(json.dumps(r, ensure_ascii=False, indent=1))
elif cmd == "approve" and len(args) == 2:
    try:
        res = approve_pending(l1, int(args[1]), _publish, lambda: (uuid.uuid4().hex, uuid.uuid4().hex),
                              lambda: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()))
    except (LookupError, ValueError, RuntimeError) as e:
        sys.exit(str(e))
    print(json.dumps(res, ensure_ascii=False))
elif cmd == "reject" and len(args) >= 3:
    n = l1.pending_decide(int(args[1]), "rejected", " ".join(args[2:]))
    print(json.dumps({"rejected": n, "id": int(args[1])}, ensure_ascii=False))
    sys.exit(0 if n else 1)
else:
    sys.exit(__doc__)
