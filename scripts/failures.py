"""Журнал отказов ingest (L1, ingest_failures).

Внутри контейнера mcp:
    docker compose exec -T mcp python - list < scripts/failures.py
    docker compose exec -T mcp python - list --all < scripts/failures.py
    docker compose exec -T mcp python - resolve <rowid> "<причина>" < scripts/failures.py

resolve — ЗАПИСЬ в журнал (инвариант 3): только по явному «да» человека.
Ничего не удаляет: отказ получает resolved_at и resolution и перестаёт
считаться в kb_ingest_status.failed и в verify.sh.
"""
import json
import logging
import os
import sys

logging.basicConfig(level=logging.WARNING, stream=sys.stderr)
sys.path.insert(0, "/app")
from l1 import L1Store as L1  # noqa: E402

l1 = L1(os.environ.get("SQLITE_PATH", "/data/l1.db"), int(os.environ.get("EMBED_DIM", "1024")))
args = sys.argv[1:]
cmd = args[0] if args else "list"

if cmd == "list":
    rows = l1.failures_list(include_resolved="--all" in args)
    print(f"{'неразрешённых' if '--all' not in args else 'всего'}: {len(rows)}")
    for r in rows:
        state = f"разрешён {r['resolved_at']}: {r['resolution']}" if r["resolved_at"] else "НЕ РАЗРЕШЁН"
        print(f"\n#{r['rowid']}  {r['failed_at']}  batch={r['batch_id']}  item={r['item_id']}  [{state}]")
        if r["summary"]:
            print("   ", r["summary"])
        print("   ", (r["error"] or "").replace("\n", " ")[:300])
elif cmd == "count":
    print(len(l1.failures_list()))
elif cmd == "resolve" and len(args) >= 3:
    n = l1.failure_resolve(int(args[1]), " ".join(args[2:]))
    print(json.dumps({"resolved": n, "rowid": int(args[1])}, ensure_ascii=False))
    sys.exit(0 if n else 1)
else:
    sys.exit(__doc__)
