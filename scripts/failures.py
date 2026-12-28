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
from contextlib import closing
from pathlib import Path
import sqlite3
import os
import sys


def read_journal(path, count, include_resolved):
    # No L1Store initialization here. immutable=1 would miss live WAL changes.
    uri = Path(path).absolute().as_uri() + '?mode=ro'
    with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
        db.execute('PRAGMA query_only=ON')
        db.execute('PRAGMA trusted_schema=OFF')
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        if not db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='ingest_failures'").fetchone():
            raise sqlite3.DatabaseError('missing ingest_failures table')
        query = ('SELECT rowid, batch_id, item_id, substr(error, 1, 300) AS error, '
                 'failed_at, summary, resolved_at, resolution FROM ingest_failures')
        if not include_resolved:
            query += ' WHERE resolved_at IS NULL'
        if count:
            return db.execute('SELECT count(*) FROM (' + query + ')').fetchone()[0]
        return db.execute(query + ' ORDER BY failed_at').fetchall()


path = os.environ.get('SQLITE_PATH', '/data/l1.db')
args = sys.argv[1:]
cmd = args[0] if args else "list"

if cmd in ('count', 'list'):
    try:
        rows = read_journal(path, cmd == 'count', cmd == 'list' and '--all' in args)
    except (sqlite3.Error, OSError, ValueError) as exc:
        sys.exit(f'journal unavailable: {exc}')
if cmd == "list":
    print(f"{'неразрешённых' if '--all' not in args else 'всего'}: {len(rows)}")
    for r in rows:
        state = f"разрешён {r['resolved_at']}: {r['resolution']}" if r["resolved_at"] else "НЕ РАЗРЕШЁН"
        print(f"\n#{r['rowid']}  {r['failed_at']}  batch={r['batch_id']}  item={r['item_id']}  [{state}]")
        if r["summary"]:
            print("   ", r["summary"])
        print("   ", (r["error"] or "").replace("\n", " ")[:300])
elif cmd == "count":
    print(rows)
elif cmd == "resolve" and len(args) >= 3:
    sys.path.insert(0, '/app')
    from l1 import L1Store
    l1 = L1Store(path, int(os.environ.get('EMBED_DIM', '1024')))
    n = l1.failure_resolve(int(args[1]), " ".join(args[2:]))
    print(json.dumps({"resolved": n, "rowid": int(args[1])}, ensure_ascii=False))
    sys.exit(0 if n else 1)
else:
    sys.exit(__doc__)
