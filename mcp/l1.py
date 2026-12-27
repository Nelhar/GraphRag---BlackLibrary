"""SQLite L1: кэш паттернов/определений (README.md)
плюс собственный журнал ingest-партий для kb_ingest_status — он не в скилле,
но нужен, чтобы честно отвечать на 'сколько дошло', не гоняя лишний топик
статусов через Kafka ради данных, которые MCP и так знает на момент публикации.
"""
import json
import os
import sqlite3
import threading

import sqlite_vec

_SCHEMA = """
CREATE TABLE IF NOT EXISTS l1_entries (
    id          TEXT PRIMARY KEY,
    pack        TEXT NOT NULL,
    kind        TEXT NOT NULL,
    name        TEXT NOT NULL,
    payload     TEXT NOT NULL,
    updated_at  TEXT DEFAULT (datetime('now')),
    UNIQUE(pack, kind, name)
);
CREATE INDEX IF NOT EXISTS l1_pack_kind ON l1_entries(pack, kind);

CREATE TABLE IF NOT EXISTS ingest_batches (
    batch_id    TEXT PRIMARY KEY,
    source_id   TEXT,
    chunk_ids   TEXT NOT NULL,
    entity_ids  TEXT NOT NULL,
    claim_ids   TEXT NOT NULL,
    queued_at   TEXT DEFAULT (datetime('now')),
    agent       TEXT            -- кто записал (план llm-fallback, MCP-4); NULL — до учёта
);
CREATE TABLE IF NOT EXISTS ingest_failures (
    batch_id    TEXT NOT NULL,
    item_id     TEXT,
    error       TEXT,
    failed_at   TEXT DEFAULT (datetime('now')),
    summary     TEXT,   -- JSON: воркер, op, источник, счётчики — переживает retention DLQ
    resolved_at TEXT,
    resolution  TEXT
);
-- Записи агентов, ждущие человека (план llm-fallback, MCP-3): событие
-- собрано, но не опубликовано. Публикует только scripts/approve.py.
CREATE TABLE IF NOT EXISTS pending_writes (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    agent       TEXT NOT NULL,
    tool        TEXT NOT NULL,
    key         TEXT NOT NULL,      -- ключ сообщения Kafka
    event_json  TEXT NOT NULL,
    ledger_json TEXT NOT NULL,      -- {source_id, chunk_ids, entity_ids, claim_ids} для kb_ingest_status
    preview     TEXT NOT NULL,
    created_at  TEXT DEFAULT (datetime('now')),
    status      TEXT NOT NULL DEFAULT 'pending',   -- pending | approved | rejected | expired
    decided_at  TEXT,
    reason      TEXT
);
"""

PENDING_TTL_HOURS = 24


class L1:
    def __init__(self, path: str, dim: int):
        self.dim = dim
        os.makedirs(os.path.dirname(path), exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.enable_load_extension(True)
        sqlite_vec.load(self._conn)
        self._conn.enable_load_extension(False)
        self._conn.executescript(_SCHEMA)
        # Миграция журналов, созданных до T1.5: CREATE IF NOT EXISTS колонки не добавляет.
        cols = {r[1] for r in self._conn.execute("PRAGMA table_info(ingest_failures)")}
        for name in ("summary", "resolved_at", "resolution"):
            if name not in cols:
                self._conn.execute(f"ALTER TABLE ingest_failures ADD COLUMN {name} TEXT")
        if "agent" not in {r[1] for r in self._conn.execute("PRAGMA table_info(ingest_batches)")}:
            self._conn.execute("ALTER TABLE ingest_batches ADD COLUMN agent TEXT")
        self._conn.execute(
            f"CREATE VIRTUAL TABLE IF NOT EXISTS l1_vec USING vec0(entry_id TEXT PRIMARY KEY, embedding float[{dim}])"
        )
        self._conn.commit()

    # ---- l1_entries / l1_vec ----

    def upsert_entry(self, id_: str, pack: str, kind: str, name: str, payload: dict, embedding: list[float]):
        with self._lock:
            self._conn.execute(
                "INSERT INTO l1_entries (id, pack, kind, name, payload, updated_at) "
                "VALUES (?, ?, ?, ?, ?, datetime('now')) "
                "ON CONFLICT(id) DO UPDATE SET pack=excluded.pack, kind=excluded.kind, "
                "name=excluded.name, payload=excluded.payload, updated_at=datetime('now')",
                (id_, pack, kind, name, json.dumps(payload, ensure_ascii=False)),
            )
            self._conn.execute("DELETE FROM l1_vec WHERE entry_id = ?", (id_,))
            self._conn.execute(
                "INSERT INTO l1_vec (entry_id, embedding) VALUES (?, ?)",
                (id_, sqlite_vec.serialize_float32(embedding)),
            )
            self._conn.commit()

    def lookup(self, pack: str, kind: str, name: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT id, payload FROM l1_entries WHERE pack=? AND kind=? AND name=?",
                (pack, kind, name),
            ).fetchone()
        if not row:
            return None
        return {"id": row[0], "payload": json.loads(row[1])}

    def search(self, embedding: list[float], pack: str | None, limit: int = 8) -> list[dict]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT entry_id, distance FROM l1_vec WHERE embedding MATCH ? AND k = ? ORDER BY distance",
                (sqlite_vec.serialize_float32(embedding), max(limit * 4, limit)),
            ).fetchall()
            if not rows:
                return []
            ids = [r[0] for r in rows]
            placeholders = ",".join("?" * len(ids))
            meta = {
                r[0]: r
                for r in self._conn.execute(
                    f"SELECT id, pack, kind, name, payload FROM l1_entries WHERE id IN ({placeholders})",
                    ids,
                ).fetchall()
            }
        out = []
        for entry_id, dist in rows:
            m = meta.get(entry_id)
            if not m or (pack and m[1] != pack):
                continue
            out.append({
                "id": m[0], "kind": m[2], "name": m[3],
                "payload": json.loads(m[4]), "score": max(0.0, 1.0 - dist),
            })
            if len(out) >= limit:
                break
        return out

    # ---- ingest ledger ----

    def ledger_put(self, batch_id: str, source_id: str | None, chunk_ids: list[str],
                    entity_ids: list[str], claim_ids: list[str], agent: str | None = None):
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO ingest_batches (batch_id, source_id, chunk_ids, entity_ids, claim_ids, agent) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (batch_id, source_id, json.dumps(chunk_ids), json.dumps(entity_ids), json.dumps(claim_ids), agent),
            )
            self._conn.commit()

    def ledger_get(self, batch_id: str) -> dict | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT source_id, chunk_ids, entity_ids, claim_ids, agent FROM ingest_batches WHERE batch_id=?",
                (batch_id,),
            ).fetchone()
        if not row:
            return None
        return {
            "source_id": row[0],
            "chunk_ids": json.loads(row[1]),
            "entity_ids": json.loads(row[2]),
            "claim_ids": json.loads(row[3]),
            "agent": row[4],
        }

    def failure_add(self, batch_id: str, item_id: str | None, error: str, summary: str | None = None):
        with self._lock:
            self._conn.execute(
                "INSERT INTO ingest_failures (batch_id, item_id, error, summary) VALUES (?, ?, ?, ?)",
                (batch_id, item_id, error[:2000], summary),
            )
            self._conn.commit()

    def failures_for(self, batch_id: str) -> list[dict]:
        """Только неразрешённые: разобранный человеком отказ не должен вечно
        числиться failed в kb_ingest_status."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT item_id, error, failed_at FROM ingest_failures "
                "WHERE batch_id=? AND resolved_at IS NULL",
                (batch_id,),
            ).fetchall()
        return [{"item_id": r[0], "error": r[1], "failed_at": r[2]} for r in rows]

    def failures_list(self, include_resolved: bool = False) -> list[dict]:
        cond = "" if include_resolved else "WHERE resolved_at IS NULL"
        with self._lock:
            rows = self._conn.execute(
                "SELECT rowid, batch_id, item_id, substr(error, 1, 300), failed_at, summary, resolved_at, resolution "
                f"FROM ingest_failures {cond} ORDER BY failed_at"
            ).fetchall()
        keys = ("rowid", "batch_id", "item_id", "error", "failed_at", "summary", "resolved_at", "resolution")
        return [dict(zip(keys, r)) for r in rows]

    def failure_resolve(self, rowid: int, resolution: str) -> int:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE ingest_failures SET resolved_at = datetime('now'), resolution = ? "
                "WHERE rowid = ? AND resolved_at IS NULL",
                (resolution, rowid),
            )
            self._conn.commit()
        return cur.rowcount

    # ---- pending_writes (MCP-3) ----

    def pending_add(self, agent: str, tool: str, key: str, event: dict, ledger: dict, preview: str) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO pending_writes (agent, tool, key, event_json, ledger_json, preview) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (agent, tool, key, json.dumps(event, ensure_ascii=False), json.dumps(ledger), preview),
            )
            self._conn.commit()
        return cur.lastrowid

    def pending_expire(self) -> int:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE pending_writes SET status = 'expired', decided_at = datetime('now') "
                f"WHERE status = 'pending' AND created_at < datetime('now', '-{PENDING_TTL_HOURS} hours')"
            )
            self._conn.commit()
        return cur.rowcount

    _PENDING_COLS = ("id", "agent", "tool", "key", "event_json", "ledger_json", "preview",
                     "created_at", "status", "decided_at", "reason")

    def pending_get(self, id_: int) -> dict | None:
        self.pending_expire()
        with self._lock:
            row = self._conn.execute(
                f"SELECT {', '.join(self._PENDING_COLS)} FROM pending_writes WHERE id = ?", (id_,)
            ).fetchone()
        return dict(zip(self._PENDING_COLS, row)) if row else None

    def pending_list(self, status: str | None = "pending") -> list[dict]:
        self.pending_expire()
        cond, args = ("WHERE status = ?", (status,)) if status else ("", ())
        with self._lock:
            rows = self._conn.execute(
                f"SELECT {', '.join(self._PENDING_COLS)} FROM pending_writes {cond} ORDER BY id", args
            ).fetchall()
        return [dict(zip(self._PENDING_COLS, r)) for r in rows]

    def pending_decide(self, id_: int, status: str, reason: str = "") -> int:
        """pending → approved/rejected. Решённую или истёкшую не трогает (0)."""
        assert status in ("approved", "rejected")
        self.pending_expire()
        with self._lock:
            cur = self._conn.execute(
                "UPDATE pending_writes SET status = ?, decided_at = datetime('now'), reason = ? "
                "WHERE id = ? AND status = 'pending'",
                (status, reason, id_),
            )
            self._conn.commit()
        return cur.rowcount
