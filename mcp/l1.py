"""SQLite L1: кэш паттернов/определений (README.md)
плюс собственный журнал ingest-партий для kb_ingest_status — он не в скилле,
но нужен, чтобы честно отвечать на 'сколько дошло', не гоняя лишний топик
статусов через Kafka ради данных, которые MCP и так знает на момент публикации.
"""
import json
import os
import sqlite3
import threading
from contextlib import closing, contextmanager
from pathlib import Path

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
    reason      TEXT,
    approval_protocol TEXT NOT NULL DEFAULT 'legacy'
);
CREATE TABLE IF NOT EXISTS approval_jobs (
    pending_id     INTEGER PRIMARY KEY, -- also the stable job_id
    batch_id       TEXT NOT NULL UNIQUE,
    correlation_id TEXT NOT NULL,
    ts             TEXT NOT NULL,
    key            TEXT NOT NULL,
    agent          TEXT NOT NULL,
    tool           TEXT NOT NULL,
    event_json     TEXT NOT NULL,
    ledger_json    TEXT NOT NULL,
    state          TEXT NOT NULL CHECK (state IN ('queued', 'sending', 'unknown', 'acknowledged', 'conflict')),
    updated_at     TEXT NOT NULL DEFAULT (datetime('now')),
    acked_at       TEXT
);
"""

APPROVAL_CLI_PROTOCOL = "approval-cli-v1"
_PENDING_PROTOCOL = "0.2.1"
PENDING_TTL_HOURS = 24
_EXPIRES = f"datetime(created_at, '+{PENDING_TTL_HOURS} hours')"
_EXPIRED = f"{_EXPIRES} < datetime('now')"


class _CommitUnknown(RuntimeError):
    """The connection cannot prove the transaction was rolled back."""


class L1Store:
    def __init__(self, path: str, dim: int):
        self.dim = dim
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self._lock = threading.Lock()
        self._read_uri = Path(path).resolve().as_uri() + "?mode=ro"
        self._conn = sqlite3.connect(path, check_same_thread=False)
        try:
            self._conn.enable_load_extension(True)
            sqlite_vec.load(self._conn)
            self._conn.enable_load_extension(False)
            with self._conn:
                # executescript would commit an already-open transaction.
                self._conn.executescript("BEGIN IMMEDIATE;\n" + _SCHEMA)
                self._migrate(dim)
        except BaseException:
            self._conn.close()
            raise

    def _migrate(self, dim: int):
        # Миграция журналов, созданных до T1.5: CREATE IF NOT EXISTS колонки не добавляет.
        cols = {r[1] for r in self._conn.execute("PRAGMA table_info(ingest_failures)")}
        for name in ("summary", "resolved_at", "resolution"):
            if name not in cols:
                self._conn.execute(f"ALTER TABLE ingest_failures ADD COLUMN {name} TEXT")
        if "agent" not in {r[1] for r in self._conn.execute("PRAGMA table_info(ingest_batches)")}:
            self._conn.execute("ALTER TABLE ingest_batches ADD COLUMN agent TEXT")
        if "approval_protocol" not in {r[1] for r in self._conn.execute("PRAGMA table_info(pending_writes)")}:
            self._conn.execute("ALTER TABLE pending_writes ADD COLUMN approval_protocol TEXT NOT NULL DEFAULT 'legacy'")
        self._conn.execute(
            f"CREATE VIRTUAL TABLE IF NOT EXISTS l1_vec USING vec0(entry_id TEXT PRIMARY KEY, embedding float[{dim}])"
        )

    @contextmanager
    def _write(self):
        with self._lock:
            conn = self._conn
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except BaseException:
                try:
                    conn.rollback()
                except sqlite3.Error:
                    conn.close()  # Запретить последующую фиксацию частичной записи.
                raise
            try:
                conn.commit()
            except Exception as exc:
                rolled_back = False
                try:
                    if conn.in_transaction:
                        conn.rollback()
                        rolled_back = True
                except sqlite3.Error:
                    conn.close()
                if rolled_back:
                    raise
                raise _CommitUnknown("исход фиксации SQLite неизвестен") from exc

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
        with self._write() as conn:
            if self._batch_taken(conn, batch_id):
                raise ValueError(f"batch_id={batch_id} уже занят")
            self._insert_ledger(conn, batch_id, source_id, chunk_ids, entity_ids, claim_ids, agent)

    @staticmethod
    def _batch_taken(conn, batch_id, *, own_pid=None):
        return conn.execute(
            "SELECT batch_id FROM ingest_batches WHERE batch_id = ? "
            "UNION ALL SELECT batch_id FROM approval_jobs WHERE batch_id = ? AND pending_id IS NOT ? LIMIT 1",
            (batch_id, batch_id, own_pid),
        ).fetchone() is not None

    @staticmethod
    def _insert_ledger(conn, batch_id, source_id, chunk_ids, entity_ids, claim_ids, agent):
        cur = conn.execute(
            "INSERT INTO ingest_batches (batch_id, source_id, chunk_ids, entity_ids, claim_ids, agent) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (batch_id, source_id, json.dumps(chunk_ids), json.dumps(entity_ids), json.dumps(claim_ids), agent),
        )
        if cur.rowcount != 1:
            raise RuntimeError("партия не записана в ledger")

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

    def pending_add(self, agent: str, tool: str, key: str, event: dict, ledger: dict | None, preview: str) -> int:
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO pending_writes (agent, tool, key, event_json, ledger_json, preview, approval_protocol) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (agent, tool, key, json.dumps(event, ensure_ascii=False), json.dumps(ledger), preview, _PENDING_PROTOCOL),
            )
            self._conn.commit()
        return cur.lastrowid

    def pending_expire(self) -> int:
        with self._lock, self._conn:
            cur = self._conn.execute(
                "UPDATE pending_writes SET status = 'expired', decided_at = datetime('now') "
                f"WHERE status = 'pending' AND {_EXPIRED}"
            )
        return cur.rowcount

    _PENDING_COLS = ("id", "agent", "tool", "key", "event_json", "ledger_json", "preview",
                     "created_at", "status", "decided_at", "reason", "approval_protocol")

    def _pending_row(self, conn, pid):
        row = conn.execute(
            f"SELECT {', '.join(self._PENDING_COLS)} FROM pending_writes WHERE id = ?", (pid,)
        ).fetchone()
        return dict(zip(self._PENDING_COLS, row)) if row else None

    def pending_get(self, id_: int) -> dict | None:
        self.pending_expire()
        with self._lock:
            return self._pending_row(self._conn, id_)

    def pending_list(self, status: str | None = "pending") -> list[dict]:
        self.pending_expire()
        cond, args = ("WHERE status = ?", (status,)) if status else ("", ())
        with self._lock:
            rows = self._conn.execute(
                f"SELECT {', '.join(self._PENDING_COLS)} FROM pending_writes {cond} ORDER BY id", args
            ).fetchall()
        return [dict(zip(self._PENDING_COLS, r)) for r in rows]

    def pending_decide(self, id_: int, status: str, reason: str = "") -> int:
        """Отклонить заявку. Одобрение возможно только вместе с созданием работы."""
        if status != "rejected":
            raise ValueError("для approved требуется prepare_approval")
        with self._write() as conn:
            row = self._pending_transition(conn, id_, status, reason)
            return int(row is not None and row["status"] == "rejected")

    def _pending_transition(self, conn, pid, status, reason):
        # Один UPDATE выбирает решение или expiry по одному снимку часов SQLite.
        # BEGIN IMMEDIATE уже дождался писателя; на точной границе решение допустимо.
        cur = conn.execute(
            f"UPDATE pending_writes SET status = CASE WHEN {_EXPIRED} THEN 'expired' ELSE ? END, "
            f"decided_at = datetime('now'), reason = CASE WHEN {_EXPIRED} THEN reason ELSE ? END "
            f"WHERE id = ? AND status = 'pending' AND {_EXPIRES} IS NOT NULL "
            f"AND (? = 'rejected' OR approval_protocol = ? OR {_EXPIRED})",
            (status, reason, pid, status, _PENDING_PROTOCOL),
        )
        return self._pending_row(conn, pid) if cur.rowcount == 1 else None

    _JOB_COLS = ("pending_id", "batch_id", "correlation_id", "ts", "key", "agent", "tool",
                 "event_json", "ledger_json", "state", "updated_at", "acked_at")

    def _job_row(self, conn, pid):
        row = conn.execute(
            f"SELECT {', '.join(self._JOB_COLS)} FROM approval_jobs WHERE pending_id = ?", (pid,)
        ).fetchone()
        return dict(zip(self._JOB_COLS, row)) if row else None

    def _committed_job(self, pid):
        # Не читать через соединение, на котором потерян ответ на COMMIT.
        try:
            with closing(sqlite3.connect(self._read_uri, uri=True)) as conn:
                return self._job_row(conn, pid)
        except sqlite3.Error:
            return None

    def approval_job(self, pid: int) -> dict | None:
        with self._lock:
            return self._job_row(self._conn, pid)

    def prepare_approval(self, pid: int, new_ids, now) -> dict:
        """Сохранить решение и материал. new_ids/now — только локальные генераторы."""
        try:
            with self._write() as conn:
                row = self._pending_transition(conn, pid, "approved", "")
                if row is not None and row["status"] == "approved":
                    correlation_id, batch_id = new_ids()
                    if self._batch_taken(conn, batch_id):
                        raise ValueError(f"запись #{pid}: batch_id={batch_id} уже занят")
                    ts = now()
                    event = json.loads(row["event_json"])
                    event.update(correlation_id=correlation_id, batch_id=batch_id, ts=ts)
                    cur = conn.execute(
                        "INSERT INTO approval_jobs (pending_id, batch_id, correlation_id, ts, key, agent, tool, "
                        "event_json, ledger_json, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued')",
                        (pid, batch_id, correlation_id, ts, row["key"], row["agent"], row["tool"],
                         json.dumps(event, ensure_ascii=False), row["ledger_json"]),
                    )
                    if cur.rowcount != 1:
                        raise RuntimeError(f"запись #{pid}: создание работы отменено; решение не зафиксировано")
                    job = self._job_row(conn, pid)
                else:
                    row = row or self._pending_row(conn, pid)
                    job = self._job_row(conn, pid) if row and row["status"] == "approved" else None
        except _CommitUnknown:
            job = self._committed_job(pid)
            if job is None:
                raise _CommitUnknown(f"запись #{pid}: фиксация решения неизвестна; сверить по pid") from None
        if job is not None:
            return job
        if row is None:
            raise LookupError(f"нет отложенной записи #{pid}")
        if row["approval_protocol"] != _PENDING_PROTOCOL and row["status"] in {"pending", "approved"}:
            raise ValueError(f"запись #{pid}: историческая заявка без устойчивой работы; требуется сверка по pid")
        raise ValueError(f"запись #{pid}: {row['status']}; работа не создана")

    def claim_approval(self, pid: int) -> bool:
        with self._write() as conn:
            cur = conn.execute(
                "UPDATE approval_jobs SET state = 'sending', updated_at = datetime('now') "
                "WHERE pending_id = ? AND state = 'queued'", (pid,),
            )
            return cur.rowcount == 1

    def finish_approval(self, pid: int) -> dict:
        """Только после ACK. Ledger и локальный терминальный исход фиксируются вместе."""
        try:
            with self._write() as conn:
                job = self._job_row(conn, pid)
                if job is None or job["state"] != "sending":
                    raise RuntimeError(f"запись #{pid}: работа не в sending")
                batch_id = job["batch_id"]
                if self._batch_taken(conn, batch_id, own_pid=pid):
                    state = "conflict"
                else:
                    ledger = json.loads(job["ledger_json"])
                    if ledger is not None:
                        self._insert_ledger(conn, batch_id, ledger["source_id"], ledger["chunk_ids"],
                                            ledger["entity_ids"], ledger["claim_ids"], job["agent"])
                    state = "acknowledged"
                cur = conn.execute(
                    "UPDATE approval_jobs SET state = ?, acked_at = datetime('now'), updated_at = datetime('now') "
                    "WHERE pending_id = ? AND state = 'sending'", (state, pid),
                )
                if cur.rowcount != 1:
                    raise RuntimeError(f"запись #{pid}: локальное завершение не записано")
                return self._job_row(conn, pid)
        except _CommitUnknown:
            job = self._committed_job(pid)
            if job is None or job["state"] not in {"acknowledged", "conflict"}:
                raise
            return job

    def mark_approval_unknown(self, pid: int):
        with self._write() as conn:
            conn.execute(
                "UPDATE approval_jobs SET state = 'unknown', updated_at = datetime('now') "
                "WHERE pending_id = ? AND state = 'sending'", (pid,),
            )
