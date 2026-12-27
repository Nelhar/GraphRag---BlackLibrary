"""BLR-01 / T03a: real SQLite, with a controlled transport boundary."""
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from threading import Barrier, Event

import pytest

import approval
from l1 import L1Store as L1


AGENT = "gemini"
CLAIM = "kb_ingest_claim"
KEY = "claim1"
EVENT = {"v": 1, "op": "upsert", "batch_id": "old-b", "correlation_id": "old-c",
         "agent": AGENT, "claims": [{"claim_id": KEY, "text": "synthetic payload"}]}
LEDGER = {"source_id": None, "chunk_ids": [], "entity_ids": [], "claim_ids": [KEY]}
WAIT = 10


def utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ids():
    return "corr", "batch"


def enqueue(db, tool=CLAIM):
    return db.pending_add(AGENT, tool, KEY, EVENT, LEDGER if tool == CLAIM else None, "preview")


def expected(pid, batch="batch", tool=CLAIM):
    return {"approved": pid, "batch_id": batch, "agent": AGENT, "tool": tool}


def test_approve_commits_before_sender_and_reject_loses(tmp_path):
    path = str(tmp_path / "race.db")
    writer, rival = L1(path, 4), L1(path, 4)
    pid = enqueue(writer)
    entered, release = Event(), Event()
    sent = []

    def send(key, event):
        sent.append((key, event["batch_id"]))
        entered.set()
        assert release.wait(WAIT), "reject did not finish while sender was gated"

    with ThreadPoolExecutor(max_workers=1) as pool:
        work = pool.submit(approval.approve_pending_v1, writer, pid, send, ids, utc_now)
        try:
            assert entered.wait(WAIT), "sender was not reached"
            rejected = rival.pending_decide(pid, "rejected", "competing decision")
        finally:
            release.set()
        result = work.result(timeout=WAIT)

    fresh = L1(path, 4)
    observation = {"reject_rowcount": rejected, "calls": sent, "response": result,
                   "status": fresh.pending_get(pid)["status"], "ledger": fresh.ledger_get("batch")}
    print(f"T03a approve-first pid={pid}: {observation}")
    assert observation == {"reject_rowcount": 0, "calls": [(KEY, "batch")],
                           "response": expected(pid), "status": "approved",
                           "ledger": dict(LEDGER, agent=AGENT)}


def sql(path, statement, params=()):
    with closing(sqlite3.connect(path)) as conn, conn:
        return conn.execute(statement, params).fetchall()


def job_count(path, pid):
    return sql(path, "SELECT count(*) FROM approval_jobs WHERE pending_id=?", (pid,))[0][0]


def ledger_snapshot(path):
    return sql(path, "SELECT * FROM ingest_batches ORDER BY batch_id")


def job_for(db, pid, *states):
    job = db.approval_job(pid)
    assert job is not None, f"pid={pid}: no job; expected {states}"
    assert job["pending_id"] == pid and job["state"] in states, (pid, job["state"], states)
    event = json.loads(job["event_json"])
    assert (event["batch_id"], event["correlation_id"]) == (job["batch_id"], job["correlation_id"])
    return job


def binding(job):
    return tuple(job[k] for k in ("pending_id", "batch_id", "correlation_id", "event_json"))


def no_send(*_args):
    pytest.fail("unexpected transport call")


@contextmanager
def frozen_db_clock(db, now):
    # Freeze only the clock input. The actual SQLite date functions on a
    # second connection still perform conversions and date arithmetic.
    with closing(sqlite3.connect(":memory:", check_same_thread=False)) as clock:
        def date_function(function):
            def at_instant(*args):
                args = args or ("now",)
                params = tuple(now() if arg == "now" else arg for arg in args)
                placeholders = ",".join("?" for _ in params)
                return clock.execute(f"SELECT {function}({placeholders})", params).fetchone()[0]
            return at_instant

        functions = ("datetime", "strftime", "julianday", "unixepoch")
        for fn in functions:
            db._conn.create_function(fn, -1, date_function(fn))
        try:
            yield
        finally:
            for fn in functions:
                db._conn.create_function(fn, -1, None)


@pytest.mark.parametrize("first", ["reject", "expiry"])
def test_approve_loses_to_an_already_committed_decision(tmp_path, first):
    path = str(tmp_path / "race.db")
    writer, rival = L1(path, 4), L1(path, 4)
    pid = enqueue(writer)
    start, committed = Event(), Event()

    def approve():
        start.set()
        assert committed.wait(WAIT)
        return approval.approve_pending_v1(writer, pid, no_send, ids, utc_now)

    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(approve)
        try:
            assert start.wait(WAIT)
            if first == "reject":
                assert rival.pending_decide(pid, "rejected", "human decision") == 1
            else:
                sql(path, "UPDATE pending_writes SET created_at=datetime('now', '-25 hours') WHERE id=?", (pid,))
                assert rival.pending_expire() == 1
        finally:
            committed.set()
        with pytest.raises(ValueError):
            result.result(timeout=WAIT)

    fresh = L1(path, 4)
    assert fresh.pending_get(pid)["status"] == {"reject": "rejected", "expiry": "expired"}[first]
    assert fresh.approval_job(pid) is None and job_count(path, pid) == 0
    assert ledger_snapshot(path) == []


def test_direct_decision_cannot_approve_without_a_job(tmp_path):
    path = str(tmp_path / "state.db")
    db = L1(path, 4)
    pid = enqueue(db)
    try:
        db.pending_decide(pid, "approved")
    except (ValueError, AssertionError):
        pass  # The legacy helper may explicitly reject this operation.
    assert L1(path, 4).pending_get(pid)["status"] == "pending"
    assert job_count(path, pid) == 0


@pytest.mark.parametrize("age", [86399, 86400, 86401], ids=["23h59m59s", "24h", "24h00m01s"])
@pytest.mark.parametrize("operation", ["approve", "reject", "cleanup"])
def test_hrev01_v1_ttl_at_one_utc_second(tmp_path, operation, age):
    path = str(tmp_path / "ttl.db")
    db = L1(path, 4)
    pid = enqueue(db)
    instant = datetime(2030, 1, 2, 0, 0, tzinfo=timezone.utc)
    timestamp = instant.strftime("%Y-%m-%dT%H:%M:%SZ")
    created = (instant - timedelta(seconds=age)).strftime("%Y-%m-%d %H:%M:%S")
    sql(path, "UPDATE pending_writes SET created_at=? WHERE id=?", (created, pid))
    calls = []

    with frozen_db_clock(db, lambda: timestamp):
        expired = age > 86400
        if operation == "approve":
            def approve():
                return approval.approve_pending_v1(db, pid, lambda *a: calls.append(a), ids, lambda: timestamp)
            if expired:
                with pytest.raises(ValueError):
                    approve()
            else:
                assert approve() == expected(pid)
        elif operation == "reject":
            assert db.pending_decide(pid, "rejected", "at the boundary") == (0 if expired else 1)
        else:
            assert db.pending_expire() == int(expired)

    status = "expired" if expired else {"approve": "approved", "reject": "rejected", "cleanup": "pending"}[operation]
    # Read raw committed status: pending_get would run the expiry sweep again.
    assert sql(path, "SELECT status FROM pending_writes WHERE id=?", (pid,)) == [(status,)]
    count = int(status == "approved")
    assert len(calls) == count and job_count(path, pid) == count


@pytest.mark.parametrize("operation", ["approve", "reject"])
def test_hrev01_time_is_checked_at_transition_not_before_writer_lock(tmp_path, operation):
    path = str(tmp_path / "wait.db")
    db = L1(path, 4)
    pid = enqueue(db)
    sql(path, "UPDATE pending_writes SET created_at='2030-01-01 00:00:00' WHERE id=?", (pid,))
    queued, advance = Event(), Event()

    def clock():
        return "2030-01-02T00:00:01Z" if advance.is_set() else "2030-01-02T00:00:00Z"

    def reached_write(statement):
        statement = statement.strip().upper()
        if not queued.is_set() and statement.startswith(("BEGIN IMMEDIATE", "BEGIN EXCLUSIVE", "UPDATE")):
            queued.set()
            advance.wait(WAIT)

    def decide():
        if operation == "approve":
            with pytest.raises(ValueError):
                approval.approve_pending_v1(db, pid, no_send, ids, clock)
        else:
            assert db.pending_decide(pid, "rejected", "must not win after the wait") == 0

    with frozen_db_clock(db, clock), closing(sqlite3.connect(path)) as holder:
        holder.execute("BEGIN IMMEDIATE")
        db._conn.set_trace_callback(reached_write)
        try:
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(decide)
                try:
                    assert queued.wait(WAIT), "transition never tried to acquire a write lock"
                finally:
                    advance.set()  # Previously sampled from now() would be on the valid boundary.
                    holder.rollback()
                future.result(timeout=WAIT)
        finally:
            db._conn.set_trace_callback(None)
    assert sql(path, "SELECT status FROM pending_writes WHERE id=?", (pid,)) == [("expired",)]
    assert job_count(path, pid) == 0 and ledger_snapshot(path) == []


def test_real_insert_failure_rolls_back_decision(tmp_path):
    path = str(tmp_path / "rollback.db")
    db = L1(path, 4)
    pid = enqueue(db)
    sql(path, "CREATE TRIGGER stop_job BEFORE INSERT ON approval_jobs "
              "BEGIN SELECT RAISE(ABORT, 'synthetic job insert aborted'); END")

    with pytest.raises((RuntimeError, ValueError, sqlite3.DatabaseError)):
        approval.approve_pending_v1(db, pid, no_send, ids, utc_now)
    fresh = L1(path, 4)
    assert fresh.pending_get(pid)["status"] == "pending"
    assert fresh.approval_job(pid) is None and job_count(path, pid) == 0
    assert ledger_snapshot(path) == []


def test_hrev02_ledger_first_cannot_be_overwritten_or_approved(tmp_path):
    path = str(tmp_path / "owner.db")
    first, second = L1(path, 4), L1(path, 4)
    first.ledger_put("batch", "foreign-source", ["ch"], ["en"], ["cl"], "foreign")
    original = ledger_snapshot(path)
    try:
        second.ledger_put("batch", "replacement", [], [], [], "intruder")
    except (ValueError, RuntimeError, sqlite3.IntegrityError):
        pass  # No public exception type was specified for ledger_put.
    pid = enqueue(second)
    with pytest.raises(ValueError):
        approval.approve_pending_v1(second, pid, no_send, ids, utc_now)
    assert ledger_snapshot(path) == original
    assert first.pending_get(pid)["status"] == "pending"
    assert first.approval_job(pid) is None and job_count(path, pid) == 0


@pytest.mark.parametrize("tool", [CLAIM, "kb_link"])
def test_hrev02_queued_reservation_blocks_general_ledger_put(tmp_path, tool):
    path = str(tmp_path / "reserved.db")
    first, second = L1(path, 4), L1(path, 4)
    pid = enqueue(first, tool)
    first.prepare_approval(pid, ids, utc_now)
    job = job_for(second, pid, "queued")
    try:
        second.ledger_put("batch", "foreign", ["ch"], ["en"], ["cl"], "other")
    except (ValueError, RuntimeError, sqlite3.IntegrityError):
        pass
    assert ledger_snapshot(path) == []
    assert binding(job_for(second, pid, "queued")) == binding(job)
    assert job_count(path, pid) == 1


def test_hrev02_two_connections_cannot_reserve_one_batch(tmp_path):
    path = str(tmp_path / "race.db")
    a, b = L1(path, 4), L1(path, 4)
    p, q = enqueue(a), enqueue(b, "kb_link")
    barrier = Barrier(2, timeout=WAIT)

    def try_reserve(db, pid):
        barrier.wait()
        try:
            db.prepare_approval(pid, lambda: (f"correlation-{pid}", "batch"), utc_now)
        except ValueError:
            pass

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(try_reserve, db, pid) for db, pid in [(a, p), (b, q)]]
        for work in futures:
            work.result(timeout=WAIT)

    fresh = L1(path, 4)
    states = {pid: fresh.pending_get(pid)["status"] for pid in (p, q)}
    assert sorted(states.values()) == ["approved", "pending"], states
    winner = next(pid for pid in states if states[pid] == "approved")
    loser = q if winner == p else p
    job = job_for(fresh, winner, "queued")
    assert job["batch_id"] == "batch" and job["correlation_id"] == f"correlation-{winner}"
    assert job_count(path, winner) == 1 and job_count(path, loser) == 0
    assert fresh.approval_job(loser) is None and ledger_snapshot(path) == []


def test_hrev02_direct_ledger_writer_races_approval_reservation(tmp_path):
    path = str(tmp_path / "race.db")
    writer, reserver = L1(path, 4), L1(path, 4)
    pid = enqueue(reserver, "kb_link")
    barrier = Barrier(2, timeout=WAIT)

    def reserve():
        barrier.wait()
        try:
            reserver.prepare_approval(pid, ids, utc_now)
        except ValueError:
            pass

    def put():
        barrier.wait()
        try:
            writer.ledger_put("batch", "other", ["ch"], ["en"], ["cl"], "other-agent")
        except (ValueError, RuntimeError, sqlite3.IntegrityError):
            pass

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(reserve), pool.submit(put)]
        for result in futures:
            result.result(timeout=WAIT)
    fresh = L1(path, 4)
    own = fresh.approval_job(pid)
    other = fresh.ledger_get("batch")
    assert (own is None) != (other is None), (own is not None, other is not None)
    assert job_count(path, pid) == int(own is not None)
    if own is not None:
        assert job_for(fresh, pid, "queued")["batch_id"] == "batch"
        assert fresh.pending_get(pid)["status"] == "approved"
    else:
        assert other == {"source_id": "other", "chunk_ids": ["ch"], "entity_ids": ["en"],
                         "claim_ids": ["cl"], "agent": "other-agent"}
        assert fresh.pending_get(pid)["status"] == "pending"
