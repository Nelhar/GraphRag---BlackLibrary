"""0.2.1: process exits/restarts against the same temporary SQLite file."""
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from l1 import L1Store as L1

from test_approval_delivery import (
    CLAIM, EVENT, KEY, LEDGER, WAIT, binding, enqueue, expected, ids,
    job_count, job_for, ledger_snapshot, sql, utc_now,
)


DRIVER = Path(__file__).parent / "fixtures" / "approval_cli_driver.py"
LINK = "kb_link"


class Cli:
    def __init__(self, tmp_path):
        self.path = str(tmp_path / "cli.db")
        self.log = tmp_path / "transport.jsonl"
        self.env = dict(os.environ, PYTHONIOENCODING="utf-8")

    def command(self, mode, args):
        return [sys.executable, "-B", str(DRIVER), mode, self.path, str(self.log), *map(str, args)]

    def run(self, *args, mode="ack"):
        return subprocess.run(self.command(mode, args), capture_output=True, text=True,
                              encoding="utf-8", env=self.env, timeout=WAIT, stdin=subprocess.DEVNULL)

    def start(self, *args, mode):
        return subprocess.Popen(self.command(mode, args), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True, encoding="utf-8", env=self.env)

    def records(self):
        return [json.loads(line) for line in self.log.read_text(encoding="utf-8").splitlines()] if self.log.exists() else []


def success(result):
    assert result.returncode == 0, (result.returncode, result.stdout, result.stderr)
    return json.loads(result.stdout)


def failure(result, reconcile_id=None):
    assert result.returncode != 0, (result.returncode, result.stdout, result.stderr)
    assert result.stderr.strip() and "Traceback" not in result.stderr
    if reconcile_id:
        assert reconcile_id in result.stderr, result.stderr
    assert "статус не меняю" not in result.stderr
    assert EVENT["claims"][0]["text"] not in result.stdout + result.stderr
    assert '"approved"' not in result.stdout


@pytest.mark.parametrize("tool", [CLAIM, LINK])
def test_queued_resume_after_lost_prepare_answer_and_repeat_ack(tmp_path, tool):
    cli = Cli(tmp_path)
    pid = enqueue(L1(cli.path, 4), tool)
    lost = cli.run(pid, mode="prepare")
    assert lost.returncode == 73, (lost.returncode, lost.stderr)
    fresh = L1(cli.path, 4)
    queued = job_for(fresh, pid, "queued")
    assert fresh.pending_get(pid)["status"] == "approved"
    assert cli.records() == [] and ledger_snapshot(cli.path) == []
    assert (queued["batch_id"], queued["correlation_id"]) == ("batch", "corr")
    shown = success(cli.run("show", pid))
    assert (shown["id"], shown["status"], shown["delivery"], shown["batch_id"]) == (pid, "approved", "queued", "batch")
    listing = cli.run("list", "--all")
    assert listing.returncode == 0 and f"#{pid}" in listing.stdout
    assert "queued" in listing.stdout or queued["batch_id"] in listing.stdout

    resumed = cli.run("approve", pid)
    assert success(resumed) == expected(pid, tool=tool)
    records = cli.records()
    sent, ack = records
    assert sent == {"kind": "sent", "topic": "graphrag.ingest.v1", "key": KEY,
                    "event": json.loads(queued["event_json"])}
    assert ack == {"kind": "ack", "batch_id": "batch"}
    assert sent["event"]["claims"] == EVENT["claims"]
    repeat = cli.run("approve", pid)
    assert success(repeat) == success(resumed)
    assert cli.records() == records
    finished = job_for(fresh, pid, "acknowledged")
    assert binding(finished) == binding(queued)
    assert job_count(cli.path, pid) == 1
    assert fresh.ledger_get("batch") == (dict(LEDGER, agent="gemini") if tool == CLAIM else None)
    assert len(ledger_snapshot(cli.path)) == int(tool == CLAIM)
    print(f"T13 queued/ACK pid={pid} batch=batch corr=corr calls=1 ledger={int(tool == CLAIM)} "
          f"codes={[lost.returncode, resumed.returncode, repeat.returncode]}")


def test_two_cli_contenders_during_active_send(tmp_path):
    cli = Cli(tmp_path)
    db = L1(cli.path, 4)
    pid = enqueue(db)
    db.prepare_approval(pid, ids, utc_now)
    proc = cli.start("approve", pid, mode="gated")
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            marker = pool.submit(proc.stderr.readline)
            try:
                assert marker.result(timeout=WAIT).strip() == "TRANSPORT_ENTERED"
                assert job_for(db, pid, "sending")["batch_id"] == "batch"
                competing = cli.run("approve", pid)
                failure(competing, "batch")
                assert [r["kind"] for r in cli.records()] == ["sent"]
                assert ledger_snapshot(cli.path) == []
            finally:
                if not marker.done():
                    proc.kill()
        out, err = proc.communicate("release\n", timeout=WAIT)
        assert success(subprocess.CompletedProcess(proc.args, proc.returncode, out, err)) == expected(pid)
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.communicate()
    assert [r["kind"] for r in cli.records()] == ["sent", "ack"]
    assert job_for(db, pid, "acknowledged")["batch_id"] == "batch"
    assert job_count(cli.path, pid) == 1
    print(f"T03a claim race pid={pid} batch=batch corr=corr calls=1 ledger=1 codes={[proc.returncode, competing.returncode]}")


@pytest.mark.parametrize("fault", ["crash-before-produce", "lose-ack", "ledger-rollback", "ack-state-rollback"])
def test_hrev03_uncertain_work_is_never_replayed_after_restart_or_ttl(tmp_path, fault):
    cli = Cli(tmp_path)
    db = L1(cli.path, 4)
    pid = enqueue(db)
    if fault == "ledger-rollback":
        sql(cli.path, "CREATE TRIGGER stop_finalize BEFORE INSERT ON ingest_batches "
                      "BEGIN SELECT RAISE(ABORT, 'synthetic ledger failure'); END")
    elif fault == "ack-state-rollback":
        sql(cli.path, "CREATE TRIGGER stop_finalize BEFORE UPDATE ON approval_jobs "
                      "WHEN NEW.state = 'acknowledged' "
                      "BEGIN SELECT RAISE(ABORT, 'synthetic completion failure'); END")
    first = cli.run("approve", pid, mode="ack" if fault.endswith("rollback") else fault)
    if fault == "crash-before-produce":
        assert first.returncode == 74, (first.returncode, first.stderr)
    fresh = L1(cli.path, 4)
    assert fresh.pending_get(pid)["status"] == "approved", (first.returncode, first.stderr)
    job = job_for(fresh, pid, "unknown", "sending")
    batch = job["batch_id"]
    if fault != "crash-before-produce":
        failure(first, batch)
    kinds = {"crash-before-produce": ["producer_entered"], "lose-ack": ["sent"]}.get(fault, ["sent", "ack"])
    records = cli.records()
    assert [r["kind"] for r in records] == kinds
    if fault.endswith("rollback"):
        assert ledger_snapshot(cli.path) == []
        sql(cli.path, "DROP TRIGGER stop_finalize")

    restarted = cli.run("approve", pid)
    failure(restarted, batch)
    sql(cli.path, "UPDATE pending_writes SET created_at=datetime('now', '-49 hours') WHERE id=?", (pid,))
    expired_repeat = cli.run("approve", pid)
    failure(expired_repeat, batch)
    shown = success(cli.run("show", pid))
    assert shown["delivery"] in ({"unknown"} if job["state"] == "unknown" else {"unknown", "sending"})
    assert shown["status"] == "approved" and shown["batch_id"] == batch
    assert binding(job_for(fresh, pid, "unknown", "sending")) == binding(job)
    assert cli.records() == records and ledger_snapshot(cli.path) == []
    assert job_count(cli.path, pid) == 1
    print(f"HREV-03 {fault} pid={pid} batch={batch} corr={job['correlation_id']} decision=approved "
          f"delivery={shown['delivery']} calls={kinds.count('sent')} ledger=0 "
          f"codes={[first.returncode, restarted.returncode, expired_repeat.returncode]}")


@pytest.mark.parametrize("diagnostic_failure", [False, True])
def test_hrev02_late_conflict_preserves_foreign_ledger(tmp_path, diagnostic_failure):
    cli = Cli(tmp_path)
    db = L1(cli.path, 4)
    pid = enqueue(db)
    if diagnostic_failure:
        sql(cli.path, "CREATE TRIGGER stop_conflict BEFORE UPDATE ON approval_jobs "
                      "WHEN NEW.state = 'conflict' "
                      "BEGIN SELECT RAISE(ABORT, 'synthetic diagnostic failure'); END")
    first = cli.run("approve", pid, mode="late-conflict")
    sent, ack = cli.records()
    assert [sent["kind"], ack["kind"]] == ["sent", "ack"]
    batch = sent["event"]["batch_id"]
    assert ack["batch_id"] == batch
    foreign = [(batch, "other-source", '["ch"]', '["en"]', '["cl"]', "2000-01-01 00:00:00", "other")]
    print(f"HREV-02 first pid={pid} batch={batch} corr={sent['event']['correlation_id']} calls=1 ACK=1 "
          f"foreign_retained={ledger_snapshot(cli.path) == foreign} exit={first.returncode}")
    failure(first, batch)
    assert ledger_snapshot(cli.path) == foreign
    fresh = L1(cli.path, 4)
    states = ("unknown", "sending") if diagnostic_failure else ("conflict",)
    initial = job_for(fresh, pid, *states)
    assert json.loads(initial["event_json"]) == sent["event"]
    assert fresh.pending_get(pid)["status"] == "approved"
    again = cli.run("approve", pid)
    failure(again, batch)
    shown = success(cli.run("show", pid))
    assert shown["status"] == "approved" and shown["delivery"] in states and shown["batch_id"] == batch
    assert binding(job_for(fresh, pid, *states)) == binding(initial)
    assert cli.records() == [sent, ack]
    assert ledger_snapshot(cli.path) == foreign and job_count(cli.path, pid) == 1
    print(f"HREV-02 late conflict pid={pid} batch={batch} corr={initial['correlation_id']} approved/{shown['delivery']} "
          f"calls=1 foreign_ledger=unchanged codes={[first.returncode, again.returncode]}")


def test_t13_reject_cli_response_keeps_original_shape(tmp_path):
    cli = Cli(tmp_path)
    db = L1(cli.path, 4)
    pid = enqueue(db)
    assert success(cli.run("reject", pid, "synthetic", "reason")) == {"rejected": 1, "id": pid}
    repeated = cli.run("reject", pid, "new reason")
    assert repeated.returncode == 1 and json.loads(repeated.stdout) == {"rejected": 0, "id": pid}
    assert db.pending_get(pid)["reason"] == "synthetic reason"
    denied = cli.run("approve", pid)
    failure(denied)
    assert cli.records() == [] and ledger_snapshot(cli.path) == []


def test_two_cli_migrations_preserve_history_and_do_not_quarantine_new_pending(tmp_path):
    cli = Cli(tmp_path)
    # Original pending_writes schema, deliberately without any 0.2.1 markers.
    sql(cli.path, "CREATE TABLE pending_writes (id INTEGER PRIMARY KEY AUTOINCREMENT, "
                  "agent TEXT NOT NULL, tool TEXT NOT NULL, key TEXT NOT NULL, "
                  "event_json TEXT NOT NULL, ledger_json TEXT NOT NULL, preview TEXT NOT NULL, "
                  "created_at TEXT DEFAULT (datetime('now')), status TEXT NOT NULL DEFAULT 'pending', "
                  "decided_at TEXT, reason TEXT)")
    for status in ("pending", "approved", "rejected", "expired"):
        sql(cli.path, "INSERT INTO pending_writes (agent, tool, key, event_json, ledger_json, preview, status, reason) "
                      "VALUES ('legacy-agent', 'kb_link', 'legacy-key', ?, 'null', 'old preview', ?, ?)",
            (json.dumps(EVENT), status, "historical reason" if status != "pending" else None))
    columns = "id,agent,tool,key,event_json,ledger_json,preview,created_at,status,decided_at,reason"
    before = sql(cli.path, f"SELECT {columns} FROM pending_writes ORDER BY id")
    procs = [cli.start(mode="open-legacy") for _ in range(2)]
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            ready = [pool.submit(proc.stdout.readline) for proc in procs]
            try:
                assert [f.result(timeout=WAIT).strip() for f in ready] == ["READY", "READY"]
            finally:
                if not all(f.done() for f in ready):
                    for proc in procs:
                        if proc.poll() is None:
                            proc.kill()
        for proc in procs:
            proc.stdin.write("open\n")
            proc.stdin.flush()
        for proc in procs:
            out, err = proc.communicate(timeout=WAIT)
            assert proc.returncode == 0, (out, err)
            assert json.loads(out)["states"] == ["pending", "approved", "rejected", "expired"]
    finally:
        for proc in procs:
            if proc.poll() is None:
                proc.kill()
            proc.communicate()

    db = L1(cli.path, 4)
    assert sql(cli.path, f"SELECT {columns} FROM pending_writes ORDER BY id") == before
    for row in before:
        pid = row[0]
        failure(cli.run("approve", pid))
        assert db.approval_job(pid) is None
    assert cli.records() == [] and ledger_snapshot(cli.path) == []
    assert success(cli.run("reject", 1, "still may reject")) == {"rejected": 1, "id": 1}
    modern_id = enqueue(db, LINK)
    modern = success(cli.run("approve", modern_id))
    assert modern == expected(modern_id, modern["batch_id"], LINK)
    assert [r["kind"] for r in cli.records()] == ["sent", "ack"]
    assert job_count(cli.path, modern_id) == 1 and ledger_snapshot(cli.path) == []
