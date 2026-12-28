"""Trusted H22-04 wiring: only the spawned owner receives the queue path."""

import ast
import json
import os
import sqlite3
import sys
import time
import uuid
from concurrent.futures import Future
from contextlib import closing, contextmanager
from multiprocessing import get_context
from pathlib import Path
from threading import Thread, setprofile as set_thread_profile
from types import SimpleNamespace
from urllib.parse import unquote

import pytest
from agents import Agent, current_agent
from common import delete_authority
from common.deletion_fence import Fence
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

AUTHOR = Agent("h22-requester", "admin", "queue", "high", True)
SERVER = Path(__file__).resolve().parents[1] / "mcp" / "server.py"
ROLES = ("requester", "operator", "diagnostics")
LIMIT = 65536
WAIT = 8


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")


def _unique(pairs):
    result = {}
    for key, value in pairs:
        assert key not in result, f"duplicate response field {key!r}"
        result[key] = value
    return result


def _nonfinite(value):
    raise AssertionError(f"nonfinite response number {value}")


class Client:
    def __init__(self, pipe):
        self.pipe = pipe

    def close(self):
        self.pipe.close()

    def call(self, op, **args):
        return self.exchange(_json({"op": op, "args": args}))

    def exchange(self, frame):
        # Even send_bytes can block (e.g. a large frame to a broken owner).
        reply = Future()

        def roundtrip():
            try:
                self.pipe.send_bytes(frame)
                data = self.pipe.recv_bytes(LIMIT)
                reply.set_result(json.loads(data.decode("utf-8"), object_pairs_hook=_unique,
                                            parse_constant=_nonfinite))
            except BaseException as exc:
                reply.set_exception(exc)

        Thread(target=roundtrip, daemon=True).start()
        return reply.result(timeout=WAIT)


def _no_objects(*_args, **_kwargs):
    raise AssertionError("the queue protocol must not use Connection.send/recv")


def _owner(path, servers, fence_path, key_path, journal, lose_ack):
    os.environ["BL_DELETE_FENCE"] = str(fence_path)
    os.environ["BL_DELETE_PRIVATE_KEY_FILE"] = str(key_path)

    def record(*entry):
        with journal.open("ab") as out:
            out.write(_json(entry) + b"\n")

    def audit(event, args):
        if event in {"socket.__new__", "socket.connect", "socket.getaddrinfo"}:
            raise AssertionError("H22-04 must not use sockets or DNS")
        if event == "sqlite3.connect":
            target = str(args[0])
            canonical = os.path.normcase(str(path.resolve()))
            if os.path.normcase(target) == canonical or (
                target.startswith("file:") and target.partition("?")[0] == path.as_uri()
            ):
                record("queue-open", os.getpid())
            elif not (target.startswith("file:") and
                      unquote(target.partition("?")[0]) == unquote(fence_path.as_uri()) and
                      target.partition("?")[2] == "mode=ro"):
                raise AssertionError("H22-04 must not open other databases")

    def publish(key, event):
        record("publish", key, event)
        if lose_ack:
            raise OSError("synthetic loss of publication ACK")

    for conn in servers:
        conn.send = conn.recv = _no_objects
    sys.addaudithook(audit)
    try:
        # conftest adds the repository's mcp/ modules without shadowing pip's mcp.
        from approval import approve_pending_v1
        from hybrid_queue_lab import serve_queue
        from l1 import L1Store

        observed = {fn.__code__: fn.__name__ for fn in (L1Store.pending_add, L1Store.pending_decide,
                                                      approve_pending_v1)}

        def profile(frame, event, _arg):
            if event == "call" and frame.f_code in observed:
                record("call", observed[frame.f_code])

        sys.setprofile(profile)
        set_thread_profile(profile)
        try:
            serve_queue(str(path), *servers, author=AUTHOR.name, publish=publish)
        finally:
            sys.setprofile(None)
            set_thread_profile(None)
    finally:
        for conn in servers:
            conn.close()


def source_request(source, epoch, pending_add, monkeypatch):
    """Run the actual preview and confirmation tool, not server startup or a DB client."""
    selected = {"_new_ids", "_now", "kb_forget"}
    functions = [node for node in ast.parse(SERVER.read_text(encoding="utf-8")).body
                 if isinstance(node, ast.FunctionDef) and node.name in selected]
    assert {node.name for node in functions} == selected
    for fn in functions:
        fn.decorator_list = []

    summary = {"found": True, "source_id": source, "detail": "синтетический источник"}

    def preview_source(target):
        assert target == source
        return summary

    calls = []

    def enqueue(agent, tool, key, event, ledger, preview):
        assert (agent, tool, key, ledger) == (AUTHOR.name, "kb_forget", source, None)
        assert event["agent"] == AUTHOR.name and event["source"] == {"source_id": source}
        calls.append(key)
        return pending_add(agent, tool, key, event, ledger, preview)

    env = dict(db=SimpleNamespace(preview_source_deletion=preview_source),
               l1=SimpleNamespace(pending_add=enqueue), current_agent=current_agent, time=time, uuid=uuid)
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(SERVER), "exec"), env)
    forget = env["kb_forget"]
    token = current_agent.set(AUTHOR)
    try:
        # The harness reads this generation from the real temporary Fence while the
        # owner is stopped. The requester gets the cut, not any SQLite path/handle.
        with monkeypatch.context() as patch:
            patch.setattr(delete_authority, "generation", lambda: epoch)
            offer = forget(source_id=source)
            assert offer["confirm_required"] is True and offer["preview"] == summary
            with pytest.raises(ValueError, match="подтверждение"):
                forget(source_id=source, confirm=True, confirmation="wrong")
            assert not calls
            response = forget(source_id=source, confirm=True, confirmation=offer["confirmation"])
    finally:
        current_agent.reset(token)
    assert calls == [source] and "deleted" not in response
    return response["pending_approval"]


class QueueLab:
    def __init__(self, tmp_path, monkeypatch):
        self.path = tmp_path / "queue # h22.sqlite"
        self.fence_path = tmp_path / "fence # h22.sqlite"
        self._key = tmp_path / "synthetic-operator.pem"
        self._tmp = tmp_path
        self._patch = monkeypatch
        self._run = 0
        self._active = False
        self.last = []
        self.calls = []
        private = Ed25519PrivateKey.generate()
        self._key.write_bytes(private.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                                    serialization.NoEncryption()))
        self.public_key = private.public_key()
        Fence.create(self.fence_path)

    @contextmanager
    def owner(self, *, lose_ack=False):
        assert not self._active
        self._run += 1
        journal = self._tmp / f"owner-{self._run}.jsonl"
        ctx = get_context("spawn")
        pairs = [ctx.Pipe(duplex=True) for _ in ROLES]
        servers = tuple(server for _, server in pairs)
        clients = {role: Client(pair[0]) for role, pair in zip(ROLES, pairs)}
        process = ctx.Process(target=_owner, args=(self.path, servers, self.fence_path,
                                                   self._key, journal, lose_ack), daemon=True)
        self._active = True
        try:
            try:
                process.start()
            finally:
                for conn in servers:
                    conn.close()
            assert process.pid != os.getpid()
            yield SimpleNamespace(**clients)
        finally:
            for client in clients.values():
                client.close()
            try:
                if process.pid is not None:
                    process.join(WAIT)
                    if process.is_alive():
                        process.terminate()
                        process.join(2)
                        if process.is_alive():
                            process.kill()
                            process.join(2)
                        pytest.fail("owner did not stop after EOF on all three channels")
                    # Do not mask an operation/EOF failure with an exit-code check.
                    if sys.exc_info()[0] is None:
                        assert process.exitcode == 0
                        records = [json.loads(line) for line in journal.read_bytes().splitlines()]
                        assert {entry[1] for entry in records if entry[0] == "queue-open"} == {process.pid}
                        self.last = [(entry[1], entry[2]) for entry in records if entry[0] == "publish"]
                        self.calls = [entry[1] for entry in records if entry[0] == "call"]
            finally:
                self._active = False
                process.close()

    def generation(self):
        assert not self._active
        with self._patch.context() as patch:
            patch.setenv("BL_DELETE_FENCE", str(self.fence_path))
            return delete_authority.generation()

    def draft(self, source, epoch):
        captured = {}

        def capture(_agent, _tool, key, event, _ledger, preview):
            captured.update(key=key, event=event, preview=preview)
            return 1

        source_request(source, epoch, capture, self._patch)
        return captured

    def submit(self, client, source, epoch):
        def enqueue(_agent, _tool, key, event, _ledger, preview):
            reply = client.call("submit", key=key, event=event, preview=preview)
            assert set(reply) == {"ok", "result"} and reply["ok"] is True
            pid = reply["result"]
            assert type(pid) is int and pid > 0
            return pid

        return source_request(source, epoch, enqueue, self._patch)

    def snapshot(self):
        assert not self._active
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True, timeout=2)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA query_only=ON")
            return {table: [dict(row) for row in conn.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                    for table in ("sqlite_schema", "sqlite_sequence", "pending_writes", "approval_jobs", "ingest_batches")}

    def expire_between_runs(self, pid):
        assert not self._active
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True, timeout=2)) as conn, conn:
            assert conn.execute("UPDATE pending_writes SET created_at = '2000-01-01 00:00:00' WHERE id = ?",
                                (pid,)).rowcount == 1


@pytest.fixture
def queue_lab(tmp_path, monkeypatch):
    return QueueLab(tmp_path, monkeypatch)
