"""Linux service owning the isolated approval queue and DLQ journal."""

import json
import os
import stat
import sys
import threading
from contextlib import closing, contextmanager
from contextvars import ContextVar
from pathlib import Path

if __name__ == "__main__" and Path(__file__).parent.name == "mcp":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from confluent_kafka import Consumer, Producer

from common import isolated_ipc
from common.kafka_security import kafka_bootstrap_servers, kafka_tls
from isolated_owner import Owner
from l1 import L1Store

_CHANNELS = ("state", "editor", "admin", "operator", "diagnostics")
_DLQ = "graphrag.dlq.v1"
_INGEST = "graphrag.ingest.v1"
_DELIVERY_TIMEOUT = 4.0  # Below the IPC exchange timeout.
# Scope lifecycle signals to the service's worker, not standalone DLQ calls.
_DLQ_STATE = ContextVar("isolated_dlq_state", default=None)


def publish(producer, key, event):
    """Send once and require exactly one successful receipt for this call."""
    receipts = []

    def delivered(error, message):
        receipts.append(error is None and message is not None)

    producer.produce(_INGEST, key=key.encode("utf-8"),
                     value=json.dumps(event, ensure_ascii=False, allow_nan=False).encode("utf-8"),
                     on_delivery=delivered)
    producer.flush(_DELIVERY_TIMEOUT)
    if receipts != [True]:
        raise RuntimeError("Approval delivery not confirmed; do not resend")


def _text(value):
    if isinstance(value, str):
        try:
            value.encode("utf-8")
        except UnicodeError:
            return None
        return value
    return None


def _failure_fields(raw):
    try:
        event = json.loads(raw)
    except (ValueError, TypeError, RecursionError):
        event = None
    if not isinstance(event, dict):
        return "(нет batch_id)", None, "unknown", '{"raw_undecodable":true}'
    source, failure = event.get("source"), event.get("failure")
    source = source if isinstance(source, dict) else {}
    failure = failure if isinstance(failure, dict) else {}
    summary = {
        "worker": _text(failure.get("worker")), "kind": _text(failure.get("kind")) or "error",
        "op": _text(event.get("op")), "title": _text(source.get("title")), "uri": _text(source.get("uri")),
        "raw_undecodable": event.get("raw_undecodable") is True,
    }
    for key in ("chunks", "entities", "claims", "relations"):
        items = event.get(key)
        summary[key] = len(items) if isinstance(items, list) else 0
    return (_text(event.get("batch_id")) or "(нет batch_id)",
            _text(source.get("source_id")) or _text(event.get("correlation_id")),
            (_text(failure.get("last_error")) or "unknown")[:2000],
            json.dumps(summary, ensure_ascii=False))


def _record_dlq(store, message, position):
    with store._write() as db:
        if db.execute("SELECT 1 FROM isolated_dlq_positions WHERE topic=? AND partition=? AND offset=?",
                      position).fetchone() is not None:
            return
        saved = db.execute("INSERT INTO ingest_failures (batch_id, item_id, error, summary) VALUES (?, ?, ?, ?)",
                           _failure_fields(message.value()))
        recorded = db.execute("INSERT INTO isolated_dlq_positions (topic, partition, offset) VALUES (?, ?, ?)",
                              position)
        if saved.rowcount != 1 or recorded.rowcount != 1:
            raise RuntimeError("DLQ write not confirmed")


def run_dlq(store):
    """Persist the failure and position together before acknowledging Kafka."""
    stopping, failed = _DLQ_STATE.get() or (None, None)
    if stopping is not None and stopping.is_set():
        return
    consumer = None
    try:
        consumer = Consumer({
            "bootstrap.servers": kafka_bootstrap_servers(),
            "group.id": "graphrag-mcp-dlq",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",
            **kafka_tls(),
        })
        consumer.subscribe([_DLQ])
        while stopping is None or not stopping.is_set():
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error() is not None:
                raise RuntimeError("DLQ polling failed")
            topic, partition, offset = message.topic(), message.partition(), message.offset()
            _record_dlq(store, message, (topic, partition, offset))
            committed = consumer.commit(message=message, asynchronous=False)
            # Synchronous commit can return a per-partition error instead of raising.
            if not committed or len(committed) != 1:
                raise RuntimeError("DLQ commit not confirmed")
            receipt = committed[0]
            if (receipt.error is not None
                    or (receipt.topic, receipt.partition, receipt.offset) != (topic, partition, offset + 1)):
                raise RuntimeError("DLQ commit not confirmed")
    except Exception:
        if failed is not None:
            failed.set()  # Stop serving before Kafka cleanup, which can block.
        raise
    finally:
        if consumer is not None:
            consumer.close()


@contextmanager
def _queue_lock(path):
    import fcntl  # Linux in production; testable without importing it on Windows.

    lock_path = path.with_name(f".{path.name}.owner.lock")
    flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    fd = os.open(lock_path, flags, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise PermissionError("Unsafe approval queue lock")
        if os.name == "posix" and info.st_mode & 0o022:
            raise PermissionError("Unsafe approval queue lock permissions")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        # Never replace the lock inode.
        os.close(fd)


def _queue_config():
    queue = os.environ.get("SQLITE_PATH")
    if not queue:
        raise RuntimeError("SQLITE_PATH is required")
    path = Path(queue).resolve()
    dimension = int(os.environ.get("EMBED_DIM", "1024"))
    if dimension <= 0 or path.is_dir():
        raise ValueError("Invalid approval queue configuration")
    return path, dimension


def initialize_queue():
    """One-time preparation of a new queue; never start the owner or broker."""
    path, dimension = _queue_config()
    with _queue_lock(path):
        L1Store.initialize_isolated(path, dimension)


def main():
    path, dimension = _queue_config()
    with _queue_lock(path):
        store = L1Store(str(path), dimension, isolated_existing=True)
        with closing(store._conn):
            producer = Producer({
                "bootstrap.servers": kafka_bootstrap_servers(),
                "acks": "all",
                "enable.idempotence": True,
                "delivery.timeout.ms": int(_DELIVERY_TIMEOUT * 1000),
                **kafka_tls(),
            })
            stopping, failed = threading.Event(), threading.Event()

            def require_dlq():
                if failed.is_set():
                    raise RuntimeError("DLQ processing failed")

            def send(key, event):
                require_dlq()
                publish(producer, key, event)

            owner = Owner(store, publish=send, dimension=dimension)

            def watch():
                token = _DLQ_STATE.set((stopping, failed))
                try:
                    run_dlq(store)
                    if not stopping.is_set():
                        raise RuntimeError("DLQ worker stopped unexpectedly")
                except Exception:
                    failed.set()
                    # serve() has no shutdown hook. Fail the process rather than
                    # leave the listeners answering from an incomplete journal.
                    try:
                        print("Isolated approval service: DLQ processing failed", file=sys.stderr, flush=True)
                    finally:
                        os._exit(1)
                finally:
                    _DLQ_STATE.reset(token)

            def dispatch(channel, op, args):
                require_dlq()
                result = owner.dispatch(channel, op, args)
                require_dlq()
                return result

            watcher = threading.Thread(target=watch, name="isolated-dlq", daemon=False)
            try:
                watcher.start()
                if not failed.is_set():
                    isolated_ipc.serve(_CHANNELS, dispatch)
            finally:
                stopping.set()
                if watcher.ident is not None:
                    try:
                        watcher.join()
                    except KeyboardInterrupt:
                        # Do not unlock while an interrupted join leaves the worker alive.
                        os._exit(130)
            return 1 if failed.is_set() else 0


if __name__ == "__main__":
    try:
        status = main()
    except KeyboardInterrupt:
        status = 130
    except Exception:
        print("Isolated approval service unavailable", file=sys.stderr)
        status = 1
    raise SystemExit(status)
