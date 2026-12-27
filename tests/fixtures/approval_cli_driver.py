"""Child process for the real approval CLI; only Kafka's boundary is replaced."""
import json
import os
import runpy
import sqlite3
import sys
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from types import ModuleType

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "mcp"), str(ROOT)]
mode, dbpath, logfile, *args = sys.argv[1:]
os.environ.update(SQLITE_PATH=dbpath, EMBED_DIM="4", KAFKA_BOOTSTRAP_SERVERS="test-not-a-broker")


def audit(kind, **fields):
    with open(logfile, "a", encoding="utf-8") as log:
        log.write(json.dumps({"kind": kind, **fields}, ensure_ascii=False) + "\n")


class Producer:
    def __init__(self, _config):
        if mode == "crash-before-produce":
            audit("producer_entered")
            os._exit(74)

    def produce(self, topic, *, key, value, on_delivery):
        self.event = json.loads(value)
        self.callback = on_delivery
        audit("sent", topic=topic, key=key.decode(), event=self.event)
        if mode == "gated":
            print("TRANSPORT_ENTERED", file=sys.stderr, flush=True)
            if sys.stdin.readline().strip() != "release":
                os._exit(75)

    def flush(self, _timeout):
        if mode == "lose-ack":
            return 1
        if mode == "late-conflict":
            # Deliberately simulate a legacy writer bypassing the public guard.
            # The foreign ledger commits on another SQLite connection during send.
            with closing(sqlite3.connect(dbpath)) as conn, conn:
                conn.execute(
                    "INSERT INTO ingest_batches "
                    "(batch_id, source_id, chunk_ids, entity_ids, claim_ids, queued_at, agent) "
                    "VALUES (?, 'other-source', '[\"ch\"]', '[\"en\"]', '[\"cl\"]', '2000-01-01 00:00:00', 'other')",
                    (self.event["batch_id"],),
                )
        self.callback(None, None)
        audit("ack", batch_id=self.event["batch_id"])
        return 0


if mode in {"prepare", "open-legacy"}:
    from l1 import L1

    if mode == "open-legacy":
        print("READY", flush=True)
        if sys.stdin.readline().strip() != "open":
            os._exit(75)
    db = L1(dbpath, 4)
    if mode == "prepare":
        db.prepare_approval(int(args[0]), lambda: ("corr", "batch"),
                            lambda: datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
        # The caller receives no successful answer after durable prepare.
        os._exit(73)
    print(json.dumps({"states": [r["status"] for r in db.pending_list(status=None)]}))
else:
    kafka = ModuleType("confluent_kafka")
    kafka.Producer = Producer
    sys.modules["confluent_kafka"] = kafka
    sys.argv = [str(ROOT / "scripts/approve.py"), *args]
    runpy.run_path(sys.argv[0], run_name="__main__")
