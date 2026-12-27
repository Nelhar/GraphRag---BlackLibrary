"""A12: журнал отказов мигрирует старую схему, resolve убирает отказ из счёта."""
import importlib.util
import sqlite3
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("mcp_l1", ROOT / "mcp/l1.py")
l1mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(l1mod)


def test_migration_and_resolve(tmp_path):
    db = tmp_path / "l1.db"
    old = sqlite3.connect(db)  # журнал в том виде, как он жил до T1.5
    old.execute("CREATE TABLE ingest_failures (batch_id TEXT NOT NULL, item_id TEXT, error TEXT, "
                "failed_at TEXT DEFAULT (datetime('now')))")
    old.execute("INSERT INTO ingest_failures (batch_id, item_id, error) VALUES ('b0', 's0', 'старый')")
    old.commit(); old.close()

    l1 = l1mod.L1Store(str(db), 4)
    l1.failure_add("b1", "s1", "boom", '{"worker": "neo4j"}')
    assert len(l1.failures_list()) == 2
    assert len(l1.failures_for("b0")) == 1

    assert l1.failure_resolve(1, "проверено") == 1
    assert l1.failure_resolve(1, "повторно") == 0          # уже разрешён — не перетирается
    assert len(l1.failures_for("b0")) == 0                  # kb_ingest_status.failed не считает
    assert [r["batch_id"] for r in l1.failures_list()] == ["b1"]
    everything = l1.failures_list(include_resolved=True)
    assert everything[0]["resolution"] == "проверено" and everything[1]["summary"] == '{"worker": "neo4j"}'

    l1mod.L1Store(str(db), 4)  # повторный старт: миграция идемпотентна
