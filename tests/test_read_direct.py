"""T3.3: чтение без Kafka — прямой режим и автоматический фолбэк с пометкой."""
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "mcp"))
from orchestrator import Orchestrator  # noqa: E402


def make(mode, direct):
    o = Orchestrator.__new__(Orchestrator)      # без подключения к брокеру
    from concurrent.futures import ThreadPoolExecutor
    o.direct, o.read_mode, o.query_timeout_ms = direct, mode, 500
    o._kafka_ok = (0.0, True)
    o._pool = ThreadPoolExecutor(max_workers=4)
    return o


def ok(b):
    return lambda ev: [{"id": f"{b}-{ev['op']}"}]


def test_direct_mode_no_kafka_mark():
    o = make("direct", {"neo4j": ok("n"), "clickhouse": ok("c")})
    r = o.query(op="search", query_embedding=[0.1])
    assert {i["id"] for i in r["items"]} == {"n-search", "c-search"} and r["degraded"] == []


def test_auto_falls_back_and_marks_kafka(monkeypatch):
    o = make("auto", {"neo4j": ok("n"), "clickhouse": ok("c")})
    monkeypatch.setattr(o, "kafka_alive", lambda: False)
    r = o.query(op="fetch", ids=["x"])
    assert len(r["items"]) == 2 and r["degraded"] == ["kafka"]


def test_auto_uses_kafka_when_alive(monkeypatch):
    o = make("auto", {"neo4j": ok("n"), "clickhouse": ok("c")})
    monkeypatch.setattr(o, "kafka_alive", lambda: True)
    monkeypatch.setattr(o, "_query_kafka", lambda op, f: {"items": [], "degraded": [], "took_ms": 0, "via": "kafka"})
    assert o.query(op="search")["via"] == "kafka"


def test_direct_branch_failure_and_timeout_degrade():
    def boom(ev):
        raise RuntimeError("down")

    def slow(ev):
        time.sleep(2)
        return []
    o = make("auto", {"neo4j": boom, "clickhouse": slow})
    o._kafka_ok = (time.monotonic(), False)
    r = o.query(op="search")
    assert r["degraded"] == ["clickhouse", "kafka", "neo4j"] and r["items"] == []


def test_neighbors_only_neo4j():
    o = make("direct", {"neo4j": ok("n"), "clickhouse": pytest.fail})
    assert [i["id"] for i in o.query(op="neighbors", id="E")["items"]] == ["n-neighbors"]
