"""Direct ClickHouse writes must follow ACKs for the entire related Kafka batch."""

import json
import logging
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import confluent_kafka
import pytest

ROOT = Path(__file__).resolve().parents[1]
CHUNKS = 502  # Two Kafka messages in either script, so a partial ACK is observable.


def run_quality(monkeypatch, ch):
    ch.query.return_value.result_rows = [(f"c{i}", "ok", "short") for i in range(CHUNKS)]
    monkeypatch.setitem(sys.modules, "db", SimpleNamespace(DB=lambda: SimpleNamespace(ch=ch)))
    script = ROOT / "scripts/quality_apply.py"
    monkeypatch.setattr(sys, "argv", [str(script), "--apply"])
    old_logging_level = logging.root.manager.disable
    try:
        runpy.run_path(str(script), run_name="__main__")
    finally:
        logging.disable(old_logging_level)


def run_enrich(monkeypatch, tmp_path, ch, producer):
    from scripts import enrich_graph as graph

    packs = tmp_path / "packs"
    packs.mkdir()
    spec = tmp_path / "graph.json"
    spec.write_text(json.dumps({"sources": {"book": {"title": "Synthetic", "pack": "new"}}}),
                    encoding="utf-8")  # JSON is a subset of YAML.
    for key, value in {
        "PACKS_DIR": str(packs), "NEO4J_URI": "bolt://unused", "NEO4J_PASSWORD": "unused",
        "CLICKHOUSE_HOST": "unused", "CLICKHOUSE_PASSWORD": "unused",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.setattr(graph, "ENRICH_STATE", str(tmp_path / "enrich-state.json"))
    monkeypatch.setattr(graph, "Producer", producer)
    monkeypatch.setattr(graph, "GraphDatabase", SimpleNamespace(driver=Mock()))
    monkeypatch.setattr(graph.clickhouse_connect, "get_client", Mock(return_value=ch))
    chunks = [dict(chunk_id=f"c{i}", chunk_index=i, source_id="s") for i in range(CHUNKS)]
    sources = [{"id": "s", "title": "Synthetic"}]
    monkeypatch.setattr(graph, "load_state", lambda *_: ([], [], [], sources, [], chunks))
    ch.query.side_effect = [SimpleNamespace(result_rows=rows) for rows in (
        [("2020-01-01 00:00:00",)], [("old", CHUNKS)], [(CHUNKS,)],
    )]
    monkeypatch.setattr(sys, "argv", ["enrich_graph.py", "apply", "--spec", str(spec),
                                     "--steps", "next,repack"])
    graph.main()


@pytest.mark.parametrize("script", ("quality_apply", "enrich_graph"))
@pytest.mark.parametrize("delivery", ("flush-pending", "callback-error", "no-callback", "partial-ack", "ack"))
def test_clickhouse_writes_require_all_kafka_acks(monkeypatch, tmp_path, script, delivery):
    trace = []
    outbox = []

    class Producer:
        def __init__(self, _config):
            pass

        def produce(self, topic, *, key, value, callback=None, on_delivery=None):
            assert topic == "graphrag.ingest.v1"
            assert key == {"quality_apply": b"quality-apply", "enrich_graph": b"graph-enrich"}[script]
            outbox.append((json.loads(value), on_delivery or callback))
            trace.append("produce")

        def poll(self, _timeout):
            pass

        def flush(self, _timeout):
            trace.append("flush")
            if delivery == "flush-pending":
                return len(outbox)
            if delivery != "no-callback":
                for index, (_, callback) in enumerate(outbox):
                    if delivery == "partial-ack" and index == len(outbox) - 1:
                        break
                    err = RuntimeError("synthetic delivery error") if delivery == "callback-error" else None
                    assert callable(callback), "producer did not register a delivery callback"
                    trace.append("delivery-error" if err else "ack")
                    callback(err, None)
            return 0

    def record_mutation(sql, **_kwargs):
        trace.append(" ".join(sql.split()[:2]))

    ch = Mock()
    ch.command.side_effect = record_mutation
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "test-not-a-broker")
    exit_code = 0
    try:
        if script == "quality_apply":
            monkeypatch.setattr(confluent_kafka, "Producer", Producer)
            run_quality(monkeypatch, ch)
        else:
            # Retain the historical ACK-order check below the new, unconditional
            # repack interlock. test_deletion_tools exercises the actual refusal.
            from scripts import enrich_graph
            monkeypatch.setattr(enrich_graph, '_check_repack_authority', lambda moves: None)
            run_enrich(monkeypatch, tmp_path, ch, Producer)
    except SystemExit as exc:
        exit_code = exc.code

    field, payload_size, commands = {
        "quality_apply": ("chunk_quality", CHUNKS, ["ALTER TABLE"]),
        "enrich_graph": ("relations", CHUNKS - 1, ["INSERT INTO", "ALTER TABLE"]),
    }[script]
    assert len(outbox) == 2
    assert len({event["batch_id"] for event, _ in outbox}) == 1
    assert sum(len(event[field]) for event, _ in outbox) == payload_size
    if delivery == "ack":
        assert exit_code in (0, None)
        assert [event for event in trace if event in {"ack", *commands}] == ["ack", "ack", *commands], trace
    else:
        assert ch.command.call_count == 0, (delivery, exit_code, trace)
        assert exit_code not in (0, None), (delivery, trace)
