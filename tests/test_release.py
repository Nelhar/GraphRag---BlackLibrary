"""Offline regression tests for publication and failure handling."""

import threading
from unittest.mock import Mock

import pytest

from orchestrator import Orchestrator
from scripts import enrich_graph as graph
from workers.kafka_worker import Worker, _parse


@pytest.mark.parametrize("error", ["rejected", "timeout"])
@pytest.mark.parametrize("dlq", [False, True])
def test_delivery_failure(error, dlq):
    producer = Mock()
    if error != "timeout":
        producer.produce.side_effect = lambda *a, **kw: kw["callback"](error, None)
    producer.flush.return_value = int(error == "timeout")
    if dlq:
        w = Worker.__new__(Worker)
        w.name, w.producer, w.dlq_topic = "test", producer, "dlq"
        with pytest.raises(RuntimeError):
            w._dlq({}, "bad", 1)
    else:
        o = Orchestrator.__new__(Orchestrator)
        o.producer = producer
        with pytest.raises(TimeoutError if error == "timeout" else RuntimeError):
            o.publish_ingest("test", "key", {})


def test_failed_query_releases_waiter():
    o = Orchestrator.__new__(Orchestrator)
    o._pending, o._lock, o._ready = {}, threading.Lock(), threading.Event()
    o._ready.set()
    o.reply_topic, o.query_timeout_ms, o.producer = "reply", 50, Mock()
    o.producer.produce.side_effect = BufferError
    with pytest.raises(BufferError):
        o._query_kafka("search", {})
    assert not o._pending


def test_tombstone():
    msg = Mock()
    msg.value.return_value = None
    assert _parse(msg)[0] is None


@pytest.mark.parametrize("n", [0, 1, 2])
def test_small_graph(n):
    rows = [
        dict(
            chunk_id=str(i), source_id="s", embedding=[1, 0], text="Example text for a synthetic test. " * 50
        )
        for i in range(n)
    ]
    empty = graph._norm([])
    assert graph.plan_similar({}, rows, [], empty) == ({}, [], 0, None, None)
    claims = [dict(id="c", emb=[1, 0], text="a", source_id="s")]
    edges, _ = graph.plan_claims({}, claims, rows, [], empty)
    assert len(edges) == n


def test_full_graph_next_requires_consecutive_indices():
    rows = [dict(chunk_id=str(i), source_id="s", chunk_index=i) for i in [3, 0, 2]]
    assert graph.plan_next(rows) == {("2", "NEXT", "3"): None}


def test_malformed_event_committed_only_after_delivery():
    w = Worker.__new__(Worker)
    w.name, w.dlq_topic, w.consumer, w.producer = "worker", "dlq", Mock(), Mock()
    msg = Mock()
    msg.error.return_value = None
    msg.value.return_value = b"bad"
    w.consumer.poll.return_value = msg
    w.producer.produce.side_effect = lambda *a, **kw: kw["callback"]("failed", None)
    with pytest.raises(RuntimeError, match="DLQ"):
        w.run()
    w.consumer.commit.assert_not_called()
    w.consumer.close.assert_called_once()


def test_df_cache_has_capacity(monkeypatch):
    from common import read_clickhouse as ch

    monkeypatch.setattr(ch, "_df_cache", {})
    monkeypatch.setattr(ch, "_DF_MAX", 2)
    client = Mock()
    client.query.return_value.result_rows = [(10, [2])]
    for term in ["a", "b", "c"]:
        assert ch._doc_freqs(client, [term], []) == (10, [2])
    assert len(ch._df_cache) == 2
