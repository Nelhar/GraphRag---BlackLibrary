"""Структурно некорректная связь не должна захватывать реестр удаления."""

import json
from unittest.mock import Mock

import pytest

from common.deletion_fence import Fence
from test_batch_order import FakeEmbedder, _load_worker
from test_deletion_worker import _Run


@pytest.mark.parametrize(
    "relation, acknowledge",
    [
        pytest.param({"rel": "USES", "to": "e2"}, True, id="missing-from"),
        pytest.param({"from": "e1", "rel": "USES"}, True, id="missing-to"),
        pytest.param({"from": "e1", "to": "e2"}, True, id="missing-rel"),
        pytest.param({"from": "", "rel": "USES", "to": "e2"}, True, id="empty-from"),
        pytest.param({"from": "e1", "rel": "USES", "to": ""}, True, id="empty-to"),
        pytest.param({"from": None, "rel": "USES", "to": "e2"}, True, id="null-from"),
        pytest.param({"from": "e1", "rel": "USES", "to": {"id": "e2"}}, True, id="object-to"),
        pytest.param({"from": "e1", "to": "e2"}, False, id="missing-rel-without-dlq-ack"),
    ],
)
def test_malformed_relation_rejected_before_claim(tmp_path, monkeypatch, relation, acknowledge):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    fence = Fence(path)
    initial = fence.snapshot()
    apply = Mock(wraps=fence.apply)
    monkeypatch.setattr(fence, "apply", apply)

    event = {
        "op": "upsert",
        "batch_id": "synthetic-rel-batch",
        "correlation_id": "synthetic-rel-correlation",
        "relations": [relation],
    }
    run = _Run(monkeypatch, "neo4j", [event])
    neo = _load_worker("worker_neo4j")
    run.worker.fence = fence
    run.worker.prepare_batch = neo.prepare_batch
    run.worker.process_batch = neo.process_batch
    run.worker.dlq_topic = "graphrag.dlq.v1"
    driver = Mock(side_effect=RuntimeError("Неожиданный вызов драйвера Neo4j"))
    monkeypatch.setattr(neo, "driver", driver)
    monkeypatch.setattr(neo, "embedder", FakeEmbedder)
    monkeypatch.setattr(neo, "_dlq_producer", lambda: run.producer)

    # Broker ACK поступает во время flush; пустая очередь сама по себе не ACK.
    run.producer.produce.side_effect = None

    def flush(_timeout):
        if acknowledge:
            run.producer.produce.call_args.kwargs["callback"](None, None)
            run.completed.append("dlq-ack")
        return 0

    run.producer.flush.side_effect = flush
    error = run.run()

    assert (apply.call_count, driver.call_count) == (0, 0), "Вызовы Fence.apply и драйвера Neo4j"
    assert Fence(path).snapshot() == initial
    run.producer.produce.assert_called_once()
    record = run.producer.produce.call_args
    assert record.args[0] == run.worker.dlq_topic
    dlq = json.loads(record.kwargs["value"])
    assert dlq["batch_id"] == event["batch_id"]
    assert dlq["correlation_id"] == event["correlation_id"]
    assert dlq["relations"] == [relation]
    assert dlq["failure"]["worker"] == "neo4j"
    if acknowledge:
        assert error is None, error
        assert run.consumer.commits == [(1, ("dlq-ack",))]
    else:
        assert not run.consumer.commits
