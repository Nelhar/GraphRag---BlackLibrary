"""D22-06: Neo4j partial DLQ delivery and Kafka ingress IDs, without services."""

import json
import sys
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError

from common.deletion_fence import Fence
from test_batch_order import _load_worker


TOPIC = "graphrag.ingest.v1"
DLQ = "graphrag.dlq.v1"
INPUT_KEY = b"synthetic-private-kafka-key"
SHARED_CORRELATION = "synthetic-private-correlation"
BROKER_ERROR = KafkaError(KafkaError._TRANSPORT)


class _Producer:
    """The callback schedule references a produce call, not its Kafka key."""

    def __init__(self, trace, label, schedule):
        self.trace, self.label = trace, label
        self.schedule = list(schedule)
        self.records = []
        self.delivered = []

    def produce(self, topic, *, callback, key, value, headers=None):
        self.records.append(SimpleNamespace(topic=topic, callback=callback, key=key,
                                            value=value, headers=headers))

    def flush(self, timeout):
        self.trace.append((self.label, "flush"))
        pending = []
        for index, err in self.schedule:
            if index >= len(self.records):
                pending.append((index, err))
                continue
            record = self.records[index]
            self.delivered.append((index, err))
            self.trace.append((self.label, "ack" if err is None else "error", index))
            record.callback(err, record)
        self.schedule = pending
        return 0  # Even without a delivery callback, the queue can appear empty.


@pytest.fixture
def neo():
    return _load_worker("worker_neo4j")


@pytest.mark.parametrize(
    "schedule,success",
    [
        pytest.param((), False, id="no-callback"),
        pytest.param(((0, None),), False, id="only-one-group"),
        pytest.param(((0, None), (0, None)), False, id="duplicate-instead-of-other-group"),
        pytest.param(((0, BROKER_ERROR), (1, None)), False, id="error-then-success"),
        pytest.param(((1, None), (0, BROKER_ERROR)), False, id="success-then-error"),
        pytest.param(((1, None), (0, None)), True, id="successes-out-of-order"),
    ],
)
def test_partial_dlq_requires_success_for_each_group(neo, monkeypatch, schedule, success):
    producer = _Producer([], "partial", schedule)
    monkeypatch.setattr(neo, "_dlq_producer", lambda: producer)
    missing = [
        {"batch_id": batch, "correlation_id": SHARED_CORRELATION,
         "from": "synthetic-source", "rel": "USES", "to": "synthetic-absent"}
        for batch in ("batch-one", "batch-two")
    ]

    if success:
        neo.report_missing_endpoints(missing)
    else:
        with pytest.raises(RuntimeError, match="DLQ"):
            neo.report_missing_endpoints(missing)

    assert {json.loads(record.value)["batch_id"] for record in producer.records} == {
        "batch-one", "batch-two",
    }
    assert len(producer.records) == 2
    assert all(record.topic == DLQ and record.key == SHARED_CORRELATION.encode()
               for record in producer.records)
    assert producer.delivered == list(schedule)
    assert ("partial", "flush") in producer.trace


class _EndOfInput(Exception):
    pass


def _upsert(name, **ids):
    source_id = f"synthetic-private-source-{name}"
    return {
        **ids,
        "op": "upsert",
        "source": {"source_id": source_id, "uri": f"kb://{source_id}"},
        "relations": [{"from": source_id, "rel": "USES", "to": "synthetic-private-absent"}],
    }


@pytest.fixture
def run_worker(neo, monkeypatch, tmp_path):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    monkeypatch.setenv("BL_DELETE_FENCE", str(path))
    kafka_worker = sys.modules[neo.Worker.__module__]
    monkeypatch.setattr(kafka_worker, "kafka_tls", lambda: {})

    def run(bodies, *, partial=(), rejected=()):
        trace = []
        consumer = Mock(spec=["poll", "commit", "subscribe", "close"])
        messages = []
        for offset, body in enumerate(bodies, start=41):
            msg = Mock()
            msg.value.return_value = json.dumps(body).encode()
            msg.key.return_value = INPUT_KEY
            msg.error.return_value = None
            msg.topic.return_value = TOPIC
            msg.partition.return_value = 3
            msg.offset.return_value = offset
            messages.append(msg)
        consumer.poll.side_effect = [*messages, _EndOfInput()]

        def commit(*, offsets, asynchronous):
            assert asynchronous is False
            trace.append(("offset", [(tp.topic, tp.partition, tp.offset) for tp in offsets]))
            return offsets

        consumer.commit.side_effect = commit
        partial_dlq = _Producer(trace, "partial", partial)
        rejection_dlq = _Producer(trace, "rejection", rejected)
        monkeypatch.setattr(kafka_worker, "Consumer", lambda config: consumer)
        monkeypatch.setattr(kafka_worker, "Producer", lambda config: rejection_dlq)
        monkeypatch.setattr(neo, "_dlq_producer", lambda: partial_dlq)

        def execute_write(write):
            sources = []

            def query(cypher, **params):
                if cypher == neo._UPSERT_SOURCES:
                    sources.extend(row["id"] for row in params["rows"])
                elif cypher == neo._EXISTING_IDS:
                    present = sorted(set(sources).intersection(params["ids"]))
                    return SimpleNamespace(single=lambda: {"ids": present})
                else:
                    pytest.fail(f"Unexpected Neo4j query: {cypher}")

            missing = write(SimpleNamespace(run=query))
            trace.append(("neo4j-commit", tuple(sources)))
            return missing

        session = SimpleNamespace(execute_write=execute_write)
        driver = Mock(return_value=SimpleNamespace(session=lambda: nullcontext(session)))
        monkeypatch.setattr(neo, "driver", driver)
        monkeypatch.setattr(neo, "embedder", Mock(side_effect=AssertionError("Unexpected embedding")))

        prepare = Mock(wraps=neo.prepare_batch)
        worker = neo.Worker(
            name="neo4j", bootstrap_servers="synthetic.invalid:9092", group_id="synthetic",
            topics=[TOPIC], dlq_topic=DLQ, batch_size=len(bodies), max_retries=1,
            prepare_batch=prepare, process_batch=neo.process_batch,
        )
        apply = Mock(wraps=worker.fence.apply)
        monkeypatch.setattr(worker.fence, "apply", apply)
        initial = worker.fence.snapshot()
        error = None
        try:
            worker.run()
        except _EndOfInput:
            pass
        except Exception as exc:
            error = exc
        consumer.close.assert_called_once_with()
        return SimpleNamespace(trace=trace, consumer=consumer, partial=partial_dlq,
                               rejection=rejection_dlq, prepare=prepare, apply=apply,
                               driver=driver, initial=initial, path=path, error=error)

    return run


def test_worker_does_not_commit_offset_after_write_with_only_one_partial_dlq_ack(run_worker):
    bodies = [_upsert(batch, batch_id=batch) for batch in ("batch-one", "batch-two")]
    result = run_worker(bodies, partial=((0, None),))

    result.prepare.assert_called_once_with(bodies)
    result.apply.assert_called_once()
    result.driver.assert_called_once()
    assert result.trace[:3] == [
        ("neo4j-commit", tuple(body["source"]["source_id"] for body in bodies)),
        ("partial", "flush"), ("partial", "ack", 0),
    ]
    assert len(result.partial.records) == 2
    assert not result.rejection.records
    assert result.partial.delivered == [(0, None)]
    result.consumer.commit.assert_not_called()
    assert isinstance(result.error, RuntimeError) and "DLQ" in str(result.error)


@pytest.mark.parametrize("field", ["correlation_id", "batch_id"])
@pytest.mark.parametrize("bad_id", [735921467, {"nested": "synthetic-private-id"},
                                    ["synthetic-private-id"]], ids=["number", "object", "array"])
@pytest.mark.parametrize("outcome", ["success", "error", "no-callback"])
def test_kafka_rejects_non_string_ids_before_effect(run_worker, field, bad_id, outcome):
    body = _upsert("rejected", correlation_id=SHARED_CORRELATION, batch_id="synthetic-private-batch")
    body[field] = bad_id
    schedule = {"success": ((0, None),), "error": ((0, BROKER_ERROR),), "no-callback": ()}[outcome]
    result = run_worker([body], rejected=schedule)

    assert (result.prepare.call_count, result.apply.call_count, result.driver.call_count) == (0, 0, 0), (
        f"Malformed ID reached preparation/claim/Neo4j: {result.trace!r}, {result.error!r}"
    )
    assert Fence(result.path).snapshot() == result.initial
    assert not result.partial.records
    assert len(result.rejection.records) == 1
    record, = result.rejection.records
    assert record.topic == DLQ
    payload = json.loads(record.value)
    assert payload["failure"]["worker"] == "neo4j"
    assert not {"source", "relations", "raw"}.intersection(payload)
    assert all(payload.get(id_field) in (None, "") for id_field in ("correlation_id", "batch_id"))
    wire = repr((record.key, record.headers, record.value))
    assert "synthetic-private-" not in wire and "735921467" not in wire
    assert result.rejection.delivered == list(schedule)

    expected = [("rejection", "flush")]
    if outcome == "success":
        expected += [("rejection", "ack", 0), ("offset", [(TOPIC, 3, 42)])]
        assert result.error is None, result.error
    else:
        if outcome == "error":
            expected.append(("rejection", "error", 0))
        result.consumer.commit.assert_not_called()
        assert isinstance(result.error, RuntimeError) and "DLQ" in str(result.error)
    assert result.trace == expected


@pytest.mark.parametrize("ids", [
    pytest.param({"correlation_id": SHARED_CORRELATION, "batch_id": "batch-valid"}, id="strings"),
    pytest.param({}, id="absent"),
])
def test_kafka_accepts_valid_ids_and_commits_after_partial_dlq_ack(run_worker, ids):
    body = _upsert("valid", **ids)
    result = run_worker([body], partial=((0, None),))

    assert result.error is None, result.error
    result.prepare.assert_called_once_with([body])
    result.apply.assert_called_once()
    assert Fence(result.path).snapshot() != result.initial
    assert not result.rejection.records
    record, = result.partial.records
    assert record.topic == DLQ
    assert record.key == ids.get("correlation_id", "").encode()
    payload = json.loads(record.value)
    assert all(payload.get(field) == ids.get(field) for field in ("correlation_id", "batch_id"))
    assert result.trace == [
        ("neo4j-commit", (body["source"]["source_id"],)),
        ("partial", "flush"), ("partial", "ack", 0), ("offset", [(TOPIC, 3, 42)]),
    ]
