"""Интеграция подписанного барьера с Worker.run без брокера и БД."""

import json
from collections import deque
from dataclasses import dataclass
from unittest.mock import Mock

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from common.destructive import sign_event
from workers import kafka_worker


TOPIC = "graphrag.ingest.v1"
KEY = b"synthetic-source"
TRUST_ENV = "BL_DELETE_PUBLIC_KEY_FILE"
PROJECTIONS = ("neo4j", "clickhouse")
DELETE_OFFSET = 1


@dataclass(frozen=True)
class _Message:
    raw: bytes
    position: int

    def value(self):
        return self.raw

    def offset(self):
        return self.position

    def topic(self):
        return TOPIC

    def partition(self):
        return 0

    def key(self):
        return KEY

    def error(self):
        return None


class _EndOfInput(BaseException):
    """Остановить бесконечный цикл только после таймаута последнего батча."""


class _Consumer:
    def __init__(self, bodies, completed):
        self.messages = deque(
            _Message(json.dumps(body, ensure_ascii=False).encode("utf-8"), offset)
            for offset, body in enumerate(bodies)
        )
        self.polled = []
        self.commits = []
        self.completed = completed
        self.now = 0.0
        self.closed = False

    def poll(self, timeout):
        if self.messages:
            msg = self.messages.popleft()
            self.polled.append(msg.offset())
            return msg
        if self.now == 0.0:
            self.now = 10.0
            return None
        raise _EndOfInput

    def commit(self, message=None, offsets=None, asynchronous=True):
        # Kafka фиксирует позицию следующей записи, а без аргументов — после poll.
        if offsets is not None:
            positions = [item.offset for item in offsets]
        else:
            positions = [message.offset() + 1 if message is not None else len(self.polled)]
        self.commits.extend((position, tuple(self.completed)) for position in positions)

    def close(self):
        self.closed = True


class _Fence:
    def __init__(self):
        self.calls = []
        self.active = None

    def await_peer(self, projection, permit, partition, position):
        # Unit scenario: both workers already flushed through the same offset.
        assert projection in PROJECTIONS and (partition, position) == (0, DELETE_OFFSET)
        assert permit['op_id'] == 'synthetic-delete-op'

    def apply(self, projection, permit, effect):
        self.active = (projection, None if permit is None else dict(permit))
        self.calls.append(self.active)
        try:
            effect()
        finally:
            self.active = None
        return True


@pytest.fixture
def stream(tmp_path, monkeypatch):
    monkeypatch.delenv(TRUST_ENV, raising=False)
    source = {"source_id": KEY.decode("ascii")}
    private_key = Ed25519PrivateKey.generate()
    public_pem = tmp_path / "delete-public.pem"
    public_pem.write_bytes(
        private_key.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo)
    )
    delete = sign_event(
        {
            "op": "delete",
            "source": source,
            "batch_id": "delete",
            "op_id": "synthetic-delete-op",
            "generation": "3e217c7641b64b36a2ac5df18a2307cf",
        },
        TOPIC, KEY, private_key,
    )
    before = {"op": "upsert", "source": source, "batch_id": "before", "chunks": [{"text": "Старое"}]}
    after = {"op": "upsert", "source": source, "batch_id": "after", "chunks": [{"text": "Новое"}]}
    return (before, delete, after), public_pem


class _Run:
    def __init__(self, monkeypatch, name, bodies, *, fail_delete=False):
        self.attempts = []
        self.completed = []
        self.consumer = _Consumer(bodies, self.completed)
        self.producer = Mock(spec=["produce", "flush"])
        self.producer.produce.side_effect = lambda *args, **kwargs: kwargs["callback"](None, None)
        self.producer.flush.return_value = 0
        self.fence = _Fence()
        clock = Mock(wraps=kafka_worker.time)
        clock.monotonic.side_effect = lambda: self.consumer.now
        clock.sleep.return_value = None
        monkeypatch.setattr(kafka_worker, "time", clock)
        self.sleep = clock.sleep

        def process_batch(batch):
            ids = tuple(body["batch_id"] for body in batch)
            self.attempts.append((ids, self.fence.active))
            if fail_delete and "delete" in ids:
                raise RuntimeError("синтетический сбой при удалении")
            self.completed.extend(ids)
            if name == "clickhouse" and ids == ("delete",):
                return "applied"

        self.worker = kafka_worker.Worker.__new__(kafka_worker.Worker)
        self.worker.name = name
        self.worker.consumer = self.consumer
        self.worker.producer = self.producer
        self.worker.fence = self.fence if name in PROJECTIONS else None
        self.worker.process_batch = process_batch
        self.worker.dlq_topic = "synthetic.dlq"
        # Батч не заполнится сам; последнюю запись сбрасывает таймаут.
        self.worker.batch_size = 64
        self.worker.batch_timeout_s = 5.0
        self.worker.max_retries = 3

    def run(self):
        # _parse и вся логика Worker.run остаются настоящими.
        try:
            self.worker.run()
        except _EndOfInput:
            pass
        except RuntimeError as exc:
            return exc  # Аварийный выход допустим для сценариев fail-closed.
        return None

    def assert_no_dlq(self):
        self.producer.produce.assert_not_called()

    def assert_fenced_batches(self, projection, delete_body, batch_ids):
        assert [ids for ids, _ in self.attempts] == [(item,) for item in batch_ids]
        assert [guard for _, guard in self.attempts] == self.fence.calls
        assert [name for name, _ in self.fence.calls] == [projection] * len(batch_ids)
        for item, (_, permit) in zip(batch_ids, self.fence.calls, strict=True):
            if item != "delete":
                assert permit is None
            else:
                assert permit is not None
                assert set(permit) == {"op_id", "generation", "digest"}
                assert permit["op_id"] == delete_body["op_id"]
                assert permit["generation"] == delete_body["generation"]
                assert isinstance(permit["digest"], str)
                assert len(permit["digest"]) == 64
                assert set(permit["digest"]) <= set("0123456789abcdef")


@pytest.mark.parametrize("projection", PROJECTIONS)
def test_signed_delete_is_a_fenced_barrier_between_writes(monkeypatch, stream, projection):
    bodies, public_pem = stream
    monkeypatch.setenv(TRUST_ENV, str(public_pem))
    run = _Run(monkeypatch, projection, bodies)

    error = run.run()

    assert error is None, error
    run.assert_fenced_batches(projection, bodies[DELETE_OFFSET], ("before", "delete", "after"))
    assert run.completed == ["before", "delete", "after"]
    assert run.consumer.commits and run.consumer.commits[-1][0] == len(bodies)
    for next_offset, completed in run.consumer.commits:
        assert completed[:next_offset] == tuple(run.completed[:next_offset])
    assert run.consumer.closed
    run.assert_no_dlq()


@pytest.mark.parametrize("projection", PROJECTIONS)
def test_delete_failure_stops_without_retry_dlq_or_offset_advance(monkeypatch, stream, projection):
    bodies, public_pem = stream
    monkeypatch.setenv(TRUST_ENV, str(public_pem))
    run = _Run(monkeypatch, projection, bodies, fail_delete=True)

    error = run.run()

    assert any("delete" in ids for ids, _ in run.attempts), f"удаление не дошло до эффекта: {error}"
    run.assert_fenced_batches(projection, bodies[DELETE_OFFSET], ("before", "delete"))
    assert run.completed == ["before"]
    run.sleep.assert_not_called()
    run.assert_no_dlq()
    assert run.consumer.polled == [0, DELETE_OFFSET]
    assert all(next_offset <= DELETE_OFFSET for next_offset, _ in run.consumer.commits)
    assert run.consumer.closed


@pytest.mark.parametrize("projection", PROJECTIONS)
def test_missing_delete_public_key_stops_before_delete(monkeypatch, stream, projection):
    bodies, _ = stream
    run = _Run(monkeypatch, projection, bodies)

    run.run()

    assert run.consumer.polled == [0, DELETE_OFFSET]
    assert all(ids == ("before",) for ids, _ in run.attempts)
    assert all(permit is None for _, permit in run.fence.calls)
    run.assert_no_dlq()
    assert all(next_offset <= DELETE_OFFSET for next_offset, _ in run.consumer.commits)
    assert run.consumer.closed


def test_enrich_skips_signed_delete_without_a_delete_key(monkeypatch, stream):
    bodies, _ = stream  # Ни закрытый ключ, ни путь к публичному не передаём enrich.
    run = _Run(monkeypatch, "enrich", bodies)

    error = run.run()

    assert error is None, error
    assert [item for ids, _ in run.attempts for item in ids] == ["before", "after"]
    run.assert_no_dlq()
    assert run.consumer.closed
