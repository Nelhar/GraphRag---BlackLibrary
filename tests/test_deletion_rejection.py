"""Отказ от команды удаления в Worker.run с настоящим SQLite-барьером."""

import json

import pytest
from confluent_kafka import KafkaError
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from common.deletion_fence import Fence
from common.destructive import SIGNATURE_FIELD, sign_event
from test_deletion_worker import KEY, PROJECTIONS, TOPIC, TRUST_ENV, _Run, stream  # noqa: F401


pytestmark = pytest.mark.parametrize("projection", PROJECTIONS)


@pytest.fixture
def registry(tmp_path):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    return path


@pytest.fixture
def signed_delete(monkeypatch, stream):
    (_, template, _), public_pem = stream
    private = Ed25519PrivateKey.generate()
    public_pem.write_bytes(private.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo))
    monkeypatch.setenv(TRUST_ENV, str(public_pem))

    def command(generation):
        return sign_event(
            {
                **template,
                "generation": generation,
                "batch_id": "synthetic-delete-batch",
                "correlation_id": "synthetic-delete-correlation",
            },
            TOPIC, KEY, private,
        )

    return command


@pytest.fixture
def tampered_delete(registry, signed_delete):
    signed = signed_delete(Fence(registry).snapshot())
    # Меняем вложенную цель после подписи, оставляя форму команды допустимой.
    return {**signed, "source": {"source_id": "synthetic-tampered-source"}}


def _worker(monkeypatch, projection, registry, *bodies):
    run = _Run(monkeypatch, projection, bodies)
    run.worker.fence = Fence(registry)
    return run


def _ack_on_flush(run, error=None):
    prior_to_callback = []
    run.producer.produce.side_effect = None  # Постановка в очередь ещё не доставила запись.

    def flush(*args, **kwargs):
        for record in run.producer.produce.call_args_list[len(prior_to_callback):]:
            prior_to_callback.append((tuple(run.consumer.commits), tuple(run.completed)))
            record.kwargs["callback"](error, None)
        return 0

    run.producer.flush.side_effect = flush
    return prior_to_callback


def _assert_anonymous(record, run, command):
    assert record.args[0] == run.worker.dlq_topic
    dlq = json.loads(record.kwargs["value"])
    assert isinstance(dlq, dict)
    wire = json.dumps(dlq, ensure_ascii=False) + repr((record.kwargs.get("key"), record.kwargs.get("headers")))
    for private in (
        KEY.decode(), command["source"]["source_id"], command["op_id"], command["generation"],
        command["batch_id"], command["correlation_id"], command[SIGNATURE_FIELD],
    ):
        assert private not in wire


def _assert_skipped(run, command, command_offset, prior_to_callback, error, *expected_batches):
    attempted = tuple(item for ids, _ in run.attempts for item in ids)
    assert command["batch_id"] not in attempted
    assert run.producer.produce.call_count == 1, f"Команда не получила единственную DLQ: {error!r}"
    _assert_anonymous(run.producer.produce.call_args, run, command)
    assert len(prior_to_callback) == 1, "Нет подтверждения доставки DLQ"
    commits, completed = prior_to_callback[0]
    assert all(position <= command_offset for position, _ in commits)
    assert completed == expected_batches[:-1]  # Следующий upsert ещё не исполнялся.
    assert error is None, error
    assert tuple(run.completed) == expected_batches
    assert attempted == expected_batches
    assert run.consumer.commits and run.consumer.commits[-1] == (command_offset + 2, expected_batches)
    assert run.consumer.closed


def test_tampered_delete_is_quarantined_then_next_upsert_is_applied(
    monkeypatch, stream, projection, registry, tampered_delete,
):
    (_, _, after), _ = stream
    run = _worker(monkeypatch, projection, registry, tampered_delete, after)
    prior_to_callback = _ack_on_flush(run)

    error = run.run()

    _assert_skipped(run, tampered_delete, 0, prior_to_callback, error, "after")


def test_rejected_dlq_delivery_does_not_commit_past_tampered_delete(
    monkeypatch, stream, projection, registry, tampered_delete,
):
    (before, _, after), _ = stream
    run = _worker(monkeypatch, projection, registry, before, tampered_delete, after)
    prior_to_callback = _ack_on_flush(run, KafkaError(KafkaError._TRANSPORT))

    error = run.run()

    assert run.consumer.polled == [0, 1]
    assert all(position <= 1 for position, _ in run.consumer.commits)
    assert all(ids == ("before",) for ids, _ in run.attempts)
    assert run.consumer.closed
    assert prior_to_callback, f"DLQ не дошла до отказа доставки: {error!r}"
    assert error is not None
    for record in run.producer.produce.call_args_list:
        _assert_anonymous(record, run, tampered_delete)


def test_delete_made_stale_before_first_claim_is_quarantined(
    monkeypatch, stream, projection, registry, signed_delete,
):
    (before, _, after), _ = stream
    command = signed_delete(Fence(registry).snapshot())
    # При обработке команды Worker сначала проводит накопленный upsert. Он
    # меняет поколение этого же SQLite до первого захвата удаления.
    run = _worker(monkeypatch, projection, registry, before, command, after)
    prior_to_callback = _ack_on_flush(run)

    error = run.run()

    assert run.completed[:1] == ["before"]
    assert Fence(registry).snapshot() != command["generation"]
    _assert_skipped(run, command, 1, prior_to_callback, error, "before", "after")


def _assert_stopped_without_commit(run, error):
    assert error is not None
    assert run.consumer.polled == [0]
    assert run.attempts == []
    assert run.consumer.commits == []
    assert run.consumer.closed
    run.assert_no_dlq()


def test_valid_signature_on_foreign_generation_stops_without_dlq(
    monkeypatch, stream, projection, tmp_path, registry, signed_delete,
):
    (_, _, after), _ = stream
    foreign = tmp_path / "foreign.sqlite3"
    Fence.create(foreign)
    command = signed_delete(Fence(foreign).snapshot())
    # Чужое поколение подписано правильным ключом, но его счётчик меньше локального.
    assert Fence(registry).apply(projection, None, lambda: None) is True
    run = _worker(monkeypatch, projection, registry, command, after)

    error = run.run()

    _assert_stopped_without_commit(run, error)


def test_missing_trust_file_stops_without_dlq(monkeypatch, stream, projection, registry, signed_delete):
    (_, _, after), public_pem = stream
    command = signed_delete(Fence(registry).snapshot())
    public_pem.unlink()  # Путь задан, но файл доверия недоступен.
    run = _worker(monkeypatch, projection, registry, command, after)

    error = run.run()

    _assert_stopped_without_commit(run, error)
