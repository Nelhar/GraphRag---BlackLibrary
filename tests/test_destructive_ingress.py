"""Synthetic checks for the Kafka destructive-event trust boundary."""
import json
from copy import deepcopy
from dataclasses import dataclass

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from workers.kafka_worker import Event, _parse


TOPIC = "graphrag.ingest.v1"
KEY = b"synthetic-source"


@dataclass(frozen=True)
class FakeKafkaMessage:
    raw: bytes
    message_topic: str
    message_key: bytes

    def value(self) -> bytes:
        return self.raw

    def topic(self) -> str:
        return self.message_topic

    def key(self) -> bytes:
        return self.message_key


@pytest.fixture
def kafka_message():
    def make(body: dict, *, topic: str = TOPIC, key: bytes = KEY) -> FakeKafkaMessage:
        return FakeKafkaMessage(json.dumps(body, ensure_ascii=False).encode("utf-8"), topic, key)

    return make


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param({"op": "delete", "source": {"source_id": "synthetic-source"}}, id="delete"),
        pytest.param(
            {"op": "upsert", "delete_relations": [{"from": "a", "rel": "USES", "to": "b"}]},
            id="upsert-delete-relations",
        ),
    ],
)
def test_parse_rejects_unsigned_destructive_event_even_with_claimed_admin(kafka_message, operation):
    parsed = _parse(kafka_message({**operation, "scope": "admin"}))

    assert isinstance(parsed, tuple), f"unsigned destructive payload reached Event: {parsed!r}"
    event, reason = parsed
    assert event is None
    assert isinstance(reason, str) and reason


def test_parse_accepts_ordinary_unsigned_upsert(kafka_message):
    body = {"op": "upsert", "relations": [{"from": "a", "rel": "USES", "to": "b"}]}
    msg = kafka_message(body)

    parsed = _parse(msg)

    assert isinstance(parsed, Event)
    assert (parsed.raw, parsed.key, parsed.body) == (msg.value(), msg.key(), body)


@pytest.fixture
def destructive():
    # The ingress RED must remain runnable before the signing API exists.
    import common.destructive as api

    return api


@pytest.fixture
def ed25519_keys():
    private_key = Ed25519PrivateKey.generate()
    return private_key, private_key.public_key()


@pytest.fixture
def destructive_body():
    return {
        "op": "upsert",
        "scope": "admin",
        "correlation_id": "synthetic-correlation",
        "relations": [{"from": "a", "rel": "USES", "to": "c"}],
        "delete_relations": [{"from": "a", "rel": "USES", "to": "b"}],
        "synthetic_metadata": {"label": "пример", "flags": [True, None]},
    }


@pytest.fixture
def signed_body(destructive, destructive_body, ed25519_keys):
    private_key, _ = ed25519_keys
    return destructive.sign_event(destructive_body, TOPIC, KEY, private_key)


def test_sign_event_returns_new_dict_without_mutating_original(
    destructive, destructive_body, ed25519_keys,
):
    private_key, _ = ed25519_keys
    original = deepcopy(destructive_body)

    signed = destructive.sign_event(destructive_body, TOPIC, KEY, private_key)

    assert isinstance(signed, dict)
    assert signed is not destructive_body
    assert destructive_body == original
    assert {field: signed[field] for field in original} == original
    assert signed != original


def test_verify_event_accepts_signed_payload_after_kafka_round_trip(
    destructive, signed_body, ed25519_keys, kafka_message,
):
    _, public_key = ed25519_keys
    msg = kafka_message(signed_body)

    assert destructive.verify_event(json.loads(msg.value()), msg.topic(), msg.key(), public_key) is None


@pytest.mark.parametrize(
    ("path", "replacement"),
    [
        pytest.param(("op",), "delete", id="operation"),
        pytest.param(("scope",), "write", id="scope"),
        pytest.param(("correlation_id",), "other-correlation", id="correlation-id"),
        pytest.param(("delete_relations", 0, "to"), "d", id="nested-delete-relations"),
        pytest.param(("relations", 0, "to"), "d", id="nested-ordinary-relations"),
        pytest.param(("synthetic_metadata", "flags", 1), False, id="nested-extra-metadata"),
        pytest.param(("added_after_signing",), "new", id="added-payload-field"),
    ],
)
def test_verify_event_rejects_changes_anywhere_in_payload(
    destructive, signed_body, ed25519_keys, path, replacement,
):
    _, public_key = ed25519_keys
    modified = deepcopy(signed_body)
    target = modified
    for part in path[:-1]:
        target = target[part]
    target[path[-1]] = replacement

    with pytest.raises(ValueError):
        destructive.verify_event(modified, TOPIC, KEY, public_key)


@pytest.mark.parametrize(
    ("topic", "key"),
    [
        pytest.param("graphrag.other.v1", KEY, id="wrong-topic"),
        pytest.param(TOPIC, b"other-source", id="wrong-kafka-key"),
    ],
)
def test_verify_event_rejects_changed_kafka_envelope(
    destructive, signed_body, ed25519_keys, topic, key,
):
    _, public_key = ed25519_keys

    with pytest.raises(ValueError):
        destructive.verify_event(signed_body, topic, key, public_key)


def test_verify_event_rejects_wrong_public_key(destructive, signed_body):
    wrong_key = Ed25519PrivateKey.generate().public_key()

    with pytest.raises(ValueError):
        destructive.verify_event(signed_body, TOPIC, KEY, wrong_key)


def test_verify_event_rejects_signed_payload_without_trusted_public_key(destructive, signed_body):
    with pytest.raises(ValueError):
        destructive.verify_event(signed_body, TOPIC, KEY, None)


def test_verify_event_rejects_unsigned_payload(destructive, destructive_body, ed25519_keys):
    _, public_key = ed25519_keys

    with pytest.raises(ValueError):
        destructive.verify_event(destructive_body, TOPIC, KEY, public_key)
