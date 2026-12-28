"""ADR-08: explicit ClickHouse receipts for single destructive commands."""

import sqlite3
from contextlib import closing
from unittest.mock import Mock

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from common.deletion_fence import Fence
from common.destructive import permit_for, sign_event
from fence_helpers import meet
from test_batch_order import _load_worker
from test_deletion_worker import KEY, TOPIC, TRUST_ENV, _Run


def _unexpected_clickhouse_io(*args, **kwargs):
    pytest.fail("Unexpected ClickHouse or embedding request")


@pytest.fixture
def clickhouse(monkeypatch):
    worker = _load_worker("worker_clickhouse")
    for boundary in ("client", "_delete_transport", "embedder"):
        monkeypatch.setattr(worker, boundary, _unexpected_clickhouse_io)
    return worker


@pytest.mark.parametrize("kind", ["Entity", "Claim"])
def test_clickhouse_acknowledges_typed_node_delete_without_requests(clickhouse, monkeypatch, kind):
    monkeypatch.setattr(clickhouse, "_delete_source", _unexpected_clickhouse_io)
    event = {"op": "delete", "delete_kind": kind, "delete_ids": ["synthetic-node"]}

    assert clickhouse.process_batch([event]) == "not_applicable"


def test_clickhouse_acknowledges_source_delete_after_mutation(clickhouse, monkeypatch):
    delete = Mock(return_value=None)
    monkeypatch.setattr(clickhouse, "_delete_source", delete)
    event = {"op": "delete", "source": {"source_id": "synthetic-source"}}

    outcome = clickhouse.process_batch([event])

    delete.assert_called_once_with("synthetic-source")
    assert outcome == "applied"


def test_clickhouse_propagates_source_delete_failure(clickhouse, monkeypatch):
    failure = RuntimeError("synthetic mutation failure")
    delete = Mock(side_effect=failure)
    monkeypatch.setattr(clickhouse, "_delete_source", delete)
    event = {"op": "delete", "source": {"source_id": "synthetic-source"}}

    with pytest.raises(RuntimeError) as error:
        clickhouse.process_batch([event])

    assert error.value is failure
    delete.assert_called_once_with("synthetic-source")


@pytest.mark.parametrize(
    "target",
    [
        pytest.param({}, id="no-target"),
        pytest.param({"source": {}}, id="source-without-id"),
        pytest.param({"source": {"source_id": ""}}, id="empty-source-id"),
        pytest.param({"delete_ids": ["synthetic-node"]}, id="untyped-ids"),
        pytest.param({"delete_kind": "Entity"}, id="kind-without-ids"),
        pytest.param({"delete_kind": "Claim", "delete_ids": []}, id="empty-typed-ids"),
        pytest.param({"delete_kind": "Source", "delete_ids": ["synthetic-node"]}, id="unknown-node-kind"),
    ],
)
def test_clickhouse_does_not_acknowledge_unresolved_delete_target(clickhouse, monkeypatch, target):
    monkeypatch.setattr(clickhouse, "_delete_source", _unexpected_clickhouse_io)

    try:
        outcome = clickhouse.process_batch([{"op": "delete", **target}])
    except ValueError:
        pass  # An explicit rejection also prevents a success receipt.
    else:
        assert outcome not in ("not_applicable", "applied")


@pytest.mark.parametrize(
    "outcome, accepted",
    [
        pytest.param(None, False, id="implicit-none"),
        pytest.param("applied", False, id="wrong-applied"),
        pytest.param("not_applicable", True, id="explicit-not-applicable"),
    ],
)
def test_node_delete_needs_explicit_clickhouse_receipt(tmp_path, monkeypatch, outcome, accepted):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    peer = Fence(path)
    key_pair = Ed25519PrivateKey.generate()
    public = tmp_path / "delete-public.pem"
    public.write_bytes(key_pair.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo))
    monkeypatch.setenv(TRUST_ENV, str(public))
    body = sign_event(
        {
            "op": "delete",
            "op_id": "synthetic-node-delete",
            "generation": peer.snapshot(),
            "delete_kind": "Entity",
            "delete_ids": [KEY.decode("ascii")],
        },
        TOPIC, KEY, key_pair,
    )
    permit = permit_for(body, TOPIC, KEY)
    run = _Run(monkeypatch, "clickhouse", [body])
    run.worker.fence = Fence(path)
    # Start with Neo4j's durable receipt, as if it finished first. ClickHouse
    # must pass real signature verification and use the same persistent Fence.
    message = run.consumer.messages[0]
    meet(peer, run.worker.fence, "neo4j", permit, (message.partition(), message.offset()))
    assert peer.apply("neo4j", permit, lambda: "applied") is True
    run.worker.fence.peer_timeout = 0
    callback = Mock(return_value=outcome)
    run.worker.process_batch = callback

    try:
        error = run.run()
    except ValueError as exc:
        error = exc  # Outcome validation may reject the callback result.

    callback.assert_called_once_with([body])
    assert run.consumer.closed
    run.assert_no_dlq()
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as db:
        receipt, = db.execute(
            "SELECT applied FROM deletion_operations WHERE op_id = ? AND digest = ?",
            (permit["op_id"], permit["digest"]),
        ).fetchone()
    offsets = [offset for offset, _ in run.consumer.commits]
    # Bit 1 is the existing Neo4j receipt; bit 2 is ClickHouse's receipt.
    assert (receipt, offsets) == ((3, [1]) if accepted else (1, [])), error
    if accepted:
        assert error is None
