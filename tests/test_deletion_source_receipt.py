"""D22-05: ClickHouse must explicitly confirm a signed Source deletion."""

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from unittest.mock import Mock

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from common.deletion_fence import Fence
from common.destructive import permit_for, sign_event
from test_deletion_worker import KEY, TOPIC, TRUST_ENV, _Run


@pytest.mark.parametrize(
    "outcome, accepted",
    [
        pytest.param(None, False, id="implicit-none"),
        pytest.param("not_applicable", False, id="wrong-not-applicable"),
        pytest.param("applied", True, id="explicit-applied"),
    ],
)
def test_source_delete_needs_explicit_clickhouse_receipt(tmp_path, monkeypatch, outcome, accepted):
    registry = tmp_path / "fence.sqlite3"
    Fence.create(registry)
    peer = Fence(registry)
    peer.peer_timeout = 5
    key_pair = Ed25519PrivateKey.generate()
    public = tmp_path / "delete-public.pem"
    public.write_bytes(key_pair.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo))
    monkeypatch.setenv(TRUST_ENV, str(public))
    body = sign_event(
        {
            "op": "delete",
            "op_id": "synthetic-source-delete",
            "generation": peer.snapshot(),
            "source": {"source_id": KEY.decode("ascii")},
        },
        TOPIC, KEY, key_pair,
    )
    permit = permit_for(body, TOPIC, KEY)
    command_id = (permit["op_id"], permit["digest"])
    process_batch = Mock(return_value=outcome)

    def delivery(ctx, peer_timeout):
        run = _Run(ctx, "clickhouse", [body])
        run.worker.fence = Fence(registry)
        run.worker.fence.peer_timeout = peer_timeout
        run.worker.process_batch = process_batch
        return run

    def observe(run):
        assert run.consumer.polled == [0]
        assert run.consumer.closed
        run.assert_no_dlq()
        with closing(sqlite3.connect(f"{registry.as_uri()}?mode=ro", uri=True)) as db:
            assert db.execute(
                "SELECT partition_id, position FROM rendezvous WHERE op_id = ? AND digest = ?",
                command_id,
            ).fetchone() == (0, 0)
            receipt, = db.execute(
                "SELECT applied FROM deletion_operations WHERE op_id = ? AND digest = ?", command_id,
            ).fetchone()
        return receipt, [offset for offset, _ in run.consumer.commits]

    with monkeypatch.context() as ctx:
        first = delivery(ctx, peer_timeout=5)
        # Neo4j participates in the real rendezvous, but does not apply the
        # command, so the only possible receipt here is ClickHouse's bit 2.
        with ThreadPoolExecutor(max_workers=1) as pool:
            arrival = pool.submit(peer.await_peer, "neo4j", permit, 0, 0)
            first_error = first.run()
            arrival.result(timeout=6)
        process_batch.assert_called_once_with([body])
        first_observed = observe(first)

    with monkeypatch.context() as ctx:
        # Redelivery at the same position, using a fresh worker and Fence.
        replay = delivery(ctx, peer_timeout=0)
        replay_error = replay.run()
        replay_observed = observe(replay)
    process_batch.assert_called_once_with([body])

    expected = (2, [1]) if accepted else (0, [])
    assert (first_observed, replay_observed) == (expected, expected)
    assert (first_error is None, replay_error is None) == (accepted, accepted)
    if not accepted:
        with closing(sqlite3.connect(f"{registry.as_uri()}?mode=ro", uri=True)) as db:
            pending_op, claim = db.execute("SELECT pending_op, claim FROM fence_state").fetchone()
        assert pending_op == permit["op_id"] and claim  # Unknown effect stays claimed.
