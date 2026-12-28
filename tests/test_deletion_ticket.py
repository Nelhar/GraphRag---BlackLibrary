"""D22-04: every destructive apply must have a ticket to a durable meeting."""

from contextlib import closing
import sqlite3

import pytest

from common.deletion_fence import Fence, StaleBeforeClaim
from fence_helpers import POSITION, apply_delivery, meet


@pytest.fixture
def delivery(tmp_path):
    path = tmp_path / "ticket.sqlite3"
    Fence.create(path)
    first, second = Fence(path), Fence(path)
    first.peer_timeout = second.peer_timeout = 5
    permit = {"op_id": "ticket-delete", "generation": first.snapshot(), "digest": "a" * 64}
    return path, first, second, permit


def _rows(path, *queries):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return tuple(db.execute(query).fetchall() for query in queries)


def _registry(path):
    return _rows(
        path,
        "SELECT * FROM fence_state",
        "SELECT * FROM deletion_operations ORDER BY op_id",
        "SELECT * FROM rendezvous ORDER BY op_id",
        "SELECT * FROM arrivals ORDER BY op_id, digest, partition_id, position, projection",
    )


def _assert_refused(path, effects, attempt):
    before, calls = _registry(path), effects.copy()
    error = None
    try:
        result = attempt()
    except RuntimeError as exc:
        error, result = exc, None
    assert effects == calls, f"unexpected projection effect (returned {result!r}, error: {error!r})"
    assert _registry(path) == before
    assert error is not None, f"admission should have failed, returned {result!r}"
    assert not isinstance(error, StaleBeforeClaim), "a missing ticket or meeting is not a stale delivery"


@pytest.mark.parametrize("existing_meeting", [False, True], ids=["no-meeting", "other-fence-ticket"])
def test_direct_apply_without_await_has_no_effect(delivery, existing_meeting):
    path, first, second, permit = delivery
    caller = first
    if existing_meeting:
        meet(first, second, "neo4j", permit)
        caller = Fence(path)  # Durable proof is not a ticket for this instance.
    effects = []
    _assert_refused(path, effects, lambda: caller.apply("neo4j", permit, lambda: effects.append("neo4j")))
    if existing_meeting:
        assert first.apply("neo4j", permit, lambda: effects.append("neo4j")) is True
        assert effects == ["neo4j"]


@pytest.mark.parametrize("phase", ["await_peer", "apply"])
def test_missing_rendezvous_stops_continuation_after_first_effect(delivery, phase):
    path, first, second, permit = delivery
    effects = []
    meet(first, second, "neo4j", permit)
    assert first.apply("neo4j", permit, lambda: effects.append("neo4j")) is True
    assert effects == ["neo4j"]
    assert _rows(path, "SELECT op_id, applied FROM deletion_operations") == ([(permit["op_id"], 1)],)

    if phase == "apply":
        # Obtain the real continuation ticket *before* losing the evidence.
        second.await_peer("clickhouse", permit, *POSITION)
    with closing(sqlite3.connect(path)) as db, db:
        deleted = db.execute("DELETE FROM rendezvous WHERE op_id = ?", (permit["op_id"],))
        assert deleted.rowcount == 1

    if phase == "await_peer":
        _assert_refused(path, effects, lambda: second.await_peer("clickhouse", permit, *POSITION))
    else:
        _assert_refused(
            path, effects, lambda: second.apply("clickhouse", permit, lambda: effects.append("clickhouse")),
        )


def test_replaced_nonce_pair_invalidates_ticket_before_first_claim(delivery):
    path, first, second, permit = delivery
    effects = []
    meet(first, second, "neo4j", permit)
    before, = _rows(path, "SELECT * FROM rendezvous")

    # A fresh pair of actual waiters replaces both nonces at the same position.
    replacement = Fence(path)
    replacement.peer_timeout = 5
    meet(replacement, second, "neo4j", permit)
    after, operations = _rows(path, "SELECT * FROM rendezvous", "SELECT * FROM deletion_operations")
    old, = before
    new, = after
    assert old[:5] == new[:5]
    assert old[-2] != new[-2] and old[-1] != new[-1]
    assert operations == []

    _assert_refused(path, effects, lambda: first.apply("neo4j", permit, lambda: effects.append("old ticket")))
    assert replacement.apply("neo4j", permit, lambda: effects.append("new ticket")) is True
    assert effects == ["new ticket"]


def test_live_meeting_allows_both_effects_and_fresh_ticket_allows_exact_replay(delivery):
    path, first, second, permit = delivery
    effects = []
    meet(first, second, "neo4j", permit)
    assert first.apply("neo4j", permit, lambda: effects.append("neo4j")) is True
    assert apply_delivery(second, "clickhouse", permit, lambda: effects.append("clickhouse")) is True
    assert apply_delivery(first, "neo4j", permit, lambda: effects.append("replay")) is False
    assert effects == ["neo4j", "clickhouse"]
    assert _rows(path, "SELECT op_id, applied FROM deletion_operations") == ([(permit["op_id"], 3)],)
