"""Contention contracts on a real, temporary SQLite fence."""

from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import closing
import sqlite3
from threading import Barrier, Event

import pytest

from common.deletion_fence import Fence, StaleBeforeClaim
from fence_helpers import POSITION


@pytest.fixture
def fence_path(tmp_path):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    return path


def _contending_write(pool, fence, effect):
    starting = Event()

    def write():
        starting.set()
        return fence.apply("clickhouse", None, effect)

    result = pool.submit(write)
    assert starting.wait(5), "competing writer never started"
    return result


def test_ordinary_write_waits_for_active_write(fence_path):
    owner, contender = Fence(fence_path), Fence(fence_path)
    contender.claim_timeout = 1.5
    entered, release = Event(), Event()
    effects = []

    def first_effect():
        effects.append("first entered")
        entered.set()
        assert release.wait(5), "test did not release first effect"
        effects.append("first finished")

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(owner.apply, "neo4j", None, first_effect)
        try:
            assert entered.wait(5), "first writer did not reach its effect"
            second = _contending_write(pool, contender, lambda: effects.append("second"))
            finished_while_held, _ = wait([second], timeout=0.15)
        finally:
            release.set()
        assert first.result(timeout=5) is True
        assert second.result(timeout=5) is True

    assert not finished_while_held
    assert effects == ["first entered", "first finished", "second"]


def test_ordinary_write_waits_for_short_sqlite_transaction(fence_path):
    contender = Fence(fence_path)
    contender.claim_timeout = 1.5
    effects = []

    with ThreadPoolExecutor(max_workers=1) as pool:
        with closing(sqlite3.connect(fence_path)) as locker, locker:
            locker.execute("BEGIN IMMEDIATE")
            write = _contending_write(pool, contender, lambda: effects.append("write"))
            finished_while_locked, _ = wait([write], timeout=0.15)
            effects_while_locked = effects.copy()
        assert write.result(timeout=5) is True

    assert not finished_while_locked
    assert effects_while_locked == []
    assert effects == ["write"]


def _permit(snapshot, op_id, digest):
    return {"op_id": op_id, "generation": snapshot, "digest": digest}


def _stored_claim(path):
    with closing(sqlite3.connect(path)) as db:
        return db.execute(
            "SELECT generation, pending_op, claim FROM fence_state WHERE singleton = 1"
        ).fetchone()


def test_claim_timeout_does_not_repeat_or_release_unknown_delete(fence_path):
    owner, peer = Fence(fence_path), Fence(fence_path)
    owner.peer_timeout = peer.peer_timeout = 5
    peer.claim_timeout = 0.15
    permit = _permit(owner.snapshot(), "unknown-delete", "a" * 64)
    effects = []
    ready, retry_peer = Event(), Event()
    active_claim = "Действие уже захвачено или его исход неизвестен"

    def unknown_effect():
        effects.append("possibly applied")
        raise RuntimeError("synthetic loss of the effect result")

    def unexpected_effect():
        effects.append("unexpected effect")

    def peer_with_ticket():
        peer.await_peer("clickhouse", permit, *POSITION)
        ready.set()
        assert retry_peer.wait(5), "test did not release the second projection"
        with pytest.raises(RuntimeError, match=active_claim):
            peer.apply("clickhouse", permit, unexpected_effect)

    with ThreadPoolExecutor(max_workers=1) as pool:
        second = pool.submit(peer_with_ticket)
        try:
            owner.await_peer("neo4j", permit, *POSITION)
            assert ready.wait(5), "peer did not obtain its ticket"
            with pytest.raises(RuntimeError, match="synthetic loss of the effect result"):
                owner.apply("neo4j", permit, unknown_effect)
            original_claim = _stored_claim(fence_path)
            assert original_claim[1] == permit["op_id"] and original_claim[2]
        finally:
            retry_peer.set()
        second.result(timeout=5)
    assert _stored_claim(fence_path) == original_claim

    # The first projection cannot reacquire a ticket through an unknown claim.
    for projection, retry in [("neo4j", permit), ("clickhouse", None)]:
        contender = Fence(fence_path)
        contender.claim_timeout = 0.15
        with pytest.raises(RuntimeError, match=active_claim if retry is None else None):
            contender.apply(projection, retry, unexpected_effect)
        assert _stored_claim(fence_path) == original_claim

    assert effects == ["possibly applied"]
    with pytest.raises(RuntimeError):
        Fence(fence_path).snapshot()


def test_crossed_partition_heads_become_stale_before_either_claim(fence_path):
    neo4j, clickhouse = Fence(fence_path), Fence(fence_path)
    neo4j.peer_timeout = clickhouse.peer_timeout = 1.5
    snapshot = neo4j.snapshot()
    first = (_permit(snapshot, "delete-first", "a" * 64), 0, 7)
    second = (_permit(snapshot, "delete-second", "b" * 64), 1, 11)
    start = Barrier(2, timeout=5)
    deletes = []

    def consume(fence, projection, order):
        start.wait()
        outcomes = []
        for permit, partition, position in order:
            try:
                fence.await_peer(projection, permit, partition, position)
            except StaleBeforeClaim as exc:
                outcomes.append(exc)
                continue  # like the worker, advance only on rejection before claim
            except RuntimeError as exc:
                outcomes.append(exc)
                break
            fence.apply(projection, permit, lambda: deletes.append((projection, permit["op_id"])))
            outcomes.append("delete admitted")
        return outcomes

    with ThreadPoolExecutor(max_workers=2) as pool:
        neo_result = pool.submit(consume, neo4j, "neo4j", (first, second))
        ch_result = pool.submit(consume, clickhouse, "clickhouse", (second, first))
        outcomes = {"neo4j": neo_result.result(timeout=5), "clickhouse": ch_result.result(timeout=5)}

    assert deletes == []
    with closing(sqlite3.connect(fence_path)) as db:
        assert db.execute("SELECT op_id FROM deletion_operations").fetchall() == []
    assert all(
        len(results) == 2 and all(isinstance(exc, StaleBeforeClaim) for exc in results)
        for results in outcomes.values()
    ), outcomes
    fresh = Fence(fence_path)
    assert fresh.snapshot() != snapshot  # invalidated before any recovery write
    writes = []
    assert fresh.apply("neo4j", None, lambda: writes.append("ordinary write")) is True
    assert writes == ["ordinary write"]
