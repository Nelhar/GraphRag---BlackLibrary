"""D22-01b: a live but expired waiter must not authorize the first effect."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import sqlite3
from threading import Event, local
from types import SimpleNamespace

import pytest

from common import deletion_fence
from common.deletion_fence import Fence


RECORD = (2, 17)  # partition, offset
ORDERS = [("neo4j", "clickhouse"), ("clickhouse", "neo4j")]
WAIT = 10  # Real time is used only as a watchdog for the test harness.


class _PollGate:
    def __init__(self):
        self.entered = Event()
        self.resume = Event()

    def pause(self):
        self.entered.set()
        assert self.resume.wait(WAIT), "test did not release a parked poll"


def _read(path, sql, args):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=WAIT)) as db:
        return db.execute(sql, args).fetchall()


def _arrivals(path, permit):
    return _read(
        path,
        "SELECT nonce, seen_peer FROM arrivals WHERE op_id=? AND digest=? AND partition_id=? AND position=?",
        (permit["op_id"], permit["digest"], *RECORD),
    )


@pytest.mark.parametrize("first,second", ORDERS)
@pytest.mark.parametrize(
    "check_at", [
        pytest.param(9, id="before-peer-deadline-control"),
        pytest.param(10, id="at-peer-deadline"),
        pytest.param(11, id="after-peer-deadline"),
    ],
)
def test_only_an_unexpired_peer_can_authorize_first_effect(tmp_path, monkeypatch, first, second, check_at):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    a, b = Fence(path), Fence(path)
    permit = {"op_id": "synthetic-delete", "generation": a.snapshot(), "digest": "a" * 64}
    a.peer_timeout, b.peer_timeout = 20, 9  # A starts at t=0; B starts at t=1.
    a_deadline, b_deadline = 20, 10
    now = 0
    polls = local()
    a_wait, b_wait, a_recheck = _PollGate(), _PollGate(), _PollGate()
    effects = []

    def sleep(_delay):
        gate = next(polls.gates, None)
        assert gate is not None, "unexpected extra poll at the controlled time"
        gate.pause()

    # Replace only the Fence module's clock binding, not the stdlib clock.
    monkeypatch.setattr(deletion_fence, "time", SimpleNamespace(monotonic=lambda: now, sleep=sleep))

    def consume(fence, projection, *gates):
        polls.gates = iter(gates)
        try:
            fence.await_peer(projection, permit, *RECORD)
        except RuntimeError as exc:
            return exc  # An apply failure is not an await refusal; let it propagate.
        return fence.apply(projection, permit, lambda: effects.append(projection))

    with ThreadPoolExecutor(max_workers=2) as pool:
        try:
            a_result = pool.submit(consume, a, first, a_wait, a_recheck)
            # At the cut A will either be back in sleep or have finished apply/refusal.
            a_result.add_done_callback(lambda _: a_recheck.entered.set())
            assert a_wait.entered.wait(WAIT), "A did not start waiting"
            [(a_nonce, a_seen)] = _arrivals(path, permit)
            assert a_nonce and a_seen is None

            now = 1
            b_result = pool.submit(consume, b, second, b_wait)
            assert b_wait.entered.wait(WAIT), "B did not start waiting"
            # The real B poll committed its acknowledgment and is still in sleep,
            # holding its role lock; neither waiter has returned from that sleep.
            rows = _arrivals(path, permit)
            assert len(rows) == 2 and (a_nonce, None) in rows
            [(b_nonce, b_seen)] = [row for row in rows if row[0] != a_nonce]
            assert b_nonce and b_seen == a_nonce

            now = check_at
            assert now < a_deadline
            a_wait.resume.set()
            assert a_recheck.entered.wait(WAIT), "A did not recheck after B acknowledged it"
            assert not b_result.done(), "B left its wait before the observation"
            meetings = _read(path, "SELECT partition_id, position FROM rendezvous WHERE op_id=?", (permit["op_id"],))
            applied = _read(path, "SELECT applied FROM deletion_operations WHERE op_id=?", (permit["op_id"],))
            first_effects = effects.copy()

            if check_at < b_deadline:
                assert a_result.done(), "an unexpired B did not release A on the next poll"
                assert a_result.result(timeout=WAIT) is True
                b_wait.resume.set()
                assert b_result.result(timeout=WAIT) is True
        finally:
            # End any remaining waits without changing the observation at the cut.
            now = a_deadline
            for gate in (a_wait, b_wait, a_recheck):
                gate.resume.set()

        a_outcome = a_result.result(timeout=WAIT)
        b_outcome = b_result.result(timeout=WAIT)

    if check_at < b_deadline:
        assert (meetings, first_effects) == ([RECORD], [first])
        assert effects == [first, second]
    else:
        assert (meetings, applied, first_effects) == ([], [], []), (
            f"At t={check_at}, B expired (deadline={b_deadline}) and A was live (deadline={a_deadline}); "
            f"rendezvous={meetings}, applied={applied}, effects={first_effects}"
        )
        for outcome in (a_outcome, b_outcome):
            assert isinstance(outcome, RuntimeError) and "offset не зафиксирован" in str(outcome)
        assert effects == []
        assert Fence(path).snapshot() == permit["generation"]
