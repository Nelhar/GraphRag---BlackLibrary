"""One active kb_forget at approval time, using only temporary SQLite stores."""

import json
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import closing, contextmanager
from multiprocessing import get_context
from threading import Barrier

import pytest
from agents import Agent, current_agent
from approval import approve_pending_v1
from common.delete_authority import TOPIC
from common.deletion_fence import Fence
from common.destructive import permit_for, verify_event
from fence_helpers import apply_delivery, meet
from l1 import L1Store
from test_deletion_approval import operator_key, prepare, v1  # noqa: F401 (fixtures)


PROJECTIONS = ("neo4j", "clickhouse")
FIRST = {"source_id": "serial-source"}
SECOND = {"entity_id": "serial-entity"}
WAIT = 10


@pytest.fixture
def fence_path(tmp_path, monkeypatch, operator_key):
    path = tmp_path / "serial-fence.db"
    Fence.create(path)
    monkeypatch.setenv("BL_DELETE_FENCE", str(path))
    return path


def _request(forget, target):
    preview = forget(**target)["confirmation"]
    return forget(**target, confirm=True, confirmation=preview)["pending_approval"]


@pytest.fixture
def same_generation(prepare, fence_path):
    forget, store, sent = prepare
    first, second = _request(forget, FIRST), _request(forget, SECOND)
    assert first != second
    event1, event2 = (json.loads(store.pending_get(pid)["event_json"]) for pid in (first, second))
    assert event1["op_id"] != event2["op_id"]
    assert event1["generation"] == event2["generation"] == Fence(fence_path).snapshot()
    assert all(store.approval_job(pid) is None for pid in (first, second))
    assert not sent
    return first, second


def _args(pid):
    return lambda: (f"serial-c-{pid}", f"serial-b-{pid}"), lambda: "2030-01-02T00:00:00Z"


def _approve(store, pid, sent):
    # Returning from the transport stub means ACK, not that any projection ran.
    return approve_pending_v1(store, pid, lambda *message: sent.append(message), *_args(pid))


def _attempt(decide):
    try:
        return decide(), None
    except (RuntimeError, ValueError) as exc:
        return None, str(exc)


def _assert_refused(store, pid, outcome, sends):
    result, error = outcome
    job = store.approval_job(pid)
    status = store.pending_get(pid)["status"]
    assert (status, job and job["state"], [key for key, _ in sends]) == ("pending", None, []), (
        f"pid={pid}: expected refusal before creating a job or calling the sender; error={error!r}"
    )
    assert result is None and error and "ошибка SQLite" not in error, outcome


def _exact_permit(job, operator_key):
    event = json.loads(job["event_json"])
    key = job["key"].encode()
    verify_event(event, TOPIC, key, operator_key.public_key())
    return permit_for(event, TOPIC, key)


@contextmanager
def _open_l1(path):
    store = L1Store(path, 4)
    with closing(store._conn):
        yield store


def _approve_on_own_connection(path, pid, start=None):
    with _open_l1(path) as store:
        if start is not None:
            start.wait()
        sent = []
        outcome = _attempt(lambda: _approve(store, pid, sent))
    return outcome, sent


@pytest.mark.parametrize(("state", "entry"), [
    ("queued", "prepare"), ("queued", "approve"), ("sending", "approve"),
    ("unknown", "approve"), ("acknowledged", "approve"),
])
def test_other_pid_refused_before_any_projection(prepare, same_generation, operator_key, state, entry):
    _, store, sent = prepare
    first, second = same_generation
    if state in {"queued", "sending"}:
        assert store.prepare_approval(first, *_args(first))["state"] == "queued"
        if state == "sending":  # interrupted after the durable claim, before a known ACK
            assert store.claim_approval(first) is True
        assert not sent
    elif state == "unknown":
        def lose_ack(*message):
            sent.append(message)
            raise OSError("synthetic loss of transport ACK")

        with pytest.raises(RuntimeError, match="доставка неизвестна"):
            approve_pending_v1(store, first, lose_ack, *_args(first))
        assert [key for key, _ in sent] == list(FIRST.values())
    else:
        assert _approve(store, first, sent)["approved"] == first
        assert [key for key, _ in sent] == list(FIRST.values())

    saved = store.approval_job(first)
    assert saved["state"] == state
    _exact_permit(saved, operator_key)
    sends = []
    if entry == "prepare":
        outcome = _attempt(lambda: store.prepare_approval(second, *_args(second)))
    else:
        outcome = _attempt(lambda: _approve(store, second, sends))
    _assert_refused(store, second, outcome, sends)
    assert store.approval_job(first) == saved


@pytest.mark.parametrize("projection", PROJECTIONS)
def test_transport_ack_and_one_projection_do_not_release_slot(
    prepare, same_generation, fence_path, operator_key, projection,
):
    _, store, sent = prepare
    first, second = same_generation
    assert _approve(store, first, sent)["approved"] == first
    saved = store.approval_job(first)
    assert saved["state"] == "acknowledged"
    assert sent == [(saved["key"], json.loads(saved["event_json"]))]
    permit = _exact_permit(saved, operator_key)
    effects = []
    writer = Fence(fence_path)
    meet(writer, Fence(fence_path), projection, permit)
    assert writer.apply(projection, permit, lambda: effects.append(projection)) is True
    assert apply_delivery(Fence(fence_path), projection, permit, lambda: effects.append(projection)) is False
    assert effects == [projection]

    sends = []
    outcome = _attempt(lambda: _approve(store, second, sends))
    _assert_refused(store, second, outcome, sends)
    assert store.approval_job(first) == saved


def _ordinary_write(v1, fence_path):
    ns, store, _, sent, _ = v1
    token = current_agent.set(Agent("synthetic-writer", "write", "queue", "high", True))
    try:
        queued = ns["kb_ingest_claim"]("Synthetic ordinary write during deletion admission")
    finally:
        current_agent.reset(token)
    pid = queued["pending_approval"]
    before = len(sent)
    assert _approve(store, pid, sent)["approved"] == pid
    assert store.approval_job(pid)["state"] == "acknowledged"
    ((key, event),) = sent[before:]
    assert key == queued["claim_id"] and event["op"] == "upsert" and "delete_signature" not in event
    writes = []
    for projection in PROJECTIONS:
        assert Fence(fence_path).apply(projection, None, lambda: writes.append(projection)) is True
    assert writes == list(PROJECTIONS)


def test_ordinary_write_passes_while_delete_waits_to_publish(v1, prepare, fence_path):
    forget, store, sent = prepare
    first = _request(forget, FIRST)
    saved = store.prepare_approval(first, *_args(first))
    assert saved["state"] == "queued" and not sent
    before = Fence(fence_path).snapshot()
    _ordinary_write(v1, fence_path)
    assert Fence(fence_path).snapshot() != before
    assert store.approval_job(first) == saved


def test_ordinary_generation_advance_does_not_release_acknowledged_delete(
    v1, prepare, fence_path, operator_key,
):
    forget, store, sent = prepare
    first = _request(forget, FIRST)
    assert _approve(store, first, sent)["approved"] == first
    saved = store.approval_job(first)
    assert saved["state"] == "acknowledged"
    old_generation = _exact_permit(saved, operator_key)["generation"]
    _ordinary_write(v1, fence_path)
    fresh_generation = Fence(fence_path).snapshot()
    assert fresh_generation != old_generation
    second = _request(forget, SECOND)
    assert json.loads(store.pending_get(second)["event_json"])["generation"] == fresh_generation

    sends = []
    outcome = _attempt(lambda: _approve(store, second, sends))
    _assert_refused(store, second, outcome, sends)
    assert store.approval_job(first) == saved


def test_active_delete_survives_approver_process_restart(prepare, v1, same_generation):
    _, store, sent = prepare
    first, second = same_generation
    assert _approve(store, first, sent)["approved"] == first
    saved = store.approval_job(first)
    assert saved["state"] == "acknowledged"
    path = v1[4]
    store._conn.close()

    # Spawn rather than fork: the approver must read durable state, not inherit it.
    with ProcessPoolExecutor(max_workers=1, mp_context=get_context("spawn")) as pool:
        outcome, sends = pool.submit(_approve_on_own_connection, path, second).result(timeout=WAIT)
    with _open_l1(path) as reopened:
        assert reopened.approval_job(first) == saved
        _assert_refused(reopened, second, outcome, sends)


def test_two_connections_racing_different_pids_publish_at_most_one(v1, same_generation):
    path = v1[4]
    start = Barrier(2, timeout=WAIT)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = {pid: pool.submit(_approve_on_own_connection, path, pid, start) for pid in same_generation}
        attempts = {pid: future.result(timeout=WAIT) for pid, future in futures.items()}

    with _open_l1(path) as reopened:
        states = {pid: reopened.pending_get(pid)["status"] for pid in attempts}
        jobs = {pid: reopened.approval_job(pid) for pid in attempts}
        winners = [pid for pid, ((result, _), _) in attempts.items() if result is not None]
        senders = [pid for pid, (_, sends) in attempts.items() for _ in sends]
        assert len(winners) == 1 and senders == winners, (
            f"approved={winners}, published={senders}, statuses={states}, "
            f"jobs={ {pid: job['state'] if job else None for pid, job in jobs.items()} }"
        )
        (winner,) = winners
        (loser,) = set(attempts) - {winner}
        assert states[winner] == "approved" and jobs[winner]["state"] == "acknowledged"
        assert attempts[winner][1] == [(jobs[winner]["key"], json.loads(jobs[winner]["event_json"]))]
        _assert_refused(reopened, loser, *attempts[loser])


@pytest.mark.parametrize("order", [PROJECTIONS, PROJECTIONS[::-1]])
def test_exact_permit_in_both_projections_and_ack_allow_fresh_preview(
    prepare, same_generation, fence_path, operator_key, order,
):
    forget, store, sent = prepare
    first, stale = same_generation
    assert store.prepare_approval(first, *_args(first))["state"] == "queued"
    assert _approve(store, first, sent)["approved"] == first
    saved = store.approval_job(first)
    assert saved["state"] == "acknowledged"
    assert sent == [(saved["key"], json.loads(saved["event_json"]))]
    permit = _exact_permit(saved, operator_key)
    effects = []
    first, second = order
    writer, peer = Fence(fence_path), Fence(fence_path)
    meet(writer, peer, first, permit)
    assert writer.apply(first, permit, lambda: effects.append(first)) is True
    assert apply_delivery(peer, second, permit, lambda: effects.append(second)) is True
    assert effects == list(order)
    current = Fence(fence_path).snapshot()
    assert current != permit["generation"]

    fresh = _request(forget, SECOND)
    assert fresh != stale
    assert json.loads(store.pending_get(fresh)["event_json"])["generation"] == current
    assert _approve(store, fresh, sent)["approved"] == fresh
    assert [key for key, _ in sent] == [*FIRST.values(), *SECOND.values()]
    fresh_job = store.approval_job(fresh)
    assert fresh_job["state"] == "acknowledged"
    assert _exact_permit(fresh_job, operator_key)["generation"] == current
    assert store.pending_get(stale)["status"] == "pending" and store.approval_job(stale) is None
