"""Contract tests for the deletion fence, with only local synthetic effects."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from threading import Barrier, Event

import pytest

from common.deletion_fence import Fence, StaleBeforeClaim
from fence_helpers import POSITION, PROJECTIONS, apply_delivery, meet


DELETE_DIGEST = hashlib.sha256(b"synthetic deletion").hexdigest()
OTHER_DIGEST = hashlib.sha256(b"different synthetic deletion").hexdigest()
OTHER_POSITION = (POSITION[0], POSITION[1] + 1)
ACTIVE_CLAIM = "Действие уже захвачено или его исход неизвестен"
PENDING_DELETE = "Другая операция удаления ещё не завершена"


def _permit(generation):
    return {"op_id": "delete-synthetic", "generation": generation, "digest": DELETE_DIGEST}


def _assert_blocked(fence, projection, permit, *, match=None):
    calls = []

    def effect():
        calls.append(projection)

    with pytest.raises(RuntimeError, match=match):
        fence.apply(projection, permit, effect)
    assert calls == []


def test_ordinary_write_invalidates_an_earlier_permit(tmp_path):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    fence = Fence(path)
    permit = _permit(fence.snapshot())
    calls = []

    def write():
        calls.append("write")

    assert isinstance(permit["generation"], str)
    meet(fence, Fence(path), "clickhouse", permit)
    assert fence.apply("neo4j", None, write) is True
    assert calls == ["write"]
    assert fence.snapshot() != permit["generation"]
    _assert_blocked(fence, "clickhouse", permit)
    with pytest.raises(StaleBeforeClaim):
        fence.await_peer("clickhouse", permit, *POSITION)


@pytest.mark.parametrize("first,second", [PROJECTIONS, PROJECTIONS[::-1]])
def test_partial_deletion_blocks_writes_until_matching_second_projection(tmp_path, first, second):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    writer = Fence(path)
    peer = Fence(path)
    permit = _permit(writer.snapshot())
    competitor = Fence(path)
    unrelated = {**permit, "op_id": "other-deletion"}
    records = {first: {"old"}, second: {"old"}}

    # Give the unrelated command a genuine ticket before the first claim,
    # at a different offset of the same partition (not crossed heads).
    meet(competitor, Fence(path), second, unrelated, OTHER_POSITION)
    meet(writer, peer, first, permit)
    assert writer.apply(first, permit.copy(), records[first].clear) is True
    assert records == {first: set(), second: {"old"}}
    for projection in PROJECTIONS:
        _assert_blocked(peer, projection, None, match=PENDING_DELETE)
    conflicting = {**permit, "digest": OTHER_DIGEST}
    # A different digest for a known op_id cannot get a continuation ticket.
    with pytest.raises(RuntimeError, match="Конфликт идентификатора операции удаления"):
        peer.await_peer(second, conflicting, *POSITION)
    _assert_blocked(peer, second, conflicting)
    _assert_blocked(competitor, second, unrelated, match=PENDING_DELETE)

    assert apply_delivery(peer, second, permit.copy(), records[second].clear) is True
    assert records == {first: set(), second: set()}

    def write():
        records[first].add("new")

    assert writer.apply(first, None, write) is True
    assert records[first] == {"new"}


@pytest.mark.parametrize(
    "active_delete,competing_delete",
    [(False, False), (False, True), (True, False), (True, True)],
    ids=["write-vs-write", "write-vs-delete", "delete-vs-write", "delete-vs-delete"],
)
def test_concurrent_write_cannot_enter_while_effect_is_active(tmp_path, active_delete, competing_delete):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    first, second = PROJECTIONS
    permit = _permit(Fence(path).snapshot())
    timeout = 10
    prepared = Barrier(2, timeout=timeout)
    barrier = Barrier(2, timeout=timeout)
    contender_done = Event()
    calls = []

    def effect():
        calls.append(first)
        # Start the competing apply only after the active effect has entered,
        # and keep the effect open until that apply returns or raises.
        barrier.wait()
        assert contender_done.wait(timeout), "competing apply did not finish during the active effect"

    def apply_first():
        fence = Fence(path)
        fence.peer_timeout = timeout
        if active_delete:
            if competing_delete:
                fence.await_peer(first, permit, *POSITION)
            else:
                meet(fence, Fence(path), first, permit)
        prepared.wait()
        return fence.apply(first, permit.copy() if active_delete else None, effect)

    def compete():
        fence = Fence(path)
        fence.peer_timeout = timeout
        if competing_delete:
            if active_delete:
                fence.await_peer(second, permit, *POSITION)
            else:
                meet(fence, Fence(path), second, permit)
        prepared.wait()
        barrier.wait()
        try:
            _assert_blocked(fence, second, permit.copy() if competing_delete else None, match=ACTIVE_CLAIM)
        finally:
            contender_done.set()

    with ThreadPoolExecutor(max_workers=2) as pool:
        active = pool.submit(apply_first)
        contender = pool.submit(compete)
        contender.result(timeout=2 * timeout)
        assert active.result(timeout=2 * timeout) is True

    assert calls == [first]
    fresh = Fence(path)
    if active_delete:
        assert apply_delivery(fresh, second, permit.copy(), lambda: calls.append(second)) is True
        assert calls == [first, second]
    assert fresh.snapshot() != permit["generation"]


def test_completed_permit_survives_process_restart_without_deleting_recreated_records(tmp_path):
    path = tmp_path / "fence.sqlite3"
    for projection in PROJECTIONS:
        (tmp_path / projection).write_text("old", encoding="utf-8")

    # Finish both effects in a process that exits before we open the journal again.
    producer = subprocess.run(
        [
            sys.executable,
            "-B",
            "-c",
            """
import json
from pathlib import Path
import sys

from common.deletion_fence import Fence
sys.path.insert(0, str(Path.cwd() / "tests"))
from fence_helpers import apply_delivery, meet

path = Path(sys.argv[1])
Fence.create(path)
fence, peer = Fence(path), Fence(path)
permit = {"op_id": "delete-before-restart", "generation": fence.snapshot(), "digest": sys.argv[2]}
meet(fence, peer, "neo4j", permit)
assert fence.apply("neo4j", permit.copy(), (path.parent / "neo4j").unlink) is True
assert apply_delivery(peer, "clickhouse", permit.copy(), (path.parent / "clickhouse").unlink) is True
path.with_name("permit.json").write_text(json.dumps(permit), encoding="utf-8")
""",
            str(path),
            DELETE_DIGEST,
        ],
        cwd=Path(__file__).resolve().parents[1],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert producer.returncode == 0, producer.stderr
    permit = json.loads((tmp_path / "permit.json").read_text(encoding="utf-8"))
    fence = Fence(path)
    for projection in PROJECTIONS:
        record = tmp_path / projection
        assert not record.exists()

        def recreate():
            record.write_text("recreated", encoding="utf-8")

        assert fence.apply(projection, None, recreate) is True

    for projection in PROJECTIONS:
        record = tmp_path / projection
        assert apply_delivery(fence, projection, permit.copy(), record.unlink) is False
        assert record.read_text(encoding="utf-8") == "recreated"


def test_effect_error_leaves_both_connections_fail_closed(tmp_path):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    writer = Fence(path)
    peer = Fence(path)
    generation = writer.snapshot()
    permit = _permit(generation)
    calls = []

    def uncertain_delete():
        calls.append("external effect may already have occurred")
        raise RuntimeError("synthetic failure after the external effect")

    unrelated = {
        "op_id": "new-deletion-after-failure",
        "generation": generation,
        "digest": OTHER_DIGEST,
    }

    meet(peer, Fence(path), "clickhouse", unrelated, OTHER_POSITION)
    meet(writer, Fence(path), "neo4j", permit)
    with pytest.raises(RuntimeError, match="synthetic failure after the external effect"):
        writer.apply("neo4j", permit.copy(), uncertain_delete)
    assert calls == ["external effect may already have occurred"]
    _assert_blocked(peer, "clickhouse", unrelated.copy(), match=ACTIVE_CLAIM)
    for connection in (peer, writer):
        with pytest.raises(RuntimeError, match="Снимок доступен только в покое"):
            connection.snapshot()
        for projection in PROJECTIONS:
            _assert_blocked(connection, projection, None, match=ACTIVE_CLAIM)
            _assert_blocked(connection, projection, permit.copy())
            _assert_blocked(connection, projection, unrelated.copy())


def test_new_registry_rejects_generation_from_another_registry(tmp_path):
    old_path = tmp_path / "old.sqlite3"
    fresh_path = tmp_path / "fresh.sqlite3"
    Fence.create(old_path)
    Fence.create(fresh_path)
    permit = _permit(Fence(old_path).snapshot())
    fresh = Fence(fresh_path)

    assert fresh.snapshot() != permit["generation"]
    _assert_blocked(fresh, "neo4j", permit)
    with pytest.raises(RuntimeError, match="Неизвестный реестр или поколение удаления"):
        fresh.await_peer("neo4j", permit, *POSITION)


def test_opening_missing_registry_does_not_create_it(tmp_path):
    path = tmp_path / "missing.sqlite3"
    with pytest.raises((FileNotFoundError, RuntimeError, sqlite3.OperationalError)):
        Fence(path)
    assert not list(tmp_path.iterdir())
