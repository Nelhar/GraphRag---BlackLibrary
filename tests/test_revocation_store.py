"""OBS-04 / ADR-08: the disposable revocation store, not MCP integration."""

from contextlib import closing
import json
from pathlib import Path
from queue import Empty, Queue
import sqlite3
import subprocess
import sys
from threading import Event, Thread

import pytest

from common import revocation_lab as lab
from common.deletion_fence import Fence
from fence_helpers import POSITION, PROJECTIONS, apply_delivery, meet

ROOT = Path(__file__).resolve().parents[1]
STORE_ERRORS = (ValueError, RuntimeError, OSError, sqlite3.Error)
WAIT = 10
B = {
    "id": "synthetic-B", "title": "B title", "source_uri": "synthetic://B", "text": "B-private-marker",
}
C = {
    "id": "synthetic-C", "title": "C title", "source_uri": "synthetic://C#chapter", "text": "Независимый текст C",
}
READ_IN_NEW_PROCESS = """
import json
from pathlib import Path
import sys

root, path, rid = json.loads(sys.argv[1])
sys.path.insert(0, root)
from common import revocation_lab
with revocation_lab.release(Path(path), rid) as allowed:
    print(json.dumps(allowed))
"""


@pytest.fixture
def registry(tmp_path):
    path = tmp_path / "revocations # lab.sqlite3"
    return path, lab.create(path, independent=C.copy())


def _policy(path, rid):
    with lab.release(path, rid) as allowed:
        assert allowed is None or isinstance(allowed, dict)
        return allowed


def _release_candidates(path, rid, candidates):
    # The test is the caller; only the real release() can choose the policy.
    # This is not a filter for arbitrary application responses.
    with lab.release(path, rid) as allowed:
        if allowed is None:
            return list(candidates)
        assert isinstance(allowed, dict)
        return [allowed] if allowed else []


def _fresh_process_policy(path, rid):
    args = json.dumps([str(ROOT), str(path), rid])
    read = subprocess.run(
        [sys.executable, "-I", "-B", "-c", READ_IN_NEW_PROCESS, args],
        cwd=path.parent, capture_output=True, text=True, timeout=WAIT,
    )
    assert read.returncode == 0, read.stderr
    return json.loads(read.stdout)


def _refuses_release(path, rid):
    with pytest.raises(STORE_ERRORS):
        with lab.release(path, rid):
            pytest.fail("entered the release body without a trustworthy policy")


@pytest.mark.parametrize("first,second", [PROJECTIONS, PROJECTIONS[::-1]])
def test_revocation_survives_partial_and_exactly_completed_a(tmp_path, first, second):
    fence_path = tmp_path / "physical-A.sqlite3"
    Fence.create(fence_path)
    writer = Fence(fence_path)
    generation = writer.snapshot()
    permit = {"op_id": "synthetic-A", "generation": generation, "digest": "a" * 64}
    effects = []
    meet(writer, Fence(fence_path), first, permit)
    assert writer.apply(first, permit, lambda: effects.append(first)) is True
    assert effects == [first]
    with pytest.raises(RuntimeError, match="Снимок доступен только в покое"):
        Fence(fence_path).snapshot()

    path = tmp_path / "standalone-revocations.sqlite3"
    rid = lab.create(path, independent=C.copy())
    derivative = dict(B, id="synthetic-B-derivative", text="Derived from B-private-marker")
    held = [B, derivative, C]
    assert _release_candidates(path, rid, held) == held

    # Normal return is the independent revocation acknowledgement, not an ACK for A.
    lab.revoke(path, rid, B["id"])
    assert _release_candidates(path, rid, held) == [C]
    assert _fresh_process_policy(path, rid) == C

    reappeared = dict(B, title="B reappeared with same id", text="B-new-private-marker")
    untrusted_c = dict(C, text="B-derived payload with the same id as C")
    assert _release_candidates(path, rid, [reappeared, untrusted_c]) == [C]
    assert effects == [first]
    with pytest.raises(RuntimeError, match="Снимок доступен только в покое"):
        Fence(fence_path).snapshot()
    assert apply_delivery(Fence(fence_path), first, permit, lambda: effects.append(first)) is False
    with pytest.raises(RuntimeError, match="Позиция не совпадает"):
        apply_delivery(Fence(fence_path), second, permit, lambda: effects.append(second),
                       coordinates=(POSITION[0], POSITION[1] + 1))
    assert effects == [first]
    assert apply_delivery(Fence(fence_path), second, permit, lambda: effects.append(second)) is True
    assert effects == [first, second]
    assert Fence(fence_path).snapshot() != generation
    assert _release_candidates(path, rid, [reappeared, derivative, C]) == [C]
    assert _fresh_process_policy(path, rid) == C


@pytest.mark.parametrize("revoke_b_first", [True, False], ids=["b-then-c", "c-first"])
def test_repeat_is_idempotent_and_revoking_c_does_not_reopen_b(registry, revoke_b_first):
    path, rid = registry
    assert _policy(path, rid) is None
    if revoke_b_first:
        for _ in range(2):
            lab.revoke(path, rid, B["id"])
            assert _policy(path, rid) == C
    for target in (C["id"], C["id"], B["id"]):
        lab.revoke(path, rid, target)
        assert _policy(path, rid) == {}
    assert _release_candidates(path, rid, [B, C]) == []
    assert _fresh_process_policy(path, rid) == {}


def test_missing_registry_is_not_recreated(registry):
    path, rid = registry
    lab.revoke(path, rid, B["id"])
    path.unlink()
    _refuses_release(path, rid)
    assert not path.exists()
    with pytest.raises(STORE_ERRORS):
        lab.revoke(path, rid, B["id"])
    assert not path.exists()


def test_substituted_file_is_not_initialized_or_overwritten(registry):
    path, rid = registry
    lab.revoke(path, rid, B["id"])
    path.rename(path.with_suffix(".offline"))
    replacement = b"untouched file, not a revocation registry"
    path.write_bytes(replacement)
    _refuses_release(path, rid)
    assert path.read_bytes() == replacement
    with pytest.raises(STORE_ERRORS):
        lab.revoke(path, rid, B["id"])
    assert path.read_bytes() == replacement
    with pytest.raises(STORE_ERRORS):
        lab.create(path, independent=C.copy())
    assert path.read_bytes() == replacement


def test_wrong_registry_id_refuses_read_and_write(registry):
    path, rid = registry
    other = path.with_name("other.sqlite3")
    other_rid = lab.create(other, independent=C.copy())
    assert other_rid != rid
    assert _policy(other, other_rid) is None
    _refuses_release(other, rid)
    with pytest.raises(STORE_ERRORS):
        lab.revoke(other, rid, B["id"])
    assert _policy(other, other_rid) is None
    assert _policy(path, rid) is None


def test_create_refuses_overwriting_a_revoked_registry(registry):
    path, rid = registry
    lab.revoke(path, rid, B["id"])
    with pytest.raises(STORE_ERRORS):
        lab.create(path, independent=dict(C, id="other-C"))
    assert _policy(path, rid) == C


@pytest.mark.parametrize("operation", ["release", "revoke"])
def test_wal_registry_refuses_operations_without_changing_revocations(registry, operation):
    path, rid = registry
    lab.revoke(path, rid, B["id"])
    assert _policy(path, rid) == C

    uri = f"{path.as_uri()}?mode=rw"
    with closing(sqlite3.connect(uri, uri=True)) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)

    # WAL lets a writer commit while a reader still holds an old release snapshot.
    if operation == "release":
        _refuses_release(path, rid)
    else:
        with pytest.raises(STORE_ERRORS):
            lab.revoke(path, rid, C["id"])

    with closing(sqlite3.connect(uri, uri=True)) as db:
        assert db.execute("PRAGMA journal_mode=DELETE").fetchone() == ("delete",)
        assert db.execute("SELECT target FROM revocations").fetchall() == [(B["id"],)]

    assert _policy(path, rid) == C
    lab.revoke(path, rid, C["id"])
    assert _policy(path, rid) == {}


@pytest.mark.parametrize("independent", [
    None, [C], {}, dict(C, extra="not allowed"),
    *({k: v for k, v in C.items() if k != field} for field in C),
    *(dict(C, **{field: 42}) for field in C),
], ids=["none", "list", "empty", "extra",
        *(f"missing-{field}" for field in C), *(f"non-string-{field}" for field in C)])
def test_create_rejects_bad_independent_record(tmp_path, independent):
    path = tmp_path / "invalid-create.sqlite3"
    with pytest.raises(STORE_ERRORS):
        lab.create(path, independent=independent)
    assert not path.exists(), "invalid input consumed the one-shot registry path"


@pytest.mark.parametrize("target", [None, 42, ""])
def test_revocation_rejects_invalid_target(registry, target):
    path, rid = registry
    with pytest.raises(STORE_ERRORS):
        lab.revoke(path, rid, target)
    assert _policy(path, rid) is None


@pytest.mark.parametrize("rid", [None, ""])
def test_invalid_expected_registry_id_cannot_be_a_default(registry, rid):
    path, actual_rid = registry
    _refuses_release(path, rid)
    with pytest.raises(STORE_ERRORS):
        lab.revoke(path, rid, B["id"])
    assert _policy(path, actual_rid) is None


def test_revoke_cannot_acknowledge_during_an_already_started_release(registry):
    path, rid = registry
    attempting = Event()
    outcomes = Queue()
    still_waiting = object()

    def revoke_b():
        attempting.set()
        try:
            lab.revoke(path, rid, B["id"])
        except BaseException as exc:
            outcomes.put(exc)
        else:
            outcomes.put(None)

    worker = Thread(target=revoke_b, daemon=True)
    with lab.release(path, rid) as allowed:
        assert allowed is None
        worker.start()
        assert attempting.wait(WAIT), "revoker never reached the call site"
        try:
            outcome = outcomes.get(timeout=1)
        except Empty:
            outcome = still_waiting
        assert outcome is not None, "revoke acknowledged before an active release finished"
        if outcome is not still_waiting and not isinstance(outcome, STORE_ERRORS):
            raise outcome

    if outcome is still_waiting:
        try:
            outcome = outcomes.get(timeout=WAIT)
        except Empty:
            pytest.fail("revoker did not finish even after the release barrier exited")
    worker.join(timeout=WAIT)
    assert not worker.is_alive()
    if isinstance(outcome, STORE_ERRORS):
        # Contention may fail closed instead of waiting, but retry must work now.
        lab.revoke(path, rid, B["id"])
    elif outcome is not None:
        raise outcome
    assert _release_candidates(path, rid, [B, C]) == [C]
