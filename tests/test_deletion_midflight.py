"""Crash mid-rendezvous and Kafka-coordinate recovery after one effect."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from threading import Event
import time
from unittest.mock import Mock

import pytest

from common import deletion_fence
from common.deletion_fence import Fence


RECORD = (2, 17)  # partition, offset
ORDERS = [("neo4j", "clickhouse"), ("clickhouse", "neo4j")]
CRASH_EXIT = 73
ROOT = Path(__file__).resolve().parents[1]
CHILD = """
import json
import os
from pathlib import Path
import sys
from common import deletion_fence

path, projection, permit, record, mode, wrong, crash_exit = sys.argv[1:]
path = Path(path)
permit, record, wrong = map(json.loads, (permit, record, wrong))
fence = deletion_fence.Fence(path)


def consume(position):
    fence.await_peer(projection, permit, *position)

    def effect():
        with path.with_name('peer-effects').open('a', encoding='utf-8') as journal:
            journal.write(json.dumps(position) + '\\n')

    return fence.apply(projection, permit, effect)


if mode == 'crash':
    # First sleep is after the real registration transaction committed.
    deletion_fence.time.sleep = lambda _: os._exit(int(crash_exit))
    fence.await_peer(projection, permit, *record)
elif mode == 'meet':
    fence.await_peer(projection, permit, *record)
    print('met', flush=True)
    assert sys.stdin.readline() == 'restart\\n'
else:
    assert mode == 'restart'
    if wrong is not None:
        fence.peer_timeout = 0  # one check; no partner is running on this record
        try:
            consume(wrong)
        except RuntimeError:
            pass
        finally:
            del fence.peer_timeout
    print(json.dumps(consume(record)))
"""


@pytest.fixture
def registry(tmp_path):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    permit = {"op_id": "synthetic-delete", "generation": Fence(path).snapshot(), "digest": "a" * 64}
    return path, permit


def _peer_args(path, projection, permit, mode, wrong=None):
    return [sys.executable, "-B", "-c", CHILD, str(path), projection, json.dumps(permit),
            json.dumps(RECORD), mode, json.dumps(wrong), str(CRASH_EXIT)]


def _peer(path, projection, permit, mode, wrong=None):
    return subprocess.run(_peer_args(path, projection, permit, mode, wrong),
                          cwd=ROOT, capture_output=True, text=True, timeout=35)


def _arrivals(path, permit):
    # Read-only witness of the crash cut; no arrivals are injected by the test.
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return db.execute(
            "SELECT nonce, seen_peer FROM arrivals WHERE digest=? AND partition_id=? AND position=?",
            (permit["digest"], *RECORD),
        ).fetchall()


@pytest.mark.parametrize("first,second", ORDERS)
def test_crash_after_observing_waiter_cannot_release_first_effect(registry, monkeypatch, first, second):
    path, permit = registry
    waiting, resume = Event(), Event()
    fence = Fence(path)
    now = time.monotonic()
    effects = []

    def pause(_delay):
        nonlocal now
        if not waiting.is_set():
            waiting.set()
            assert resume.wait(40), "waiter was never resumed after the crash"
        else:
            # Give A a post-crash check before moving its clock past the deadline.
            now += fence.peer_timeout + 1

    monkeypatch.setattr(deletion_fence, "time", Mock(wraps=time, monotonic=lambda: now, sleep=pause))

    def try_first_effect():
        try:
            fence.await_peer(first, permit, *RECORD)
            fence.apply(first, permit, lambda: effects.append(first))
        except RuntimeError:
            pass

    with ThreadPoolExecutor(max_workers=1) as pool:
        waiter = pool.submit(try_first_effect)
        try:
            assert waiting.wait(5), "first projection never registered and waited"
            [(first_nonce, seen)] = _arrivals(path, permit)
            assert first_nonce and seen is None
            crashed = _peer(path, second, permit, "crash")
            assert crashed.returncode == CRASH_EXIT, crashed.stderr
            arrivals = _arrivals(path, permit)
            assert len(arrivals) == 2 and (first_nonce, None) in arrivals
            [(second_nonce, seen)] = [row for row in arrivals if row[0] != first_nonce]
            assert second_nonce and seen == first_nonce
        finally:
            resume.set()
        waiter.result(timeout=5)

    assert effects == [], "one-sided nonce acknowledgment released the first effect after the peer crashed"
    assert Fence(path).snapshot() == permit["generation"]


@pytest.mark.parametrize("first,second", ORDERS)
@pytest.mark.parametrize("wrong", [None, (2, 18), (3, 17)], ids=["exact-control", "other-offset", "other-partition"])
def test_restart_can_finish_only_at_rendezvous_position(registry, first, second, wrong):
    path, permit = registry
    fence = Fence(path)
    effects = []
    with subprocess.Popen(
        _peer_args(path, second, permit, "meet"), cwd=ROOT, text=True,
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    ) as peer, ThreadPoolExecutor(max_workers=1) as pool:
        try:
            met = pool.submit(peer.stdout.readline)
            fence.await_peer(first, permit, *RECORD)
            assert met.result(timeout=5) == "met\n"
            assert fence.apply(first, permit, lambda: effects.append((first, RECORD))) is True
            _, stderr = peer.communicate("restart\n", timeout=5)
            assert peer.returncode == 0, stderr
        finally:
            if peer.poll() is None:
                peer.kill()
    assert effects == [(first, RECORD)]

    restarted = _peer(path, second, permit, "restart", wrong)
    journal = path.with_name("peer-effects")
    lines = journal.read_text(encoding="utf-8").splitlines() if journal.exists() else []
    peer_effects = [tuple(json.loads(line)) for line in lines]
    if wrong is not None:
        assert wrong not in peer_effects, f"restarted projection applied at {wrong}, not {RECORD}"
    assert restarted.returncode == 0, restarted.stderr
    assert json.loads(restarted.stdout) is True, "exact Kafka record could not finish the pending operation"
    assert peer_effects == [RECORD]
    assert Fence(path).snapshot() != permit["generation"]
