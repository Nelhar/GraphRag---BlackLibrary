"""An early projection must not strand a lagging writer behind a half-delete."""
import json
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import subprocess
import sys
from threading import Barrier, Event
import time
from unittest.mock import Mock

import pytest
from common import deletion_fence
from common.deletion_fence import Fence
from common.destructive import sign_event
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from test_deletion_crossed_delivery import Record
from test_deletion_worker import _Run, PROJECTIONS, TOPIC, KEY, TRUST_ENV


def _observe_peer_wait(monkeypatch):
    waiting = Event()

    def sleep(delay):
        waiting.set()
        time.sleep(delay)

    # Signal from inside the real await_peer loop, not before entering it.
    monkeypatch.setattr(deletion_fence, 'time', Mock(wraps=time, sleep=sleep))
    return waiting


@pytest.mark.parametrize('order', [PROJECTIONS, PROJECTIONS[::-1]])
def test_first_arrival_cannot_strand_earlier_upsert(tmp_path, monkeypatch, order):
    path = tmp_path / 'barrier.db'
    Fence.create(path)
    secret = Ed25519PrivateKey.generate()
    public = tmp_path / 'verify.pem'
    public.write_bytes(secret.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo))
    monkeypatch.setenv(TRUST_ENV, str(public))
    epoch = Fence(path).snapshot()
    body = sign_event({'op':'delete', 'source':{'source_id':KEY.decode()}, 'op_id':'one',
                       'generation':epoch, 'batch_id':'batch'}, TOPIC, KEY, secret)
    first = _Run(monkeypatch, order[0], [body])
    first.worker.fence = Fence(path)
    first.worker.fence.peer_timeout = 0  # one attempt, never sleep
    applied = []
    first.worker.process_batch = lambda batch: applied.append('early deletion')
    result = first.run()
    assert applied == []
    assert result is not None and not first.consumer.commits
    first.assert_no_dlq()
    assert Fence(path).apply(order[1], None, lambda: applied.append('late upsert'))
    assert epoch != Fence(path).snapshot() and applied == ['late upsert']


def test_ready_only_for_same_record_and_current_cut(tmp_path, monkeypatch):
    path = tmp_path / 'barrier.db'
    Fence.create(path)
    permit = {'op_id':'op', 'generation':Fence(path).snapshot(), 'digest':'a' * 64}

    def arrive(projection, partition, position, timeout):
        fence = Fence(path)
        fence.peer_timeout = timeout
        fence.await_peer(projection, permit, partition, position)

    for _ in range(2):
        with pytest.raises(RuntimeError):
            arrive('neo4j', 0, 0, 0)

    waiting = _observe_peer_wait(monkeypatch)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(arrive, 'neo4j', 0, 0, 10)
        assert waiting.wait(5), 'Neo4j never waited in await_peer'
        for partition, position in [(1, 0), (0, 1)]:
            with pytest.raises(RuntimeError):
                arrive('clickhouse', partition, position, 0.15)
        assert not first.done(), 'a different partition or offset released Neo4j'
        peer = pool.submit(arrive, 'clickhouse', 0, 0, 10)
        peer.result(timeout=5)
        first.result(timeout=5)
    assert Fence(path).snapshot() == permit['generation']


def test_simultaneous_arrivals_release_both(tmp_path):
    path = tmp_path / 'barrier.db'
    Fence.create(path)
    permit = {'op_id':'op', 'generation':Fence(path).snapshot(), 'digest':'b' * 64}
    barrier = Barrier(2, timeout=5)
    def arrive(projection):
        fence = Fence(path)
        fence.peer_timeout = 3
        barrier.wait()
        fence.await_peer(projection, permit, 0, 1)
        return projection
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert tuple(pool.map(arrive, PROJECTIONS)) == PROJECTIONS


@pytest.fixture
def signed_arrivals(tmp_path, monkeypatch):
    path = tmp_path / 'authority.db'
    Fence.create(path)
    epoch = Fence(path).snapshot()
    secret = Ed25519PrivateKey.generate()
    public = tmp_path / 'verify.pem'
    public.write_bytes(secret.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo))
    monkeypatch.setenv(TRUST_ENV, str(public))
    effects = []

    def command(op_id, partition, offset):
        source = f'synthetic-{op_id}'
        body = sign_event({'op': 'delete', 'source': {'source_id': source}, 'op_id': op_id,
                           'generation': epoch, 'batch_id': op_id}, TOPIC, source.encode(), secret)
        return Record(json.dumps(body).encode(), offset, partition, source.encode())

    def consume(projection, record):
        with monkeypatch.context() as ctx:
            stream = _Run(ctx, projection, [])
            stream.consumer.messages = deque([record])
            stream.worker.fence = Fence(path)
            stream.worker.fence.peer_timeout = 0.15
            stream.worker.batch_size = 1
            stream.worker.process_batch = lambda batch: effects.extend(
                (projection, body['op_id']) for body in batch)
            error = stream.run()
        assert stream.consumer.polled == [record.offset()]
        return error, stream

    return path, epoch, effects, command, consume


def _assert_timed_out(attempt):
    error, stream = attempt
    assert error is not None and not stream.consumer.commits
    stream.assert_no_dlq()


@pytest.mark.parametrize('order', [PROJECTIONS, PROJECTIONS[::-1]])
def test_timed_out_arrival_cannot_release_lone_peer(signed_arrivals, order):
    path, epoch, effects, command, consume = signed_arrivals
    a = command('A', 0, 7)
    _assert_timed_out(consume(order[0], a))
    assert effects == [] and Fence(path).snapshot() == epoch

    attempt = consume(order[1], a)
    assert effects == [], 'the lone peer used expired readiness'
    _assert_timed_out(attempt)
    assert Fence(path).snapshot() == epoch


@pytest.mark.parametrize('order', [PROJECTIONS, PROJECTIONS[::-1]])
def test_restart_on_other_partition_cannot_release_expired_arrival(signed_arrivals, order):
    path, epoch, effects, command, consume = signed_arrivals
    a, b = command('A', 0, 7), command('B', 1, 23)
    _assert_timed_out(consume(order[0], a))
    _assert_timed_out(consume(order[0], b))  # reopened worker: B is its first record
    assert effects == [] and Fence(path).snapshot() == epoch

    error, peer = consume(order[1], a)
    assert effects == [], 'the peer used readiness from before the restart'
    # Crossed commands may be rejected before claim; a mere timeout cannot ACK A.
    if peer.consumer.commits:
        peer.producer.produce.assert_called_once()
        assert peer.consumer.commits == [(a.offset() + 1, ())]
    else:
        _assert_timed_out((error, peer))
        assert Fence(path).snapshot() == epoch


@pytest.mark.parametrize('order', [PROJECTIONS, PROJECTIONS[::-1]])
def test_crashed_waiter_cannot_release_lone_peer(tmp_path, order):
    path = tmp_path / 'authority.db'
    Fence.create(path)
    permit = {'op_id': 'A', 'generation': Fence(path).snapshot(), 'digest': 'c' * 64}
    # Exit at the first peer wait without unwinding Python or running cleanup.
    child = subprocess.run(
        [sys.executable, '-B', '-c', '''
import json
import os
import sys
from common import deletion_fence

path, projection, permit = sys.argv[1:]
fence = deletion_fence.Fence(path)
fence.peer_timeout = 10
deletion_fence.time.sleep = lambda _: os._exit(73)
fence.await_peer(projection, json.loads(permit), 0, 7)
''', str(path), order[0], json.dumps(permit)],
        cwd=Path(__file__).resolve().parents[1], capture_output=True, timeout=15,
    )
    assert child.returncode == 73, child.stderr
    assert Fence(path).snapshot() == permit['generation']

    peer = Fence(path)
    peer.peer_timeout = 0.15
    effects = []
    try:
        peer.await_peer(order[1], permit, 0, 7)
        peer.apply(order[1], permit, lambda: effects.append(order[1]))
    except RuntimeError:
        pass
    assert effects == [], 'the lone peer used readiness from the crashed process'
    assert Fence(path).snapshot() == permit['generation']
