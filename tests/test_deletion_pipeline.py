"""Synthetic approval → wire → two projection handlers, with real local stores."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event
import time

import pytest
from cryptography.hazmat.primitives import serialization as pem
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from approval import approve_pending_v1
from common.deletion_fence import Fence
from common.delete_authority import generation
from test_deletion_approval import prepare, v1  # noqa: F401 (pytest fixtures)
from test_deletion_arrivals import _observe_peer_wait
from test_deletion_worker import KEY, PROJECTIONS, _Run
from workers import kafka_worker


@pytest.mark.parametrize('order', [PROJECTIONS, PROJECTIONS[::-1]])
def test_approved_delete_replayed_after_recreation(prepare, tmp_path, monkeypatch, order):
    forget, store, sent = prepare
    registry = tmp_path / 'authority.db'
    Fence.create(registry)
    monkeypatch.setenv('BL_DELETE_FENCE', str(registry))
    secret = Ed25519PrivateKey.generate()
    private, public = tmp_path / 'operator', tmp_path / 'verifier'
    private.write_bytes(secret.private_bytes(pem.Encoding.PEM, pem.PrivateFormat.PKCS8, pem.NoEncryption()))
    public.write_bytes(secret.public_key().public_bytes(pem.Encoding.PEM, pem.PublicFormat.SubjectPublicKeyInfo))
    monkeypatch.setenv('BL_DELETE_PRIVATE_KEY_FILE', str(private))
    source = KEY.decode()
    token = forget(source_id=source)['confirmation']
    pid = forget(source_id=source, confirm=True, confirmation=token)['pending_approval']
    assert not sent
    approve_pending_v1(store, pid, lambda k, e: sent.append((k, e)), lambda: ('c', 'b'), lambda: 'now')
    (key, command), = sent
    assert key.encode() == KEY and command['generation'] == Fence(registry).snapshot() == generation()
    monkeypatch.delenv('BL_DELETE_PRIVATE_KEY_FILE')
    monkeypatch.setenv('BL_DELETE_PUBLIC_KEY_FILE', str(public))
    state = dict.fromkeys(order, 'old')
    effects = []

    def delivery(ctx, name, body, *, peer_timeout=0):
        def apply(batch):
            (event,) = batch
            assert event['source']['source_id'] == source
            effects.append((name, event['op']))
            state[name] = None if event['op'] == 'delete' else 'new'
            if name == 'clickhouse' and event['op'] == 'delete':
                return 'applied'
        stream = _Run(ctx, name, [body])
        stream.worker.fence = Fence(registry)  # reopen on every delivery
        stream.worker.fence.peer_timeout = peer_timeout
        stream.worker.batch_size = 1
        stream.worker.process_batch = apply
        return stream

    def assert_delivered(stream, error):
        assert error is None, error
        stream.assert_no_dlq()
        assert stream.consumer.commits == [(1, ())]

    with monkeypatch.context() as ctx:
        first = delivery(ctx, order[0], command, peer_timeout=10)
        peer = delivery(ctx, order[1], command, peer_timeout=10)
        # _Run installs a per-consumer clock on a shared module. Use one clock
        # for both streams, with no patching after either stream starts.
        ctx.setattr(kafka_worker, 'time', time)
        waiting = _observe_peer_wait(ctx)
        release_peer = Event()
        peer_apply = peer.worker.fence.apply

        def deferred_peer_apply(*args, **kwargs):
            assert release_peer.wait(10), 'the first projection did not finish'
            return peer_apply(*args, **kwargs)

        ctx.setattr(peer.worker.fence, 'apply', deferred_peer_apply)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first_result = pool.submit(first.run)
            try:
                assert waiting.wait(5), 'the first projection never waited in await_peer'
                assert not effects and not first.consumer.commits
                peer_result = pool.submit(peer.run)
                assert_delivered(first, first_result.result(timeout=5))
                assert state == {order[0]: None, order[1]: 'old'}
                with pytest.raises(RuntimeError):
                    generation()
            finally:
                release_peer.set()
            assert_delivered(peer, peer_result.result(timeout=5))

    assert state == dict.fromkeys(order, None)

    def deliver(name, body):
        with monkeypatch.context() as ctx:
            stream = delivery(ctx, name, body)
            assert_delivered(stream, stream.run())

    for name in order:
        deliver(name, {'op': 'upsert', 'source': {'source_id': source}, 'batch_id': 'new'})
    for name in order:
        deliver(name, command)
    assert state == dict.fromkeys(order, 'new')
    assert effects == [(name, op) for op in ('delete', 'upsert') for name in order]
