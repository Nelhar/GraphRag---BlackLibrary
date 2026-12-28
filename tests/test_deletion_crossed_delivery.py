"""Both consumers recover from crossed signed records, including lost DLQ ACK."""
from collections import deque
from dataclasses import dataclass
import json
from unittest.mock import Mock

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from common.deletion_fence import Fence
from common.destructive import sign_event
from test_deletion_worker import _Message, _Run, TRUST_ENV, TOPIC


@dataclass(frozen=True)
class Record(_Message):
    part: int
    source: bytes

    def partition(self):
        return self.part

    def key(self):
        return self.source


def test_crossed_signed_records_survive_restart_and_lost_dlq_ack(tmp_path, monkeypatch):
    path = tmp_path / 'authority.db'
    Fence.create(path)
    token = Fence(path).snapshot()
    private = Ed25519PrivateKey.generate()
    public = tmp_path / 'public.pem'
    public.write_bytes(private.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo))
    monkeypatch.setenv(TRUST_ENV, str(public))

    def record(part, offset):
        source = f'synthetic-target-{part}'
        body = sign_event({'op': 'delete', 'source': {'source_id': source}, 'generation': token,
                           'op_id': f'operation-{part}', 'batch_id': f'batch-{part}'},
                          TOPIC, source.encode(), private)
        return Record(json.dumps(body).encode(), offset, part, source.encode())

    a, b = record(0, 7), record(1, 23)
    effects = Mock()

    def consume(projection, sequence, *, ack=True):
        run = _Run(monkeypatch, projection, [])
        run.worker.fence = Fence(path)
        run.worker.fence.peer_timeout = 0  # one attempt per restart
        run.worker.process_batch = effects
        run.consumer.messages = deque(sequence)
        positions = []

        def commit(*, offsets, asynchronous):
            assert asynchronous is False
            positions.extend((tp.partition, tp.offset) for tp in offsets)

        run.consumer.commit = commit
        if not ack:
            run.producer.produce.side_effect = None
        error = run.run()
        for call in run.producer.produce.call_args_list:
            assert not call.kwargs['key']
            payload = json.loads(call.kwargs['value'])
            assert set(payload) == {'rejected_delete', 'failure'}
            assert payload['rejected_delete'] is True
        effects.assert_not_called()
        return error, positions, run.producer.produce.call_count

    # A timeout is not a rejection. The peer then sees a different head.
    error, offsets, failures = consume('neo4j', [a])
    assert error is not None and offsets == [] and failures == 0
    error, offsets, failures = consume('clickhouse', [b, a], ack=False)
    assert error is not None and offsets == [] and failures == 1
    assert Fence(path).snapshot() != token
    assert consume('neo4j', [a, b]) == (None, [(0, 8), (1, 24)], 2)
    assert consume('clickhouse', [b, a]) == (None, [(1, 24), (0, 8)], 2)
