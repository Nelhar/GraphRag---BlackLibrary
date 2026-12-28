"""Distinguish a known pre-write failure from an uncertain projection write."""
from unittest.mock import Mock

import pytest
from common.deletion_fence import Fence
from test_batch_order import _load_worker, upsert
from test_deletion_worker import PROJECTIONS, _Run


@pytest.mark.parametrize('name', PROJECTIONS)
def test_prepare_failure_cannot_poison_peer(tmp_path, monkeypatch, name):
    path = tmp_path / 'barrier.db'
    Fence.create(path)
    fence = Fence(path)
    initial = fence.snapshot()
    run = _Run(monkeypatch, name, [upsert('fixture')])
    run.worker.fence = fence
    problem = RuntimeError('synthetic unavailable embedder')
    run.worker.prepare_batch = Mock(side_effect=problem)
    run.worker.process_batch = Mock(side_effect=problem)
    error = run.run()
    assert Fence(path).snapshot() == initial
    assert error is None and run.worker.prepare_batch.call_count == run.worker.max_retries
    run.worker.process_batch.assert_not_called()
    run.producer.produce.assert_called_once()
    assert run.consumer.commits[-1][0] == 1
    assert b'synthetic unavailable embedder' not in run.producer.produce.call_args.kwargs['value']


@pytest.mark.parametrize('name', PROJECTIONS)
def test_real_embedding_before_fence_and_only_one_attempt_after(tmp_path, monkeypatch, name):
    path = tmp_path / 'barrier.db'
    Fence.create(path)
    fence = Fence(path)
    initial = fence.snapshot()
    run = _Run(monkeypatch, name, [upsert('fixture')])
    run.worker.fence = fence
    mod = _load_worker('worker_' + name)
    embeddings = []
    def embed(texts):
        embeddings.append(Fence(path).snapshot())
        return [[0.] * 4 for _ in texts]
    embedder = Mock()
    embedder.embed_batch.side_effect = embed
    monkeypatch.setattr(mod, 'embedder', lambda: embedder)
    driver = Mock(side_effect=RuntimeError('lost outcome'))
    monkeypatch.setattr(mod, 'driver' if name == 'neo4j' else 'client', driver)
    run.worker.process_batch = mod.process_batch
    run.worker.prepare_batch = mod.prepare_batch
    assert run.run() is not None
    assert embeddings == [initial]
    driver.assert_called_once()
    assert not run.consumer.commits
    run.assert_no_dlq()
    with pytest.raises(RuntimeError):
        Fence(path).snapshot()
