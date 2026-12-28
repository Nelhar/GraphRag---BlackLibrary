"""Synthetic kb_forget: no network or application startup."""
import ast
import json
from types import SimpleNamespace

import pytest
from agents import Agent, current_agent
from approval import approve_pending_v1
from common.deletion_fence import Fence
from common.destructive import verify_event
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from db import DB
from test_approval_v1_responses import SERVER, v1
from test_deletion_kind import GraphStub


@pytest.fixture
def prepare(v1, monkeypatch, tmp_path):
    ns, store, _, sent, _ = v1
    ns['db'] = SimpleNamespace(preview_source_deletion=lambda sid: {'found': True},
                               preview_node_deletion=lambda nid, label: {'found': True, 'id': nid, 'label': label})
    fn = next(node for node in ast.parse(SERVER.read_text(encoding='utf8')).body
              if isinstance(node, ast.FunctionDef) and node.name == 'kb_forget')
    fn.decorator_list = []
    exec(compile(ast.Module(body=[fn], type_ignores=[]), str(SERVER), 'exec'), ns)
    token = current_agent.set(Agent('synthetic', 'admin', 'client', 'high', True))
    try:
        yield ns['kb_forget'], store, sent
    finally:
        current_agent.reset(token)
        store._conn.close()


def test_old_confirm_is_not_authority(prepare, monkeypatch):
    forget, store, sent = prepare
    monkeypatch.delenv('BL_DELETE_FENCE', raising=False)
    with pytest.raises((ValueError, RuntimeError)):
        forget(source_id='s', confirm=True)
    assert not sent and not store.pending_list()


def test_legacy_unsigned_pending_never_sent(prepare):
    _, store, sent = prepare
    pid = store.pending_add('synthetic', 'kb_forget', 's', {'op':'delete','source':{'source_id':'s'}}, None, 'old')
    with pytest.raises((ValueError, RuntimeError)):
        approve_pending_v1(store, pid, lambda k,e: sent.append(e), lambda: ('c','b'), lambda: 'now')
    assert not sent and store.pending_get(pid)['status'] == 'pending'


@pytest.fixture
def operator_key(tmp_path, monkeypatch):
    secret = Ed25519PrivateKey.generate()
    pem = tmp_path / 'operator.pem'
    pem.write_bytes(secret.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                         serialization.NoEncryption()))
    monkeypatch.setenv('BL_DELETE_PRIVATE_KEY_FILE', str(pem))
    return secret


@pytest.mark.parametrize(('target', 'kind'), [('source_id', None), ('entity_id', 'Entity'), ('claim_id', 'Claim')])
@pytest.mark.parametrize('fence_state', ['current', 'advanced', 'missing'])
def test_final_queue_only_command(prepare, operator_key, monkeypatch, tmp_path, target, kind, fence_state):
    forget, store, sent = prepare
    path = tmp_path / 'approval-fence.db'
    Fence.create(path)
    monkeypatch.setenv('BL_DELETE_FENCE', str(path))
    fence = Fence(path)
    generation = fence.snapshot()

    args = {target: 's'}
    preview = forget(**args)['confirmation']
    with pytest.raises(ValueError, match='подтверждение'):
        forget(**{target: 'other'}, confirm=True, confirmation=preview)
    assert not sent and not store.pending_list()

    pending = forget(**args, confirm=True, confirmation=preview)
    pid = pending['pending_approval']
    assert not sent and 'deleted' not in pending and store.approval_job(pid) is None
    row = store.pending_get(pid)
    assert row['status'] == 'pending' and json.loads(row['event_json'])['generation'] == generation

    def approve():
        return approve_pending_v1(store, pid, lambda k, e: sent.append((k, e)), lambda: ('c', 'b'), lambda: 'now')

    if fence_state == 'advanced':
        # An ordinary write advances the same registry and leaves it idle.
        assert fence.apply('neo4j', None, lambda: None) is True
        registry, counter = generation.rsplit(':', 1)
        assert fence.snapshot() == f'{registry}:{int(counter) + 1}'
        with pytest.raises(ValueError, match='^missing or stale deletion preview; request a fresh preview$'):
            approve()
    elif fence_state == 'missing':
        path.unlink()  # Leave BL_DELETE_FENCE configured, but remove its database.
        with pytest.raises(RuntimeError, match='^deletion fence unavailable$'):
            approve()
        assert not path.exists()
    else:
        result = approve()
        assert approve() == result
        assert result['approved'] == pid and result['batch_id'] == 'b'
        assert store.pending_get(pid)['status'] == 'approved'
        job = store.approval_job(pid)
        assert job['state'] == 'acknowledged'
        ((key, event),) = sent
        assert key == 's' and json.loads(job['event_json']) == event
        assert event['generation'] == generation and event['batch_id'] == result['batch_id']
        if kind is not None:
            assert event['delete_kind'] == kind and event['delete_ids'] == ['s']
        else:
            assert 'delete_kind' not in event and event['source'] == {'source_id': 's'}
        verify_event(event, 'graphrag.ingest.v1', key.encode(), operator_key.public_key())
        return

    assert not sent and store.approval_job(pid) is None and store.ledger_get('b') is None
    assert store.pending_get(pid) == row


def test_legacy_untyped_pending_rejected_at_current_cut(prepare, operator_key, monkeypatch):
    from common import delete_authority as authority
    _, store, sent = prepare
    monkeypatch.setattr(authority, 'generation', lambda: 'cut')
    event = {'op': 'delete', 'op_id': 'op', 'agent': 'synthetic', 'generation': 'cut', 'delete_ids': ['shared']}
    pid = store.pending_add('synthetic', 'kb_forget', 'shared', event, None, 'legacy untyped node deletion')
    with pytest.raises(ValueError):
        approve_pending_v1(store, pid, lambda k, e: sent.append(e), lambda: ('c', 'b'), lambda: 'now')
    assert not sent and store.approval_job(pid) is None and store.pending_get(pid)['status'] == 'pending'


@pytest.fixture
def graph_preview(prepare, v1, monkeypatch):
    from common import delete_authority as authority
    monkeypatch.setattr(authority, 'generation', lambda: 'cut')
    db = DB.__new__(DB)
    db.neo4j = GraphStub()
    v1[0]['db'] = db
    return prepare


@pytest.mark.parametrize('args', [dict(entity_id='only-claim'), dict(claim_id='only-entity'),
                                  dict(entity_id='only-dual'), dict(claim_id='only-dual')])
def test_preview_does_not_accept_wrong_or_ambiguous_label(graph_preview, args):
    forget, store, sent = graph_preview
    with pytest.raises(ValueError, match='цель не найдена'):
        forget(**args)
    assert not sent and not store.pending_list()


def test_confirmation_for_same_id_cannot_be_used_for_other_kind(graph_preview):
    forget, store, sent = graph_preview
    entity = forget(entity_id='shared')
    claim = forget(claim_id='shared')
    with pytest.raises(ValueError, match='подтверждение'):
        forget(claim_id='shared', confirm=True, confirmation=entity['confirmation'])
    assert not sent and not store.pending_list()
    assert entity['preview'] == {'found': True, 'id': 'shared', 'label': 'Entity'}
    assert claim['preview'] == {'found': True, 'id': 'shared', 'label': 'Claim'}
