import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from common import destructive

TOPIC = 'graphrag.ingest.v1'


@pytest.mark.parametrize('bad', [
    {}, {'op': 'delete'}, {'op': 'delete', 'source': {'source_id': ''}},
    {'op': 'delete', 'source': {'source_id': 'a'}, 'delete_ids': ['b'], 'delete_kind': 'Entity'},
    {'op': 'delete', 'delete_ids': ['a'], 'delete_kind': 'Entity', 'chunks': [{}]},
    {'op': 'upsert', 'delete_ids': ['a'], 'delete_kind': 'Claim'}, {'op': 'upsert', 'delete_relations': []},
    {'delete_relations': [{'from': 'a', 'rel': 'IS', 'to': 'b'}], 'relations': [{}]},
    {'op': 'delete', 'delete_relations': [{'from': 'a', 'rel': 'IS', 'to': 'b'}]},
    {'op': 'delete', 'delete_ids': [False], 'delete_kind': 'Entity'},
    {'op': 'delete', 'delete_ids': ['same', 'same'], 'delete_kind': 'Claim'},
    {'op': 'delete', 'delete_ids': ['node']},
    {'op': 'delete', 'delete_ids': ['node'], 'delete_kind': ['Entity', 'Claim']},
    {'op': 'delete', 'delete_ids': ['node'], 'delete_kind': 'Source'},
    {'op': 'delete', 'delete_ids': ['node'], 'delete_kind': 'entity'},
])
def test_ambiguous_commands_are_not_permits(bad):
    secret = Ed25519PrivateKey.generate()
    body = destructive.sign_event(dict(bad, op_id='command', generation='generation'), TOPIC, b'k', secret)
    with pytest.raises(ValueError):
        destructive.permit_for(body, TOPIC, b'k')


@pytest.mark.parametrize('target', [
    {'op': 'delete', 'source': {'source_id': 's'}},
    {'op': 'delete', 'delete_ids': ['node'], 'delete_kind': 'Entity'},
    {'op': 'delete', 'delete_ids': ['node'], 'delete_kind': 'Claim'},
    {'delete_relations': [{'from': 'a', 'rel': 'IS', 'to': 'b'}]},
])
def test_permit_identity_binds_destination_and_generation(target):
    secret = Ed25519PrivateKey.generate()
    body = destructive.sign_event(dict(target, op_id='command', generation='generation'), TOPIC, b'k', secret)
    permit = destructive.permit_for(body, TOPIC, b'k')
    assert permit['op_id'] == 'command' and permit['generation'] == 'generation'
    assert len(permit['digest']) == 64
    assert permit['digest'] != destructive.permit_for(body, TOPIC, b'other')['digest']
    for key in ('op_id', 'generation'):
        with pytest.raises(ValueError):
            destructive.permit_for({**body, key: ''}, TOPIC, b'k')


def test_permit_and_signature_bind_delete_kind():
    secret = Ed25519PrivateKey.generate()
    target = {'op': 'delete', 'op_id': 'command', 'generation': 'cut', 'delete_ids': ['node']}
    entity = destructive.sign_event(dict(target, delete_kind='Entity'), TOPIC, b'k', secret)
    claim = destructive.sign_event(dict(target, delete_kind='Claim'), TOPIC, b'k', secret)
    assert destructive.permit_for(entity, TOPIC, b'k') != destructive.permit_for(claim, TOPIC, b'k')
    with pytest.raises(ValueError, match='подпись'):
        destructive.verify_event(dict(entity, delete_kind='Claim'), TOPIC, b'k', secret.public_key())
