"""Static access contract of the optional deletion-lab Compose overlay."""
from pathlib import Path

import yaml


OVERLAY = Path(__file__).resolve().parents[1] / 'compose.deletion-lab.yaml'
PROJECTIONS = ('worker-neo4j', 'worker-clickhouse')
PRIVATE = 'BL_DELETE_PRIVATE_KEY_FILE'
PUBLIC = 'BL_DELETE_PUBLIC_KEY_FILE'
FENCE = 'BL_DELETE_FENCE'


def _overlay():
    return yaml.safe_load(OVERLAY.read_text(encoding='utf-8')) if OVERLAY.is_file() else {}


def test_deletion_key_grants_separate_signer_from_projections():
    services = _overlay().get('services', {})
    key_grants = {
        name: {key: value for key, value in service.get('environment', {}).items()
               if key in (PRIVATE, PUBLIC)}
        for name, service in services.items()
    }
    assert {name: grant for name, grant in key_grants.items() if grant} == {
        'bl-approve': {PRIVATE: '/run/bl-delete/private.pem'},
        **{name: {PUBLIC: '/run/bl-delete/public.pem'} for name in PROJECTIONS},
    }

    def mount(host_var, path):
        return {
            'type': 'bind',
            'source': '${' + host_var + ':?set ' + host_var + '}',
            'target': path,
            'read_only': True,
            'bind': {'create_host_path': False},
        }

    # The overlay adds only these file binds, in particular none to MCP or import.
    binds = {
        name: [item for item in service.get('volumes', []) if item['type'] == 'bind']
        for name, service in services.items()
    }
    assert {name: entries for name, entries in binds.items() if entries} == {
        'bl-approve': [mount('BL_DELETE_PRIVATE_KEY_HOST_FILE', '/run/bl-delete/private.pem')],
        **{name: [mount('BL_DELETE_PUBLIC_KEY_HOST_FILE', '/run/bl-delete/public.pem')]
           for name in PROJECTIONS},
    }


def test_deletion_fence_is_shared_only_by_its_readers_and_writers():
    overlay = _overlay()
    assert overlay.get('volumes') == {'deletion_fence': {}}
    assert set(overlay) == {'services', 'volumes'}
    read_only = {'mcp': True, 'bl-approve': True, **dict.fromkeys(PROJECTIONS, False)}
    assert set(overlay['services']) == set(read_only)
    for name, service in overlay['services'].items():
        # No entrypoint, command, dependency or extra service to initialize the fence.
        assert set(service) == {'environment', 'volumes'}, name
        assert service['environment'][FENCE] == '/fence/authority.db', name
        key_vars = {'mcp': set(), 'bl-approve': {PRIVATE}}
        assert set(service['environment']) == {FENCE} | key_vars.get(name, {PUBLIC}), name
        assert [item for item in service['volumes'] if item['type'] != 'bind'] == [{
            'type': 'volume',
            'source': 'deletion_fence',
            'target': '/fence',
            'read_only': read_only[name],
            'volume': {'nocopy': True},
        }], name
