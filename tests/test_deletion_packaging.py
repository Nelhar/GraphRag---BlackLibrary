"""The shared Kafka worker imports verification even in the enrichment image."""
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize('requirements', [
    'tests/requirements.txt', 'mcp/requirements.txt',
    'workers/requirements-neo4j.txt', 'workers/requirements-clickhouse.txt',
    'workers/requirements-enrich.txt',
])
def test_signature_dependency_is_requested_not_only_constrained(requirements):
    packages = (ROOT / requirements).read_text(encoding='utf-8').splitlines()
    assert 'cryptography' in packages
    assert any(line.startswith('cryptography==') for line in
               (ROOT / 'constraints.txt').read_text(encoding='utf-8').splitlines())
