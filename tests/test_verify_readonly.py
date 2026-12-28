"""BL-022: exercise CLI in a subprocess, never invoke Docker or a real DB."""
import os
import shutil
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize('command', ['count', 'list'])
@pytest.mark.parametrize('schema', ['missing', 'old', 'valid'])
def test_readonly_failure_journal(tmp_path, command, schema):
    path = tmp_path / 'journal #1.db'
    if schema != 'missing':
        with closing(sqlite3.connect(path)) as db:
            db.execute('CREATE TABLE marker(id integer)')
            if schema == 'valid':
                db.execute('CREATE TABLE ingest_failures(batch_id, item_id, error, failed_at, summary, resolved_at, resolution)')
                db.executemany('INSERT INTO ingest_failures(resolved_at) VALUES (?)', [(None,), ('done',)])
            db.commit()
    before = {p.name: p.read_bytes() for p in tmp_path.iterdir()}
    result = subprocess.run([sys.executable, '-B', 'scripts/failures.py', command], cwd=ROOT,
                            env=dict(os.environ, SQLITE_PATH=str(path), PYTHONPATH=str(ROOT / 'mcp'),
                                     PYTHONIOENCODING='utf8'), capture_output=True, encoding='utf8', timeout=15)
    assert {p.name: p.read_bytes() for p in tmp_path.iterdir()} == before
    if schema == 'valid':
        assert result.returncode == 0, result.stderr
        assert result.stdout.splitlines()[0].endswith('1')
    else:
        assert result.returncode != 0 and not result.stdout
        assert 'journal unavailable' in result.stderr


@pytest.mark.parametrize('runtime', ['inference compute id=cpu library=cpu', 'library=cuda', 'unknown'])
def test_logs_alone_never_prove_gpu_placement(runtime):
    bash = shutil.which('bash')
    if not bash:
        pytest.skip('bash unavailable')
    source = (ROOT / 'scripts/verify.sh').read_text(encoding='utf8')
    section = source.split('echo "== Ollama =="')[1].split('echo "== MCP =="')[0]
    stub = '''
docker() { echo "$RUNTIME"; }
curl() { return 1; }
ok() { echo "$1"; }
bad() { echo "$1"; }
EMBED_MODEL=bge-m3
EMBED_MODEL_DIGEST=''
'''
    result = subprocess.run([bash, '--noprofile', '--norc', '-s'], input=stub+section, capture_output=True,
                            encoding='utf8', env=dict(os.environ, RUNTIME=runtime, BASH_ENV=''), timeout=10)
    assert result.returncode == 0, result.stderr
    assert 'GPU задействован' not in result.stdout
    assert 'GPU не подтверждён' in result.stdout
