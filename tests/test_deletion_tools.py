import runpy
import sqlite3
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from common import delete_authority
from common.deletion_fence import Fence
from scripts import inject, enrich_graph


def test_readonly_preview(tmp_path, monkeypatch):
    p = tmp_path / 'generation #1.db'
    Fence.create(p)
    expected = Fence(p).snapshot()
    monkeypatch.setenv('BL_DELETE_FENCE', str(p))
    connect = sqlite3.connect
    def ro(database, **kwargs):
        assert database.endswith('?mode=ro') and kwargs['uri']
        return connect(database, **kwargs)
    monkeypatch.setattr(sqlite3, 'connect', ro)
    assert delete_authority.generation() == expected


@pytest.mark.parametrize('bad', [{'op':'delete'}, {'delete_ids':['one']}, {'delete_relations':[]}, {'delete_signature':'x'}])
def test_import_only(bad):
    with pytest.raises(ValueError, match='upsert'):
        inject.validate({'source':{'uri':'synthetic://s'}, **bad}, 1, 's')


def test_enrich_preflight_rejects_whole_batch(monkeypatch):
    producer = Mock()
    monkeypatch.setattr(enrich_graph, 'Producer', producer)
    with pytest.raises(ValueError, match='operator'):
        enrich_graph.publish([{'relations':[]}, {'delete_relations':[{'from':'a','rel':'R','to':'b'}]}])
    producer.assert_not_called()


def test_repack_refused_before_any_publish(monkeypatch, tmp_path):
    from test_maintenance_delivery import run_enrich
    ch = Mock()
    producer = Mock()
    with pytest.raises(SystemExit, match='repack disabled'):
        run_enrich(monkeypatch, tmp_path, ch, producer)
    ch.command.assert_not_called()
    producer.assert_not_called()


def test_revert_stops_before_database(monkeypatch):
    from pathlib import Path
    path = Path(__file__).resolve().parents[1] / 'scripts/agent_writes.py'
    monkeypatch.setattr(sys, 'argv', [str(path), 'revert', '--agent', 'test', '--apply'])
    db = Mock(side_effect=AssertionError('unexpected db connection'))
    monkeypatch.setitem(sys.modules, 'db', SimpleNamespace(DB=db))
    with pytest.raises(SystemExit, match='operator'):
        runpy.run_path(str(path), run_name='__main__')
    db.assert_not_called()
