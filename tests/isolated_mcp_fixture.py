"""I22: real server/ASGI with synthetic transports; no services or sockets."""

import builtins
import io
import json
import os
import socket
import sqlite3
import sys
import threading
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from types import SimpleNamespace

import pytest

from common import read_clickhouse, read_neo4j
from common.deletion_fence import Fence
from common.isolated_query import decode_request
from common.read_port_lab import ReadPort
from isolated_kafka_fixture import TOPICS, _NoWaitEvent, _ReplyBroker, wire
from offline_sockets import _block_sockets
from revocation_helpers import _load_mcp_source, _portal_options, _stub
from test_role_clients import _Client
from test_role_mcp_reads import CHUNK, CLAIM, ENTITY, PACK, VECTOR, _Drivers

PROFILES = {'viewer': 'read', 'editor': 'write', 'admin': 'admin'}
TOKENS = {name: f'synthetic-i22-{name}' for name in PROFILES}
PERSONAL = dict(id=CLAIM, title='Synthetic personal claim', source_uri=None, text='I22 personal marker')
PATTERN = dict(id='i22-pattern', kind='pattern', name='Synthetic pattern', payload={'mark': 'i22'}, score=1.0)
BATCH_ID = 'i22-batch'
BATCH = dict(chunk_ids=[CHUNK, 'i22-failed-chunk'], entity_ids=[ENTITY],
             claim_ids=[CLAIM, 'i22-pending-claim'], agent='editor', failed=1)


class _Projections(_Drivers):
    empty_chunks = False
    lose_chunks = False

    def _graph(self, query, **params):
        reply = super()._graph(query, **params)
        if query == read_neo4j._FETCH and CLAIM in params['ids']:
            rows = [*reply.data(), dict(PERSONAL, origin='human')]
            return SimpleNamespace(data=lambda: rows)
        return reply

    def _chunks(self, query, *, parameters=None):
        reply = super()._chunks(query, parameters=parameters)
        if query == read_clickhouse._FETCH_SQL:
            if self.lose_chunks:
                raise TimeoutError('synthetic lost projection')
            if self.empty_chunks:
                reply.result_rows = []
        return reply


class IsolatedLab:
    def __init__(self, path):
        self.path = path
        self.old_l1 = path / 'legacy-l1.sqlite'
        self.fence = path / 'fence.sqlite'
        Fence.create(self.fence)
        self.generation = Fence(self.fence).snapshot()
        self.legacy = []
        self.channels = []
        self.ipc = []
        self.fail = set()
        self.published = []
        self.pids = 4100
        self.direct_db = _Projections()
        self.reader_db = _Projections()
        self.pool = None
        self.kafka = None

    def call(self, channel, op, args):
        self.ipc.append((channel, op, deepcopy(args)))
        if (channel, op) in self.fail:
            raise TimeoutError('synthetic IPC unavailable')
        if channel == 'read-mcp':
            result = self.read_port.call('mcp', op, args)
            # Set-valued results are arrays after IPC serialization.
            return sorted(result) if isinstance(result, set) else result
        if channel == 'state':
            if op == 'search_patterns':
                # The state service accepts more than the projection port. Do
                # not enforce the MCP ceiling in the state stand-in.
                assert args.keys() == {'vector', 'pack', 'limit'}
                assert args['vector'] == VECTOR and args['pack'] == PACK
                assert type(args['limit']) is int and 1 <= args['limit'] <= 1024
                return [deepcopy(PATTERN)]
            if op == 'batch_status':
                assert args.keys() == {'batch_id'}
                return deepcopy(BATCH) if args['batch_id'] == BATCH_ID else None
        if channel in ('editor', 'admin') and op == 'submit':
            self.pids += 1
            return self.pids
        raise PermissionError(f'unexpected synthetic IPC operation: {channel}/{op}')

    def profiles(self, *, changed=None):
        profiles = {name: dict(token_env=f'I22_{name.upper()}', scope=scope, approval='queue',
                               trust='low', share_personal=(name != 'viewer'))
                    for name, scope in PROFILES.items()}
        if changed:
            name, approval = changed
            profiles[name]['approval'] = approval
        (self.path / 'agents.yaml').write_text(json.dumps({'agents': profiles}), encoding='utf-8')

    def assert_no_legacy(self):
        assert self.legacy == [], f'legacy access: {self.legacy}; queries: {self.direct_db.calls}'
        assert not self.direct_db.calls
        assert not self.old_l1.exists()
        assert self.published == []

    def load_server(self):
        server = _load_mcp_source('server')
        self.pool = getattr(getattr(server, 'orch', None), '_pool', None)
        if self.kafka is not None:
            self.kafka.orch = server.orch
            self.kafka.assign(0)
        return server

    def enable_search_kafka(self, monkeypatch):
        broker = self.kafka = _ReplyBroker()
        accepted = {}
        orch = sys.modules['orchestrator']
        monkeypatch.setenv('READ_MODE', 'kafka')
        monkeypatch.setattr(orch, 'Producer', lambda _config: broker)
        monkeypatch.setattr(orch, 'Consumer', lambda _config: broker.consumer)
        monkeypatch.setattr(orch.threading, 'Event', _NoWaitEvent)

        def encode(reply):
            # The existing broker derives the projection from the request topic.
            backend = reply['backend']
            (raw,) = [raw for topic, key, raw in broker.sent
                      if topic == TOPICS[backend] and key == reply['correlation_id'].encode()]
            try:
                event = decode_request(raw, backend=backend, dimension=len(VECTOR))
            except ValueError:
                return ()  # Like the responder, drop invalid requests before the driver.
            accepted[backend] = event
            if backend == 'neo4j':
                rows = read_neo4j.handle_query(self.reader_db.neo4j, event)
            else:
                rows = read_clickhouse.handle_query(self.reader_db.ch, event)
            return (wire({**reply, 'items': rows}),)

        broker.encode_replies = encode
        return broker, accepted

    @contextmanager
    def clients(self):
        server = self.load_server()
        with ExitStack() as stack:
            clients = {}
            for name in PROFILES:
                client = _Client(server.app, base_url='http://localhost:8765', backend_options=_portal_options(),
                                 headers={'Authorization': f'Bearer {TOKENS[name]}',
                                          'Accept': 'application/json, text/event-stream'})
                if name == 'viewer':
                    stack.enter_context(client)  # One real lifespan for all three clients.
                else:
                    client.portal = clients['viewer'].portal
                    stack.callback(client.close)
                client.connect_mcp()
                clients[name] = client
            assert len({client.headers['Mcp-Session-Id'] for client in clients.values()}) == len(PROFILES)
            yield clients


@pytest.fixture
def isolated_lab(monkeypatch, tmp_path):
    # FastMCP Settings looks for .env in cwd; never start it in the checkout.
    monkeypatch.chdir(tmp_path)
    _block_sockets(monkeypatch)
    if sys.platform == 'win32':  # IOCP portal needs no socketpair (not even loopback).
        monkeypatch.setattr(socket, 'socketpair', _blocked)
    lab = IsolatedLab(tmp_path)
    lab.profiles()
    packs = tmp_path / 'packs'
    packs.mkdir()
    for key, value in dict(
        BL_PERSONAL_ISOLATED='1', AGENTS_CONFIG=str(tmp_path / 'agents.yaml'),
        PACKS_DIR=str(packs), SQLITE_PATH=str(lab.old_l1), BL_DELETE_FENCE=str(lab.fence),
        BL_KAFKA_TLS_DIR=str(tmp_path), KAFKA_BOOTSTRAP_SERVERS='synthetic.invalid:1',
        OLLAMA_URL='http://synthetic.invalid', NEO4J_URI='bolt://synthetic.invalid:1',
        NEO4J_USER='synthetic', NEO4J_PASSWORD='', CLICKHOUSE_HOST='synthetic.invalid',
        CLICKHOUSE_USER='synthetic', CLICKHOUSE_PASSWORD='', EMBED_MODEL='synthetic-embedder',
        EMBED_DIM='4', READ_MODE='direct', QUERY_TIMEOUT_MS='3000', FETCH_MAX_IDS='5',
        SEARCH_MAX_RESULTS='8', SEARCH_SNIPPET_CHARS='200', SEARCH_TOTAL_CHARS='4000',
        SEARCH_FLOORS='chunk=0.50,entity=0.70,claim=0.70,l1=0.70',
        SEARCH_STRONG='chunk=0.575,entity=0.78,claim=0.78,l1=0.80', RRF_K='20',
        **{f'I22_{name.upper()}': token for name, token in TOKENS.items()},
    ).items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv('BL_DELETE_PRIVATE_KEY_FILE', raising=False)
    monkeypatch.delenv('BL_DELETE_PUBLIC_KEY_FILE', raising=False)

    def observe(label, target):
        def observed(*args, **kwargs):
            lab.legacy.append(label)
            return target(*args, **kwargs)
        return observed

    def publish(topic, **_kwargs):
        lab.published.append(topic)
        _blocked()

    # The legacy route is callable against separate projections for a behavioral
    # RED, but every entry (including caught failures) is visible to the test.
    _stub(monkeypatch, 'neo4j', GraphDatabase=SimpleNamespace(
        driver=observe('neo4j.driver', lambda *_a, **_kw: lab.direct_db.neo4j)))
    _stub(monkeypatch, 'clickhouse_connect', common=SimpleNamespace(set_setting=lambda *_: None),
          get_client=observe('clickhouse.get_client', lambda **_: lab.direct_db.ch))
    _stub(monkeypatch, 'confluent_kafka',
          Producer=lambda _: SimpleNamespace(produce=publish, flush=_blocked, list_topics=_blocked),
          Consumer=lambda _: SimpleNamespace(subscribe=lambda *_a, **_kw: None, poll=_blocked))
    _stub(monkeypatch, 'common.embeddings', check_model_digest=lambda *_: None,
          Embedder=lambda **_: SimpleNamespace(embed_one=lambda _text: VECTOR.copy()))
    _stub(monkeypatch, 'chunking', chunk_document=_blocked, detect_lang=_blocked)
    _stub(monkeypatch, 'dlq_watcher', start_thread=observe('DLQ.start_thread', lambda **_: None))
    monkeypatch.setattr(read_clickhouse, '_df_cache', {})

    db = _load_mcp_source('db')
    # No caller-side constructor is used by the synthetic trusted reader.
    reader = db.DB.__new__(db.DB)
    reader.neo4j, reader.ch = lab.reader_db.neo4j, lab.reader_db.ch
    lab.read_port = ReadPort(reader, dimension=len(VECTOR))
    monkeypatch.setattr(db.DB, '__init__', observe('DB.__init__', db.DB.__init__))
    monkeypatch.setitem(sys.modules, 'db', db)
    l1 = _load_mcp_source('l1')
    monkeypatch.setattr(l1.L1Store, '__init__', observe('L1Store.__init__', l1.L1Store.__init__))
    monkeypatch.setitem(sys.modules, 'l1', l1)

    original_connect, connections = sqlite3.connect, []
    fence_uri = lab.fence.as_uri()
    old_uri = lab.old_l1.as_uri()
    old_path = os.path.normcase(str(lab.old_l1))

    def watch_file_open(label, target):
        def watched(file, *args, **kwargs):
            if not isinstance(file, int) and os.path.normcase(os.path.abspath(os.fsdecode(file))) == old_path:
                lab.legacy.append(label)
            return target(file, *args, **kwargs)
        return watched

    for module in (builtins, io, os):
        monkeypatch.setattr(module, 'open', watch_file_open(f'{module.__name__}.open (legacy L1)', module.open))

    def connect(database, *args, **kwargs):
        path = os.fspath(database)
        if path in {f'{fence_uri}?mode=ro', f'{fence_uri}?mode=rw'}:
            return original_connect(database, *args, **kwargs)
        lab.legacy.append('sqlite3.connect (outside Fence)')
        assert path in {str(lab.old_l1), f'{old_uri}?mode=ro'}, 'non-lab SQLite path'
        conn = original_connect(database, *args, **kwargs)
        connections.append(conn)
        return conn

    monkeypatch.setattr(sqlite3, 'connect', connect)
    orch = _load_mcp_source('orchestrator')
    orch.threading = SimpleNamespace(Event=threading.Event, Lock=threading.Lock,
                                     Thread=lambda **_: SimpleNamespace(start=lambda: None))
    monkeypatch.setitem(sys.modules, 'orchestrator', orch)

    from common import isolated_ipc

    class Client:
        def __init__(self, channel, *, timeout=None):
            self.channel = channel
            lab.channels.append(channel)

        def call(self, op, args):
            return lab.call(self.channel, op, args)

    monkeypatch.setattr(isolated_ipc, 'Client', Client)
    # Bind the real adapter to this lab's orchestrator, even if another test
    # imported the normal module before the offline constructors were installed.
    monkeypatch.setitem(sys.modules, 'isolated_mcp', _load_mcp_source('isolated_mcp'))
    try:
        yield lab
    finally:
        if lab.pool is not None:
            lab.pool.shutdown(wait=True)
        for conn in connections:
            conn.close()


def _blocked(*_args, **_kwargs):
    raise AssertionError('unexpected external operation in isolated MCP test')
