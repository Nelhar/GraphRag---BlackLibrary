"""I22-02: isolated Personal through real Bearer + FastMCP, offline."""

import json
from collections import Counter

import pytest

from common.deletion_fence import Fence
from isolated_kafka_fixture import REPLY, TIMEOUT_MS, TOPICS
from isolated_mcp_fixture import BATCH, BATCH_ID, PATTERN, PERSONAL, isolated_lab
from test_role_clients import READ_TOOLS, WRITE_TOOLS, _reply, _tool_data
from test_role_mcp_reads import (CHUNK, CHUNK_FETCH, CHUNK_HIT, CLAIM, ENTITY, ENTITY_HIT, GRAPH_FETCH, PACK,
                                 SOURCE, SOURCE_PREVIEW, STATS, VECTOR)

IDS = [ENTITY, CHUNK, CLAIM]
CLAIM_ARGS = {'text': 'I22 synthetic queued claim', 'origin': 'llm'}
TARGET = {'source_id': SOURCE}
PREVIEW = ('read-mcp', 'preview_source_deletion', TARGET)


def _deny(response):
    result = _reply(response)
    assert result.get('isError') is True, result
    assert 'structuredContent' not in result, result


def _fetch_trace(calls):
    assert Counter((channel, op, args.get('backend')) for channel, op, args in calls) == Counter({
        ('read-mcp', 'fetch', 'neo4j'): 1, ('read-mcp', 'fetch', 'clickhouse'): 1,
    }), calls
    for _, _, args in calls:
        assert args == {'backend': args['backend'], 'ids': IDS}


def test_isolated_startup_does_not_open_db_l1_or_start_dlq(isolated_lab):
    with isolated_lab.clients() as clients:
        tools = _reply(clients['viewer'].rpc('tools/list', {}))['tools']
        assert 'kb_fetch' in {tool['name'] for tool in tools}
    isolated_lab.assert_no_legacy()


@pytest.mark.parametrize('name', ['editor', 'admin'])
@pytest.mark.parametrize('approval', ['client', 'elicit'])
def test_isolated_startup_refuses_writing_profile_without_queue(isolated_lab, name, approval):
    lab = isolated_lab
    lab.profiles(changed=(name, approval))
    with pytest.raises((ValueError, RuntimeError), match=r'(?i)queue|approval|очеред|согласован'):
        lab.load_server()
    lab.assert_no_legacy()
    assert lab.ipc == []


def test_fetch_uses_two_named_projections_and_preserves_profile_visibility(isolated_lab):
    lab = isolated_lab
    graph = {key: value for key, value in GRAPH_FETCH.items() if key != 'origin'}
    with lab.clients() as clients:
        checkpoints = []
        for name in ('viewer', 'editor', 'viewer', 'admin'):
            start = len(lab.ipc)
            rows = _tool_data(clients[name].tool('kb_fetch', {'ids': IDS}), rows=True)
            expected = [graph, CHUNK_FETCH] if name == 'viewer' else [graph, CHUNK_FETCH, PERSONAL]
            assert sorted(rows, key=lambda row: row['id']) == sorted(expected, key=lambda row: row['id'])
            checkpoints.append(lab.ipc[start:])
    for calls in checkpoints:
        _fetch_trace(calls)
    lab.assert_no_legacy()


def test_fetch_distinguishes_empty_branch_from_lost_branch_without_releasing_partial_data(isolated_lab):
    lab = isolated_lab
    with lab.clients() as clients:
        client = clients['viewer']
        start = len(lab.ipc)
        lab.reader_db.empty_chunks = lab.direct_db.empty_chunks = True
        response = client.tool('kb_fetch', {'ids': IDS})
        graph = {key: value for key, value in GRAPH_FETCH.items() if key != 'origin'}
        assert _tool_data(response, rows=True) == [graph]
        empty_calls = lab.ipc[start:]

        start = len(lab.ipc)
        lab.reader_db.lose_chunks = lab.direct_db.lose_chunks = True
        response = client.tool('kb_fetch', {'ids': IDS})
        _deny(response)
        assert graph['text'] not in response.text
        _fetch_trace(empty_calls)
        _fetch_trace(lab.ipc[start:])
        lab.assert_no_legacy()


def test_stats_uses_read_ipc_and_fails_closed_when_unavailable(isolated_lab):
    lab = isolated_lab
    with lab.clients() as clients:
        client = clients['viewer']
        start = len(lab.ipc)
        assert _tool_data(client.tool('kb_stats', {})) == {**STATS, 'packs': []}
        lab.fail.add(('read-mcp', 'stats'))
        _deny(client.tool('kb_stats', {}))
    assert lab.ipc[start:] == [('read-mcp', 'stats', {})] * 2
    lab.assert_no_legacy()


def test_search_uses_state_patterns_and_both_named_projections(isolated_lab):
    lab = isolated_lab
    with lab.clients() as clients:
        start = len(lab.ipc)
        data = _tool_data(clients['viewer'].tool('kb_search', {'query': 'fixture', 'packs': [PACK], 'limit': 4}))
    assert data['degraded'] == []
    assert {row['id'] for row in data['items']} == {PATTERN['id'], ENTITY, CHUNK}
    patterns = ('state', 'search_patterns', {'vector': VECTOR, 'pack': PACK, 'limit': 4})
    calls = lab.ipc[start:]
    assert calls.count(patterns) == 1
    queries = [call for call in calls if call != patterns]
    assert Counter((channel, op, args['backend']) for channel, op, args in queries) == Counter({
        ('read-mcp', 'search', 'neo4j'): 1, ('read-mcp', 'search', 'clickhouse'): 1,
    })
    for _, _, args in queries:
        assert args == dict(backend=args['backend'], query_embedding=VECTOR, query_text='fixture',
                            packs=[PACK], limit=4, filters={'kind': [], 'lang': None})
    lab.assert_no_legacy()


@pytest.mark.parametrize('mode', ['direct', 'kafka'])
@pytest.mark.parametrize(('configured', 'requested', 'effective'), [
    pytest.param(12, 9, 8, id='above-port-cap'),
    pytest.param(12, 8, 8, id='at-port-cap'),
    pytest.param(3, 9, 3, id='lower-config-cap'),
])
def test_search_applies_limit_before_state_and_both_projections(isolated_lab, monkeypatch, mode,
                                                               configured, requested, effective):
    lab = isolated_lab
    monkeypatch.setenv('SEARCH_MAX_RESULTS', str(configured))
    if mode == 'kafka':
        broker, accepted = lab.enable_search_kafka(monkeypatch)
    kinds = ['concept', 'chunk']
    with lab.clients() as clients:
        data = _tool_data(clients['viewer'].tool('kb_search', {
            'query': 'fixture', 'packs': [PACK], 'kinds': kinds, 'limit': requested,
        }))

    (channel, op, state), *reads = lab.ipc
    assert (channel, op) == ('state', 'search_patterns')
    assert state == {'vector': VECTOR, 'pack': PACK, 'limit': state['limit']}
    if mode == 'direct':
        assert Counter((ch, op, args['backend']) for ch, op, args in reads) == Counter({
            ('read-mcp', 'search', backend): 1 for backend in TOPICS
        })
        branches = {args['backend']: {k: v for k, v in args.items() if k != 'backend'}
                    for _, _, args in reads}
    else:
        assert reads == []  # No direct fallback or parallel IPC reads.
        assert Counter(topic for topic, _, _ in broker.sent) == Counter(TOPICS.values())
        events = {topic: json.loads(raw) for topic, _, raw in broker.sent}
        envelope = {'v', 'correlation_id', 'ts', 'reply_to', 'deadline_ms', 'op'}
        branches = {backend: {k: v for k, v in events[topic].items() if k not in envelope}
                    for backend, topic in TOPICS.items()}
        for topic, key, _ in broker.sent:
            event = events[topic]
            assert (event['v'], event['op'], event['reply_to'], event['deadline_ms']) == (1, 'search', REPLY, TIMEOUT_MS)
            assert key == event['correlation_id'].encode()

    for fields in branches.values():
        assert fields == dict(query_embedding=VECTOR, query_text='fixture', packs=[PACK], limit=fields['limit'],
                              filters={'kind': kinds, 'lang': None})
    limits = {'state': state['limit'], **{backend: args['limit'] for backend, args in branches.items()}}
    ids = sorted(row['id'] for row in data['items'])
    assert (limits, data['degraded'], ids) == (
        {'state': effective, **dict.fromkeys(TOPICS, effective)}, [], sorted([PATTERN['id'], ENTITY, CHUNK]),
    ), f'limits={limits}, degraded={data["degraded"]}, items={ids}'
    snippets = {row['id']: row['snippet'] for row in data['items']}
    assert json.loads(snippets[PATTERN['id']]) == PATTERN['payload']
    assert (snippets[ENTITY], snippets[CHUNK]) == (ENTITY_HIT['snippet'], CHUNK_HIT['snippet'])
    if mode == 'kafka':
        assert accepted == {backend: events[topic] for backend, topic in TOPICS.items()}
        assert Counter((r['backend'], r['status']) for r in map(json.loads, broker.consumer.polled)) == Counter({
            (backend, 'ok'): 1 for backend in TOPICS
        })
    lab.assert_no_legacy()


def test_neighbors_uses_only_the_named_graph_projection(isolated_lab):
    lab = isolated_lab
    with lab.clients() as clients:
        start = len(lab.ipc)
        result = _tool_data(clients['editor'].tool('kb_neighbors', {'id': ENTITY, 'rels': ['ABOUT']}))
    assert result == {'edges': [dict(id=CLAIM, kind='claim', name='Fixture claim', dir='in', rel='ABOUT', w=0.7)]}
    assert lab.ipc[start:] == [
        ('read-mcp', 'neighbors', dict(backend='neo4j', id=ENTITY, depth=1, rels=['ABOUT'], limit=60)),
    ]
    lab.assert_no_legacy()


@pytest.mark.parametrize('batch_id', [BATCH_ID, 'i22-missing-batch'])
def test_ingest_status_uses_state_and_named_existence_checks(isolated_lab, batch_id):
    lab = isolated_lab
    expected_calls = [('state', 'batch_status', {'batch_id': batch_id})]
    with lab.clients() as clients:
        start = len(lab.ipc)
        response = clients['viewer'].tool('kb_ingest_status', {'batch_id': batch_id})
        if batch_id == BATCH_ID:
            assert _tool_data(response) == dict(batch_id=BATCH_ID, agent='editor', done=3, pending=1, failed=1)
            expected_calls += [
                ('read-mcp', 'existing_chunk_ids', {'ids': BATCH['chunk_ids']}),
                ('read-mcp', 'existing_entity_claim_ids', {'ids': BATCH['entity_ids'] + BATCH['claim_ids']}),
            ]
        else:
            _deny(response)
    calls = lab.ipc[start:]
    assert len(calls) == len(expected_calls) and all(call in calls for call in expected_calls), calls
    lab.assert_no_legacy()


def _assert_submit(call, profile, tool, key):
    channel, op, args = call
    assert (channel, op) == (profile, 'submit')
    assert args.keys() == {'tool', 'key', 'event', 'ledger'}
    assert (args['tool'], args['key']) == (tool, key)
    assert not {'agent', 'preview', 'signature', 'delete_signature'}.intersection(args['event'])
    return args['event'], args['ledger']


@pytest.mark.parametrize('profile', ['editor', 'admin'])
@pytest.mark.parametrize('read_only', [pytest.param(True, id='reads'), pytest.param(False, id='writes')])
def test_tools_list_advertises_idempotence_only_for_reads(isolated_lab, profile, read_only):
    lab = isolated_lab
    with lab.clients() as clients:
        tools = _reply(clients[profile].rpc('tools/list', {}))['tools']
    assert lab.ipc == []
    lab.assert_no_legacy()

    # Submission may already have created a request when its reply is lost;
    # replaying the same call can queue a second request, including a deletion.
    expected = READ_TOOLS if read_only else WRITE_TOOLS | ({'kb_forget'} if profile == 'admin' else set())
    hints = {tool['name']: tool.get('annotations', {}).get('idempotentHint') for tool in tools}
    incorrect = {name: hints.get(name) for name in sorted(expected) if hints.get(name) is not read_only}
    assert incorrect == {}, f'expected explicit idempotentHint={read_only}: {incorrect}'


def test_submit_is_bound_to_profile_and_does_not_let_mcp_decide(isolated_lab):
    lab = isolated_lab
    with lab.clients() as clients:
        viewer, editor, admin = (clients[name] for name in ('viewer', 'editor', 'admin'))
        start = len(lab.ipc)
        _deny(viewer.tool('kb_ingest_claim', CLAIM_ARGS))
        _deny(editor.tool('kb_forget', TARGET))
        assert lab.ipc[start:] == []

        claim_calls = []
        for name in ('editor', 'admin', 'editor'):
            start = len(lab.ipc)
            claim = _tool_data(clients[name].tool('kb_ingest_claim', CLAIM_ARGS))
            claim_calls.append((name, claim, lab.ipc[start:]))

        start = len(lab.ipc)
        preview = _tool_data(admin.tool('kb_forget', TARGET))
        assert preview['confirm_required'] is True and preview['preview'] == SOURCE_PREVIEW
        assert preview['confirmation'] and 'pending_approval' not in preview
        preview_calls = lab.ipc[start:]
        confirmation = {**TARGET, 'confirm': True, 'confirmation': preview['confirmation']}
        start = len(lab.ipc)
        _deny(editor.tool('kb_forget', confirmation))
        _deny(admin.tool('kb_forget', {**confirmation, 'confirmation': 'i22-incorrect-confirmation'}))
        assert all(call == PREVIEW for call in lab.ipc[start:])

        start = len(lab.ipc)
        forget = _tool_data(admin.tool('kb_forget', confirmation))
        confirm_calls = lab.ipc[start:]
        pid = forget['pending_approval']
        start = len(lab.ipc)
        tools = _reply(admin.rpc('tools/list', {}))['tools']
        assert {tool['name'] for tool in tools} == {
            'kb_search', 'kb_fetch', 'kb_neighbors', 'kb_stats', 'kb_ingest_status',
            'kb_ingest_document', 'kb_ingest_claim', 'kb_ingest_image', 'kb_link', 'kb_forget',
        }
        for tool in ('kb_approve', 'kb_reject'):
            _deny(admin.tool(tool, {'pid': pid}))
        assert lab.ipc[start:] == []

    replies = [reply for _, reply, _ in claim_calls] + [forget]
    assert all('approve.sh' not in str(reply) for reply in replies), replies
    assert all(type(reply['pending_approval']) is int for reply in replies)
    assert [reply['pending_approval'] for reply in replies] == [4101, 4102, 4103, 4104]
    for name, reply, calls in claim_calls:
        call, = calls
        key = reply['claim_id']
        event, ledger = _assert_submit(call, name, 'kb_ingest_claim', key)
        assert (event['v'], event['op'], event['origin']) == (1, 'upsert', 'llm')
        assert event['claims'] == [dict(claim_id=key, confidence=None, derived_from=None, **CLAIM_ARGS)]
        assert ledger == dict(source_id=None, chunk_ids=[], entity_ids=[], claim_ids=[key])
    assert preview_calls == [PREVIEW]
    preview_call, submit_call = confirm_calls
    assert preview_call == PREVIEW
    event, ledger = _assert_submit(submit_call, 'admin', 'kb_forget', SOURCE)
    assert event['v'] == 1 and event['op'] == 'delete' and event['source'] == TARGET
    assert event['op_id'] == event['correlation_id'] and event['op_id']
    assert event['generation'] == Fence(lab.fence).snapshot() == lab.generation
    assert ledger is None
    assert set(lab.channels) <= {'read-mcp', 'state', 'editor', 'admin'}
    lab.assert_no_legacy()


def test_submit_ipc_failure_is_not_a_legacy_queue_or_publish(isolated_lab):
    lab = isolated_lab
    with lab.clients() as clients:
        lab.fail.add(('editor', 'submit'))
        start = len(lab.ipc)
        _deny(clients['editor'].tool('kb_ingest_claim', CLAIM_ARGS))
    call, = lab.ipc[start:]
    _assert_submit(call, 'editor', 'kb_ingest_claim', call[2]['key'])
    lab.assert_no_legacy()
