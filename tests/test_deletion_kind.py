"""Exercise the real Neo4j query producers against synthetic label collisions."""
import re
from types import SimpleNamespace

import pytest
from test_batch_order import FakeSession, FakeTx, _load_worker


class GraphStub(FakeTx):
    def __init__(self):
        super().__init__({})
        self.nodes = {
            'shared-entity': ('shared', {'Entity'}),
            'shared-claim': ('shared', {'Claim'}),
            'shared-dual': ('shared', {'Entity', 'Claim'}),
            'only-entity': ('only-entity', {'Entity'}),
            'only-claim': ('only-claim', {'Claim'}),
            'only-dual': ('only-dual', {'Entity', 'Claim'}),
        }

    def run(self, query, **params):
        if 'source_id' in params:
            return self.delete_source(query, params['source_id'])
        # Interpret label MATCH and exact-label filters (including the old UNION).
        matched = re.findall(r'MATCH \(n:(Entity|Claim) \{id: (\$id|id)\}\)', query)
        assert matched, query
        ids = params['ids'] if 'ids' in params else [params['id']]
        exact = re.search(r"WHERE labels\(n\) = \['(Entity|Claim)'\]", query)
        rows = {}
        for name, (node_id, labels) in self.nodes.items():
            if node_id in ids and any(label in labels for label, _ in matched):
                if exact is None or labels == {exact[1]}:
                    rows[name] = {'id': node_id}
        self.log.append(query)
        if 'DETACH DELETE n' in query:
            for name in rows:
                del self.nodes[name]
        return SimpleNamespace(data=lambda: list(rows.values()),
                               single=lambda: next(iter(rows.values()), None))

    def delete_source(self, query, source_id):
        assert 'DETACH DELETE s' in query and 'DETACH DELETE e' in query
        self.log.append(query)
        source = self.nodes[source_id][1]
        both = {'Entity', 'Claim'}
        if 'WHERE NOT (s:Entity AND s:Claim)' in query and both <= source:
            return
        del self.nodes[source_id]
        # All attached MENTIONS/HAS_CHUNK targets are exclusive to this source.
        for node in self.attached:
            _, labels = self.nodes[node]
            if 'Chunk' in labels:
                if 'WHERE NOT (c:Entity AND c:Claim)' in query and both <= labels:
                    continue
            elif 'Entity' in labels:
                if 'WHERE NOT cand:Claim' in query and 'Claim' in labels:
                    continue
            else:
                continue
            del self.nodes[node]

    def session(self):
        class Session(FakeSession):
            def run(session, query, **params):
                return session.tx.run(query, **params)

        return Session(self)


@pytest.fixture
def graph_worker(monkeypatch):
    worker = _load_worker('worker_neo4j')
    graph = GraphStub()
    monkeypatch.setattr(worker, 'driver', lambda: graph)
    return worker, graph


@pytest.mark.parametrize('kind', ['Entity', 'Claim'])
def test_neo4j_deletes_only_approved_kind_even_with_colliding_ids(graph_worker, kind):
    worker, graph = graph_worker
    original = graph.nodes.copy()
    worker.process_batch([{'op': 'delete', 'delete_ids': ['shared', 'only-dual'], 'delete_kind': kind}])
    assert graph.nodes == {k: v for k, v in original.items() if k != f'shared-{kind.lower()}'}
    assert graph.log[0] == 'begin' and graph.log[-1] == 'commit'
    assert len(graph.log) == 3  # one static mutation, no fallback to another kind


@pytest.mark.parametrize('kind', [{}, {'delete_kind': 'Source'}, {'delete_kind': ['Entity', 'Claim']}])
def test_neo4j_rejects_untyped_or_invalid_kind_before_mutation(graph_worker, kind):
    worker, graph = graph_worker
    original = graph.nodes.copy()
    with pytest.raises(ValueError, match='kind'):
        worker.process_batch([{'op': 'delete', 'delete_ids': ['shared'], **kind}])
    assert graph.nodes == original and graph.log == ['begin']


def test_source_cascade_does_not_delete_entity_claim(graph_worker):
    worker, graph = graph_worker
    graph.nodes.update(source=('source', {'Source'}), chunk=('chunk', {'Chunk'}),
                       dual_chunk=('dual_chunk', {'Chunk', 'Entity', 'Claim'}),
                       dual_source=('dual_source', {'Source', 'Entity', 'Claim'}))
    graph.attached = ['chunk', 'dual_chunk', 'only-dual', 'only-entity', 'only-claim']
    original = graph.nodes.copy()

    worker.process_batch([{'op': 'delete', 'source': {'source_id': 'source'}}])
    assert graph.nodes == {k: v for k, v in original.items() if k not in {'source', 'chunk', 'only-entity'}}

    surviving = graph.nodes.copy()
    graph.attached = []
    worker.process_batch([{'op': 'delete', 'source': {'source_id': 'dual_source'}}])
    assert graph.nodes == surviving
