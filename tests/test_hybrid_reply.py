"""H22-03: целостность и срок ответа двух проекций через настоящий MCP.

Kafka и драйверы синтетические; проверка заканчивается на выдаче ASGI.
Рабочая установка, сеть и реальные БД в этом опыте не участвуют.
"""

import sys
from collections import Counter

import pytest

from hybrid_routes_fixture import BACKENDS, TOPICS, hybrid_lab  # noqa: F401
from test_role_mcp_reads import CHUNK, CHUNK_FETCH, ENTITY, GRAPH_FETCH

MODES = ("kafka", "auto")
IDS = (ENTITY, CHUNK)
ROWS = {"neo4j": GRAPH_FETCH, "clickhouse": CHUNK_FETCH}
CLIENT_ROWS = {backend: {key: row[key] for key in ("id", "title", "source_uri", "text")}
               for backend, row in ROWS.items()}
MISSING = object()


def _kafka_trace(route, mark, mode, ids, rows):
    branches, queries, published, polled, probes, drivers = route.since(mark)
    # Проверяем попытки на обоих маршрутах, а не только источник итоговой выдачи.
    assert Counter((entry["wire"], entry["backend"], entry["ids"]) for entry in branches) == Counter(
        ("kafka", backend, ids) for backend in BACKENDS
    )
    assert {entry["backend"]: entry["rows"] for entry in branches} == rows
    assert Counter(drivers) == {"neo4j:session": 1, "neo4j:run": 1, "clickhouse:query": 1}
    query, = queries
    assert query["input"] == {"op": "fetch", "ids": list(ids)}
    assert tuple(available for _, available in probes) == ((True,) if mode == "auto" else ())
    assert Counter(topic for topic, _, _ in published) == Counter(TOPICS.keys())
    event = published[0][2]
    cid = event["correlation_id"]
    assert (event["op"], event["ids"]) == ("fetch", list(ids))
    assert all(sent == event and key == cid.encode() for _, key, sent in published)
    assert Counter((reply["backend"], reply["status"], reply["correlation_id"]) for reply in polled) == Counter(
        (backend, "ok", cid) for backend in BACKENDS
    )
    return event, {reply["backend"]: reply for reply in polled}


def _assert_refused(lab, response, route, reason):
    released = [backend for backend, row in ROWS.items()
                if any(row[key].encode() in response.content for key in ("id", "text"))]
    assert not released, f"{reason}: MCP выдал строки {released}, HTTP {response.status_code}"
    lab.assert_denied(response, route)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("damaged", BACKENDS)
@pytest.mark.parametrize("replacement", [
    pytest.param(MISSING, id="missing-items"),
    pytest.param(None, id="null-items"),
    pytest.param({}, id="empty-object"),
    pytest.param("", id="empty-string"),
    pytest.param({"unexpected": []}, id="nonempty-object"),
])
def test_fetch_rejects_malformed_successful_reply(hybrid_lab, monkeypatch, mode, damaged, replacement):
    with hybrid_lab.client(mode, broker_available=True) as (client, route):
        broker = route.broker
        produce = broker.produce
        originals = []

        def produce_with_damage(topic, **message):
            produce(topic, **message)
            if TOPICS[topic] == damaged:
                # Драйвер уже ответил, имитация брокера сформировала сообщение;
                # реальный consumer ещё не получил его из очереди.
                reply = broker.replies[-1]
                originals.append(reply.copy())
                if replacement is MISSING:
                    del reply["items"]
                else:
                    reply["items"] = replacement

        monkeypatch.setattr(broker, "produce", produce_with_damage)
        mark = route.checkpoint()
        response = client.fetch(*IDS)
        event, polled = _kafka_trace(route, mark, mode, IDS, {b: [ROWS[b]] for b in BACKENDS})

        original, = originals
        assert original == dict(backend=damaged, status="ok", correlation_id=event["correlation_id"],
                                items=[ROWS[damaged]])
        expected = original.copy()
        if replacement is MISSING:
            del expected["items"]
        else:
            expected["items"] = replacement
        assert polled[damaged] == expected
        (healthy,) = set(BACKENDS) - {damaged}
        assert polled[healthy]["items"] == [ROWS[healthy]]
        value = "items отсутствует" if replacement is MISSING else f"items={replacement!r}"
        _assert_refused(hybrid_lab, response, route, f"{mode}/{damaged}: {value}")


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("empty", BACKENDS)
def test_fetch_accepts_genuine_empty_list_from_one_branch(hybrid_lab, mode, empty):
    (healthy,) = set(BACKENDS) - {empty}
    ids = (ROWS[healthy]["id"],)
    rows = {empty: [], healthy: [ROWS[healthy]]}
    with hybrid_lab.client(mode, broker_available=True) as (client, route):
        mark = route.checkpoint()
        response = client.fetch(*ids)
        _, polled = _kafka_trace(route, mark, mode, ids, rows)
        assert {backend: reply["items"] for backend, reply in polled.items()} == rows
        hybrid_lab.assert_fetch(response, route, CLIENT_ROWS[healthy])


class _Clock:
    def __init__(self, real_time):
        self.real_time = real_time
        self.now = 64.0

    def monotonic(self):
        return self.now

    def __getattr__(self, name):
        return getattr(self.real_time, name)


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize(("last_step", "expired"), [
    pytest.param(2.875, False, id="before-deadline"),
    pytest.param(3.0, True, id="at-deadline"),
    pytest.param(3.125, True, id="after-deadline"),
])
def test_fetch_uses_one_deadline_for_both_replies(hybrid_lab, monkeypatch, mode, last_step, expired):
    with hybrid_lab.client(mode, broker_available=True) as (client, route):
        broker = route.broker
        orch_module = sys.modules["orchestrator"]
        clock = _Clock(orch_module.time)
        monkeypatch.setattr(orch_module, "time", clock)  # Не меняем time.monotonic у ASGI и драйверов.
        ready = broker.orchestrator._ready
        wait_ready = ready.wait
        readiness = []
        deliveries = []
        produce = broker.produce

        def observe_readiness(*args, **kwargs):
            started = clock.monotonic()
            assigned = wait_ready(*args, **kwargs)
            # Виртуальная задержка готовности не должна расходовать бюджет запроса.
            clock.now += 8.0
            readiness.append((started, clock.monotonic(), assigned))
            return assigned

        def produce_with_delay(topic, **message):
            started = clock.monotonic()
            produce(topic, **message)
            clock.now += 3.0 if not deliveries else last_step
            before_poll = len(broker.polled)
            broker.flush(0)  # Доставка каждого ответа в реальный _consume_loop, без сна.
            deliveries.append((started, clock.monotonic(), broker.polled[before_poll:]))

        assert ready.is_set()
        monkeypatch.setattr(ready, "wait", observe_readiness)
        monkeypatch.setattr(broker, "produce", produce_with_delay)
        mark = route.checkpoint()
        response = client.fetch(*IDS)
        rows = {b: [ROWS[b]] for b in BACKENDS}
        event, polled = _kafka_trace(route, mark, mode, IDS, rows)
        assert {backend: reply["items"] for backend, reply in polled.items()} == rows

        (before_ready, sent_at, assigned), = readiness
        budget = event["deadline_ms"] / 1000
        deadline = sent_at + budget
        assert assigned and sent_at - before_ready > budget
        (first_start, first_end, first), (last_start, last_end, last) = deliveries
        assert first_start == sent_at and last_start == first_end
        assert first_end - first_start == 3.0 < budget
        assert last_end - last_start == last_step < budget
        assert first_end < deadline and (last_end >= deadline) is expired
        assert [*first, *last] == list(polled.values()) and len(first) == len(last) == 1

        if expired:
            _assert_refused(hybrid_lab, response, route,
                            f"{mode}: второй ответ на {last_end - sent_at:g} с, срок {budget:g} с")
        else:
            hybrid_lab.assert_fetch(response, route, *(CLIENT_ROWS[b] for b in BACKENDS))


@pytest.mark.parametrize("mode", MODES)
def test_fetch_succeeds_when_reply_consumer_is_ready(hybrid_lab, mode):
    with hybrid_lab.client(mode, broker_available=True) as (client, route):
        assert route.broker.orchestrator._ready.is_set()
        mark = route.checkpoint()
        response = client.fetch(*IDS)
        rows = {b: [ROWS[b]] for b in BACKENDS}
        _, polled = _kafka_trace(route, mark, mode, IDS, rows)
        assert {backend: reply["items"] for backend, reply in polled.items()} == rows
        hybrid_lab.assert_fetch(response, route, *(CLIENT_ROWS[b] for b in BACKENDS))


@pytest.mark.parametrize("mode", MODES)
def test_fetch_does_not_dispatch_after_reply_readiness_timeout(hybrid_lab, monkeypatch, mode):
    with hybrid_lab.client(mode, broker_available=True) as (client, route):
        broker = route.broker
        orch = broker.orchestrator
        ready = orch._ready
        wait_ready = ready.wait
        waits = []

        def expire_readiness_wait(timeout):
            assert timeout == 15
            # Реальное событие сброшено; заменяем только длительность этого ожидания.
            assigned = wait_ready(0)
            waits.append((timeout, assigned))
            return assigned

        assert ready.is_set() and not orch._pending
        ready.clear()
        mark = route.checkpoint()
        with monkeypatch.context() as patch:
            patch.setattr(ready, "wait", expire_readiness_wait)
            refused = client.fetch(ENTITY)

        assert waits == [(15, False)] and not ready.is_set()
        branches, queries, published, polled, probes, drivers = route.since(mark)
        query, = queries
        assert query["input"] == {"op": "fetch", "ids": [ENTITY]}
        assert tuple(available for _, available in probes) == ((True,) if mode == "auto" else ())
        observed = dict(http=refused.status_code, data=any(
            row[key].encode() in refused.content for row in ROWS.values() for key in ("id", "text")
        ), published=len(published), polled=len(polled), queued=len(broker.replies),
            kafka_branches=sum(entry["wire"] == "kafka" for entry in branches),
            direct_branches=sum(entry["wire"] == "direct" for entry in branches),
            drivers=len(drivers), pending=len(orch._pending))

        # Проверяем восстановление и на RED: снимок выше не меняется новым вызовом.
        mark = route.checkpoint()
        ready.set()
        recovered = client.fetch(*IDS)
        _, _, _, _, recovery_probes, _ = route.since(mark)
        # В auto метаданные могут быть взяты из кэша первой, успешной пробы.
        probe = (True,) if mode == "auto" and recovery_probes else ()
        route.assert_fetch_path(mark, IDS, wire="kafka", rows={b: [ROWS[b]] for b in BACKENDS},
                                degraded=[], probe=probe)
        hybrid_lab.assert_fetch(recovered, route, *(CLIENT_ROWS[b] for b in BACKENDS))
        assert not orch._pending and not broker.replies

        assert observed == dict(http=403, data=False, published=0, polled=0, queued=0,
                                kafka_branches=0, direct_branches=0, drivers=0, pending=0)
        hybrid_lab.assert_denied(refused, route)
