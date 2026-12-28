"""I22-02: isolated Kafka ingress and reply-consumer readiness contracts."""

import json
import logging
import re
import sys
from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException

from isolated_kafka_fixture import (  # noqa: F401 (pytest fixtures)
    REPLY, ROWS, TIMEOUT_MS, TOPICS, offline_kafka, reply_kafka, wire, worker_kafka,
)

FIELDS = {
    "fetch": {"ids": ["i22-entity", "i22-chunk", "i22-3", "i22-4", "i22-5"]},
    "search": {"query_embedding": [0.125] * 1024, "query_text": "I22 synthetic query",
               "packs": ["i22-pack"], "limit": 8, "filters": {"kind": ["entity"], "lang": None}},
    "neighbors": {"id": "i22-entity", "depth": 2, "rels": ["MENTIONS"], "limit": 60},
}
ROUTES = {"fetch": tuple(TOPICS), "search": tuple(TOPICS), "neighbors": ("neo4j",)}
META = {"v", "correlation_id", "ts", "reply_to", "deadline_ms"}
REFUSAL = (TimeoutError, RuntimeError, PermissionError)


def _query(op):
    return {"op": op, **deepcopy(FIELDS[op])}


def _expected_rows(backends):
    return [row for backend in backends for row in ROWS[backend]]


def _sent_queries(records, op):
    assert [topic for topic, _, _ in records] == [TOPICS[b] for b in ROUTES[op]]
    _, key, raw = records[0]
    assert all((k, v) == (key, raw) for _, k, v in records)
    event = json.loads(raw)
    assert {k: v for k, v in event.items() if k not in META} == _query(op)
    assert type(event["v"]) is int and event["v"] == 1
    assert re.fullmatch(r"[0-9a-f]{32}", event["correlation_id"])
    assert key == event["correlation_id"].encode()
    assert re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", event["ts"])
    datetime.strptime(event["ts"], "%Y-%m-%dT%H:%M:%SZ")
    assert event["reply_to"] == REPLY
    assert type(event["deadline_ms"]) is int and event["deadline_ms"] == TIMEOUT_MS
    return key, raw


def _canonical(reply_kafka, op):
    # Use the actual Orchestrator encoder, not a separately invented envelope.
    broker = reply_kafka(isolated=False)
    broker.assign(0)
    result = broker.orch.query(**_query(op))
    assert result["items"] == _expected_rows(ROUTES[op]) and result["degraded"] == []
    return _sent_queries(broker.sent, op)


@pytest.mark.parametrize(("op", "backend"), [(op, b) for op, backends in ROUTES.items() for b in backends])
def test_isolated_worker_accepts_orchestrator_and_read_port_shapes(reply_kafka, worker_kafka, monkeypatch, op, backend):
    from common import read_clickhouse, read_neo4j
    from common.read_port_lab import ReadPort

    key, raw = _canonical(reply_kafka, op)
    db = SimpleNamespace(neo4j=object(), ch=object())
    driver = db.neo4j if backend == "neo4j" else db.ch
    events = []

    def observe(client, event):
        assert client is driver
        events.append(deepcopy(event))
        return ROWS[backend]

    module = read_neo4j if backend == "neo4j" else read_clickhouse
    monkeypatch.setattr(module, "handle_query", observe)
    args = {k: v for k, v in json.loads(raw).items() if k not in META | {"op"}}
    assert ReadPort(db, dimension=1024).call("mcp", op, {**args, "backend": backend}) == ROWS[backend]
    assert events == [_query(op)]

    calls, sent = worker_kafka(backend, [raw], key=key)
    (entered,) = calls
    assert {k: v for k, v in entered.items() if k not in META} == _query(op)
    (topic, reply_key, body), = sent
    reply = json.loads(body)
    assert (topic, reply_key) == (REPLY, key)
    assert (reply["v"], reply["correlation_id"], reply["backend"], reply["status"], reply["items"]) == (
        1, key.decode(), backend, "ok", ROWS[backend],
    )


_DROP = object()


def _changed(event, path, value):
    node = event
    for part in path[:-1]:
        node = node[part]
    if value is _DROP:
        del node[path[-1]]
    else:
        node[path[-1]] = value
    return wire(event)


@pytest.mark.parametrize(("op", "backend", "path", "value"), [
    pytest.param("fetch", "neo4j", ("op",), "unknown", id="unknown-op"),
    pytest.param("fetch", "neo4j", ("role",), "enrich", id="injected-role"),
    pytest.param("fetch", "neo4j", ("reply_to",), "graphrag.dlq.v1", id="foreign-reply-topic"),
    pytest.param("fetch", "neo4j", ("backend",), "clickhouse", id="foreign-backend"),
    pytest.param("fetch", "clickhouse", ("extra",), [], id="extra-top-level-field"),
    pytest.param("search", "neo4j", ("filters", "extra"), [], id="extra-filter-field"),
    pytest.param("fetch", "neo4j", ("v",), 2, id="version"),
    pytest.param("fetch", "neo4j", ("v",), True, id="bool-version"),
    pytest.param("fetch", "neo4j", ("v",), 1.0, id="float-version"),
    *[pytest.param("fetch", "neo4j", (key,), _DROP, id=f"missing-{key}") for key in sorted(META)],
    pytest.param("fetch", "neo4j", ("correlation_id",), "not-a-uuid", id="bad-correlation"),
    pytest.param("fetch", "neo4j", ("ts",), "2026-02-31T12:00:00Z", id="invalid-calendar-date"),
    pytest.param("search", "clickhouse", ("ts",), "not-a-timestamp", id="bad-timestamp"),
    pytest.param("fetch", "neo4j", ("deadline_ms",), True, id="bool-deadline"),
    pytest.param("fetch", "neo4j", ("deadline_ms",), "3000", id="string-deadline"),
    pytest.param("fetch", "neo4j", ("deadline_ms",), 0, id="zero-deadline"),
    pytest.param("fetch", "neo4j", ("deadline_ms",), 10**20, id="deadline-out-of-range"),
    pytest.param("fetch", "neo4j", ("ids",), [], id="fetch-empty-ids"),
    pytest.param("fetch", "clickhouse", ("ids",), list("abcdef"), id="fetch-too-many-ids"),
    pytest.param("search", "clickhouse", ("limit",), 9, id="search-limit-high"),
    pytest.param("search", "neo4j", ("limit",), True, id="bool-search-limit"),
    pytest.param("search", "neo4j", ("query_embedding",), [0.125] * 1023, id="embedding-short"),
    pytest.param("search", "clickhouse", ("query_embedding",), [0.125] * 1025, id="embedding-long"),
    pytest.param("search", "neo4j", ("query_embedding", 0), "0.125", id="embedding-string"),
    pytest.param("search", "neo4j", ("query_embedding", 0), True, id="embedding-bool"),
    pytest.param("search", "clickhouse", ("query_embedding", 0), float("nan"), id="embedding-nan"),
    pytest.param("search", "neo4j", ("query_embedding", 0), float("inf"), id="embedding-infinity"),
    pytest.param("neighbors", "neo4j", ("depth",), 3, id="neighbors-depth-high"),
    pytest.param("neighbors", "neo4j", ("depth",), 0, id="neighbors-depth-low"),
    pytest.param("neighbors", "neo4j", ("depth",), True, id="bool-depth"),
    pytest.param("neighbors", "neo4j", ("limit",), 61, id="neighbors-limit-high"),
    pytest.param("neighbors", "neo4j", ("limit",), 0, id="neighbors-limit-low"),
])
def test_isolated_worker_denies_invalid_input_before_handle(reply_kafka, worker_kafka, op, backend, path, value):
    key, raw = _canonical(reply_kafka, op)
    invalid = _changed(json.loads(raw), path, value)
    calls, sent = worker_kafka(backend, [invalid], key=key)
    assert len(calls) == 0, "invalid Kafka request crossed the handle boundary"
    assert all(topic == REPLY for topic, _, _ in sent)


@pytest.mark.parametrize(("old", "new"), [
    pytest.param(b'"op":"search"', b'"op":"search","op":"search"', id="duplicate-envelope-key"),
    pytest.param(b'"lang":null', b'"lang":null,"lang":null', id="duplicate-filter-key"),
    pytest.param(b'[0.125,', b'[1e309,', id="float-overflow"),
])
def test_isolated_worker_checks_raw_json_before_handle(reply_kafka, worker_kafka, old, new):
    key, raw = _canonical(reply_kafka, "search")
    raw = wire(json.loads(raw))  # Modify tokens, independent of the product encoder's spacing.
    invalid = raw.replace(old, new, 1)
    assert invalid != raw
    calls, sent = worker_kafka("neo4j", [invalid], key=key)
    assert len(calls) == 0, "invalid raw JSON reached handle"
    assert all(topic == REPLY for topic, _, _ in sent)


@pytest.mark.parametrize(("op", "backend"), [
    ("neighbors", "clickhouse"), ("target_snapshot", "neo4j"), ("stats", "neo4j"),
])
def test_isolated_worker_denies_operations_not_on_this_route(reply_kafka, worker_kafka, op, backend):
    key, raw = _canonical(reply_kafka, "neighbors" if op == "neighbors" else "fetch")
    if op != "neighbors":
        # Valid argument shape for these ReadPort operations, but not Kafka reads.
        raw = wire({**{k: v for k, v in json.loads(raw).items() if k in META}, "op": op})
    calls, sent = worker_kafka(backend, [raw], key=key)
    assert len(calls) == 0, f"{op} is not permitted on the {backend} Kafka route"
    assert all(topic == REPLY for topic, _, _ in sent)


def test_isolated_worker_hides_handler_error_in_reply_and_logs(reply_kafka, worker_kafka, caplog):
    key, raw = _canonical(reply_kafka, "fetch")
    marker = "I22_SYNTHETIC_DRIVER_EXCEPTION_DETAIL"
    with caplog.at_level(logging.DEBUG):
        calls, sent = worker_kafka("neo4j", [raw], key=key, failure=RuntimeError(marker))
    assert calls == [json.loads(raw)]  # Refusing all requests cannot pass this leak check.
    (topic, reply_key, body), = sent
    assert (topic, reply_key) == (REPLY, key)
    assert {"reply": marker.encode() in body,
            "logs": marker in caplog.text} == {"reply": False, "logs": False}
    reply = json.loads(body)
    datetime.strptime(reply.pop("ts"), "%Y-%m-%dT%H:%M:%SZ")
    assert reply == {"v": 1, "correlation_id": key.decode(), "backend": "neo4j",
                     "status": "error", "error": "unavailable", "items": []}


def _strict_fetch(broker):
    from hybrid_routes_lab import HybridFetch

    # Exactly as in IsolatedMCP: install H22 on the real isolated orchestrator.
    return HybridFetch(broker.orch)


def _observe_unready_fetch(broker, fetch):
    sent_at, polled_at, direct_at = len(broker.sent), len(broker.consumer.polled), len(broker.direct)
    ready = broker.orch._ready
    wait_at = len(ready.waits)
    set_before = ready.is_set()
    try:
        fetch.query(**_query("fetch"))
    except REFUSAL:
        refused = True
    else:
        refused = False
    return {"ready": set_before, "waits": ready.waits[wait_at:], "refused": refused,
            "sent": len(broker.sent) - sent_at, "polled": len(broker.consumer.polled) - polled_at,
            "direct": len(broker.direct) - direct_at}


UNREADY = {"ready": False, "waits": [False], "refused": True, "sent": 0, "polled": 0, "direct": 0}


def _assert_ready_fetch(broker, fetch):
    assert broker.orch._ready.is_set()
    sent_at, polled_at = len(broker.sent), len(broker.consumer.polled)
    result = fetch.query(**_query("fetch"))
    assert result["items"] == _expected_rows(ROUTES["fetch"]) and result["degraded"] == []
    key, _ = _sent_queries(broker.sent[sent_at:], "fetch")
    polled = [json.loads(raw) for raw in broker.consumer.polled[polled_at:]]
    assert [(r["backend"], r["correlation_id"]) for r in polled] == [(b, key.decode()) for b in ROUTES["fetch"]]
    assert not broker.direct
    return key


def test_isolated_fetch_does_not_dispatch_on_empty_assignment(reply_kafka):
    broker = reply_kafka()
    fetch = _strict_fetch(broker)
    broker.assign()  # The broker called on_assign, but supplied no partition.
    assert broker.consumer.assignment() == []
    observed = _observe_unready_fetch(broker, fetch)
    broker.assign(0)
    _assert_ready_fetch(broker, fetch)
    assert observed == UNREADY


@pytest.mark.parametrize("mode", ["kafka", "auto"])
@pytest.mark.parametrize("callback", ["on_revoke", "on_lost"])
def test_isolated_fetch_stops_after_partition_loss_and_recovers(reply_kafka, mode, callback):
    broker = reply_kafka(mode)
    fetch = _strict_fetch(broker)
    broker.assign(0)
    first_key = _assert_ready_fetch(broker, fetch)
    broker.lose(callback)
    assert broker.consumer.assignment() == []
    observed = _observe_unready_fetch(broker, fetch)
    broker.assign(0)
    assert _assert_ready_fetch(broker, fetch) != first_key
    assert bool(broker.probes) == (mode == "auto") and all(error is None for error in broker.probes)
    assert observed == UNREADY


def test_isolated_auto_uses_direct_only_for_confirmed_unavailable_broker(reply_kafka):
    broker = reply_kafka("auto")
    fetch = _strict_fetch(broker)
    broker.probe_error = KafkaException(KafkaError(KafkaError.BROKER_NOT_AVAILABLE))
    result = fetch.query(**_query("fetch"))
    assert broker.probes == [broker.probe_error]
    assert broker.direct == [(b, _query("fetch")) for b in ROUTES["fetch"]]
    assert result["items"] == _expected_rows(ROUTES["fetch"]) and result["degraded"] == ["kafka"]
    assert not broker.sent and not broker.consumer.polled


@pytest.mark.parametrize("code", [
    pytest.param(KafkaError.TOPIC_AUTHORIZATION_FAILED, id="topic-denied"),
    pytest.param(KafkaError.CLUSTER_AUTHORIZATION_FAILED, id="cluster-denied"),
    pytest.param(KafkaError._TRANSPORT, id="unknown-transport-error"),
])
def test_isolated_auto_does_not_fallback_after_inconclusive_probe(reply_kafka, code):
    broker = reply_kafka("auto")
    fetch = _strict_fetch(broker)
    broker.assign(0)  # Ensure readiness cannot stand in for refusal of the probe.
    broker.probe_error = KafkaException(KafkaError(code))
    with pytest.raises(REFUSAL):
        fetch.query(**_query("fetch"))
    assert broker.probes == [broker.probe_error]
    assert not broker.sent and not broker.consumer.polled and not broker.direct


@pytest.mark.parametrize("error_type", [ConnectionError, ConnectionResetError])
def test_isolated_auto_connection_error_cannot_confirm_broker_unavailability(reply_kafka, error_type):
    broker = reply_kafka("auto")
    fetch = _strict_fetch(broker)
    broker.assign(0)
    broker.probe_error = error_type("synthetic metadata probe failure")
    try:
        fetch.query(**_query("fetch"))
    except REFUSAL:
        refused = True
    else:
        refused = False
    assert broker.probes == [broker.probe_error]
    assert broker.sent == [] and broker.consumer.polled == []
    assert broker.direct == [], "an inconclusive metadata probe opened the direct route"
    assert refused, "an inconclusive metadata probe must refuse the fetch"


def test_isolated_auto_does_not_retry_after_dispatch(reply_kafka):
    broker = reply_kafka("auto")
    fetch = _strict_fetch(broker)
    broker.assign(0)
    broker.missing.add("clickhouse")
    with pytest.raises(REFUSAL):
        fetch.query(**_query("fetch"))
    _sent_queries(broker.sent, "fetch")
    assert [json.loads(raw)["backend"] for raw in broker.consumer.polled] == ["neo4j"]
    assert broker.probes == [None] and not broker.direct


@pytest.mark.parametrize("neo4j_recovers", [
    pytest.param(True, id="both-valid-after-corruption"),
    pytest.param(False, id="one-valid-after-corruption"),
])
def test_isolated_fetch_drains_replies_after_json_recursion(reply_kafka, caplog, neo4j_recovers):
    broker = reply_kafka("auto")
    fetch = _strict_fetch(broker)
    broker.assign(0)
    marker = "I22_SYNTHETIC_CORRUPT_REPLY_DETAIL"
    queued = []

    def encode(reply):
        good = wire(reply)
        payloads = (good,)
        if reply["backend"] == "neo4j":
            broken = wire({**reply, "items": [{**reply["items"][0], "text": marker}]})
            # CPython's accelerated decoder can have a separate C recursion limit.
            depth = max(4096, sys.getrecursionlimit() + 1)
            corrupt = broken[:-1] + b',"nested":' + b"[" * depth + b"0" + b"]" * depth + b"}"
            with pytest.raises(RecursionError):
                json.loads(corrupt)
            payloads = (corrupt, good) if neo4j_recovers else (corrupt,)
        queued.extend(payloads)
        return payloads

    broker.encode_replies = encode
    result, error = None, None
    with caplog.at_level(logging.DEBUG):
        try:
            result = fetch.query(**_query("fetch"))
        except REFUSAL as exc:
            error = exc

    _sent_queries(broker.sent, "fetch")
    assert broker.probes == [None] and broker.direct == []
    assert not broker.orch._pending
    assert marker not in caplog.text and marker not in str(error)
    assert len(queued) == (3 if neo4j_recovers else 2)
    polled_count = len(broker.consumer.polled)
    assert polled_count == len(queued), "the reply loop stopped at the undecodable reply"
    assert broker.consumer.polled == queued
    if neo4j_recovers:
        assert error is None
        assert result["items"] == _expected_rows(ROUTES["fetch"]) and result["degraded"] == []
    else:
        assert error is not None and result is None, "fetch must not return only the surviving projection"
        assert ROWS["clickhouse"][0]["text"] not in str(error)


def _observe_strict_clickhouse_reply(reply_kafka, monkeypatch, alter, *, repaired):
    import orchestrator

    broker = reply_kafka("auto")
    fetch = _strict_fetch(broker)
    broker.assign(0)
    now = 100.0
    monkeypatch.setattr(orchestrator, "time", SimpleNamespace(
        monotonic=lambda: now, strftime=orchestrator.time.strftime, gmtime=orchestrator.time.gmtime,
    ))
    queued, complete_before_poll = [], []
    poll = broker.consumer.poll

    def observe_poll(timeout):
        nonlocal now
        (slot,) = broker.orch._pending.values()
        complete_before_poll.append(slot["event"].is_set())
        now += 0.25  # Every frame in the finite batch arrives within the original 3 s.
        return poll(timeout)

    def encode(reply):
        good = wire(reply)
        payloads = (good,)
        if reply["backend"] == "clickhouse":
            altered = alter(reply)
            assert altered != good
            payloads = (altered, good) if repaired else (altered,)
        queued.extend(payloads)
        return payloads

    monkeypatch.setattr(broker.consumer, "poll", observe_poll)
    broker.encode_replies = encode
    result, error = None, None
    try:
        result = fetch.query(**_query("fetch"))
    except REFUSAL as exc:
        error = exc

    key, _ = _sent_queries(broker.sent, "fetch")
    assert broker.probes == [None] and broker.direct == []
    assert not broker.orch._pending
    polled = broker.consumer.polled
    assert polled == queued
    assert [(r["backend"], r["correlation_id"]) for r in map(json.loads, polled)] == [
        (b, key.decode()) for b in (["neo4j", "clickhouse"] + (["clickhouse"] if repaired else []))
    ]
    return result, error, complete_before_poll


def _assert_strict_fetch_ignored_reply(observed, repaired):
    result, error, complete_before_poll = observed
    # Neo4j arrives first. The corrupt ClickHouse frame must not complete the slot
    # before the next poll (the valid ClickHouse frame or the end of the batch).
    expected_completion = [False, False, False] + ([True] if repaired else [])
    expected_result = {"items": _expected_rows(ROUTES["fetch"]), "degraded": []} if repaired else None
    outcome = None if result is None else {k: result[k] for k in ("items", "degraded")}
    assert (outcome, error is not None, complete_before_poll) == (
        expected_result, not repaired, expected_completion,
    ), f"strict fetch after an ignored reply: {outcome=}, {error=}, {complete_before_poll=}"


@pytest.mark.parametrize("duplicate", ["status", "escaped-items", "nested-escaped-text"])
@pytest.mark.parametrize("repaired", [False, True], ids=["no-valid-reply", "valid-reply-follows"])
def test_isolated_fetch_ignores_duplicate_reply_keys(reply_kafka, monkeypatch, duplicate, repaired):
    def alter(reply):
        empty = {**reply, "items": []}
        if duplicate == "status":
            corrupt = wire(empty).replace(b'"status":"ok"', b'"status":"error","status":"ok"', 1)
        elif duplicate == "escaped-items":
            corrupt = wire(reply)[:-1] + rb',"it\u0065ms":[]}'
        else:
            corrupt = wire(reply).replace(b'"text":', rb'"text":"synthetic duplicate","te\u0078t":', 1)
        last_wins = reply if duplicate == "nested-escaped-text" else empty
        assert corrupt != wire(last_wins) and json.loads(corrupt) == last_wins
        return corrupt

    observed = _observe_strict_clickhouse_reply(reply_kafka, monkeypatch, alter, repaired=repaired)
    _assert_strict_fetch_ignored_reply(observed, repaired)


@pytest.mark.parametrize(("field", "value"), [
    pytest.param("items", None, id="null-items"),
    pytest.param("items", _DROP, id="missing-items"),
    pytest.param("items", {}, id="non-list-items"),
    pytest.param("status", "unknown", id="unknown-status"),
])
@pytest.mark.parametrize("repaired", [False, True], ids=["no-valid-reply", "valid-reply-follows"])
def test_isolated_fetch_ignores_malformed_reply(reply_kafka, monkeypatch, field, value, repaired):
    def alter(reply):
        return _changed(dict(reply), (field,), value)

    observed = _observe_strict_clickhouse_reply(reply_kafka, monkeypatch, alter, repaired=repaired)
    _assert_strict_fetch_ignored_reply(observed, repaired)


def test_isolated_fetch_treats_explicit_reply_error_as_final(reply_kafka, monkeypatch):
    def alter(reply):
        return wire({**reply, "status": "error", "items": [], "error": "unavailable"})

    result, error, complete_before_poll = _observe_strict_clickhouse_reply(
        reply_kafka, monkeypatch, alter, repaired=True,
    )
    # Unlike a malformed frame, error completes the slot and is not replaced by a later ok.
    assert complete_before_poll == [False, False, True, True]
    assert error is not None and result is None


@pytest.mark.parametrize("escaped", [False, True], ids=["plain-items", "escaped-items"])
def test_isolated_fetch_accepts_genuinely_empty_reply(reply_kafka, escaped):
    broker = reply_kafka("auto")
    fetch = _strict_fetch(broker)
    broker.assign(0)

    def encode(reply):
        if reply["backend"] != "clickhouse":
            return (wire(reply),)
        raw = wire({**reply, "items": []})
        return (raw.replace(b'"items":[]', rb'"it\u0065ms":[]', 1) if escaped else raw,)

    broker.encode_replies = encode
    result = fetch.query(**_query("fetch"))
    key, _ = _sent_queries(broker.sent, "fetch")
    assert broker.probes == [None] and broker.direct == []
    graph, empty = broker.consumer.polled
    assert (rb'"it\u0065ms":[]' if escaped else b'"items":[]') in empty
    assert [
        (r["backend"], r["correlation_id"], r["status"], r["items"])
        for r in map(json.loads, (graph, empty))
    ] == [("neo4j", key.decode(), "ok", ROWS["neo4j"]), ("clickhouse", key.decode(), "ok", [])]
    assert result["items"] == ROWS["neo4j"] and result["degraded"] == []


@pytest.mark.parametrize("op", list(ROUTES))
def test_ordinary_orchestrator_keeps_dispatch_when_unready(reply_kafka, monkeypatch, op):
    monkeypatch.delenv("BL_PERSONAL_ISOLATED", raising=False)
    broker = reply_kafka(isolated=False)  # No HybridFetch (ordinary, non-isolated startup).
    assert broker.consumer.assignment() == []
    result = broker.orch.query(**_query(op))
    assert broker.orch._ready.waits == [False]
    _sent_queries(broker.sent, op)
    assert result["items"] == [] and result["degraded"] == sorted(ROUTES[op])
    assert not broker.consumer.polled and not broker.direct
