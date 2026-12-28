"""Finite in-memory Kafka for I22; no broker, sockets or worker threads."""

import json
import socket
import threading
from collections import deque
from concurrent.futures import Future
from copy import deepcopy
from types import SimpleNamespace

import confluent_kafka
import pytest
from confluent_kafka import TopicPartition

REPLY = "graphrag.reply.v1"
TOPICS = {backend: f"graphrag.query.{backend}.v1" for backend in ("neo4j", "clickhouse")}
BROKER = "synthetic.invalid:1"
TIMEOUT_MS = 3000
ROWS = {
    "neo4j": [{"id": "i22-entity", "title": "I22 graph", "source_uri": None, "text": "Graph row"}],
    "clickhouse": [{"id": "i22-chunk", "title": "I22 chunks", "source_uri": None, "text": "Chunk row"}],
}


def wire(event):
    return json.dumps(event, separators=(",", ":")).encode("utf-8")


class _EndOfBatch(BaseException):
    """Stop the real, otherwise infinite poll loop after our finite input."""


class _Message:
    def __init__(self, value, *, topic, key):
        self._value, self._topic, self._key = value, topic, key

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def key(self):
        return self._key

    def error(self):
        return None


class _InlinePool:
    def __init__(self, **_kwargs):
        pass

    def submit(self, fn, *args, **kwargs):
        future = Future()
        future.set_result(fn(*args, **kwargs))
        return future


class _NoThread:
    def __init__(self, **_kwargs):
        pass

    def start(self):
        pass  # The fixture pumps the actual reply loop from flush().


class _NoWaitEvent(threading.Event):
    def __init__(self):
        super().__init__()
        self.waits = []

    def wait(self, timeout=None):
        ready = super().wait(0)  # Keep the actual flag and set()/clear() behavior.
        self.waits.append(ready)
        return ready


class _Consumer:
    def __init__(self):
        self.inbox = deque()
        self.polled = []
        self.partitions = []

    def subscribe(self, topics, on_assign=None, on_revoke=None, on_lost=None):
        self.topics = topics
        self.callbacks = {"on_assign": on_assign, "on_revoke": on_revoke,
                          "on_lost": on_lost or on_revoke}

    def assignment(self):
        return self.partitions.copy()

    def assign(self, partitions):
        self.partitions = list(partitions)

    def unassign(self):
        self.partitions = []

    def rebalance(self, name, partitions):
        if name == "on_lost":
            self.unassign()  # The broker has already taken away ownership.
        callback = self.callbacks[name]
        if callback is not None:
            callback(self, partitions)
        # Default eager librdkafka assignment if the app leaves it to the client.
        self.assign(partitions if name == "on_assign" else [])

    def poll(self, _timeout):
        if not self.inbox:
            raise _EndOfBatch
        msg = self.inbox.popleft()
        self.polled.append(msg.value())
        return msg


class _Producer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, *, key, value, **_kwargs):
        self.sent.append((topic, key, value))

    def poll(self, _timeout):
        return 0

    def flush(self, _timeout):
        return 0


def _blocked(*_args, **_kwargs):
    raise AssertionError("Unexpected external operation in isolated Kafka test")


@pytest.fixture
def offline_kafka(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("BL_PERSONAL_ISOLATED", "1")
    monkeypatch.setenv("EMBED_DIM", "1024")
    monkeypatch.setenv("QUERY_CONCURRENCY", "1")
    monkeypatch.setenv("BL_KAFKA_TLS_DIR", str(tmp_path))
    for name in ("socketpair", "create_connection", "getaddrinfo"):
        monkeypatch.setattr(socket, name, _blocked)
    monkeypatch.setattr(socket.socket, "__init__", _blocked)
    # Import before replacing the constructors so cached `from` imports do not
    # retain a temporary blocker after fixture teardown.
    import isolated_mcp  # noqa: F401
    from workers import query_responder  # noqa: F401

    monkeypatch.setattr(confluent_kafka, "Consumer", _blocked)
    monkeypatch.setattr(confluent_kafka, "Producer", _blocked)
    return monkeypatch


@pytest.fixture
def worker_kafka(offline_kafka):
    from workers import query_responder

    def run(backend, payloads, *, key, failure=None):
        consumer, producer, entries = _Consumer(), _Producer(), []
        for raw in payloads:
            # Keep the record key stable even when the value has malformed metadata.
            consumer.inbox.append(_Message(raw, topic=TOPICS[backend], key=key))

        def handle(event):
            # Observe the driver boundary before doing anything, including raising.
            entries.append(deepcopy(event))
            if failure is not None:
                raise failure
            return deepcopy(ROWS[backend])

        with offline_kafka.context() as patch:
            patch.setattr(query_responder, "Consumer", lambda _config: consumer)
            patch.setattr(query_responder, "Producer", lambda _config: producer)
            patch.setattr(query_responder, "ThreadPoolExecutor", _InlinePool)
            with pytest.raises(_EndOfBatch):
                query_responder.run(backend=backend, bootstrap_servers=BROKER, group_id=f"i22-{backend}",
                                    topic=TOPICS[backend], default_reply_topic=REPLY, handle=handle)
        assert consumer.topics == [TOPICS[backend]]
        assert consumer.polled == payloads
        return entries, producer.sent

    return run


class _ReplyBroker(_Producer):
    def __init__(self):
        super().__init__()
        self.consumer = _Consumer()
        self.probes = []
        self.direct = []
        self.probe_error = None
        self.missing = set()
        self._flushed = 0

    def list_topics(self, *, timeout):
        self.probes.append(self.probe_error)
        if self.probe_error is not None:
            raise self.probe_error
        return object()

    @staticmethod
    def encode_replies(reply):
        return (wire(reply),)

    def flush(self, timeout):
        batch = self.sent[self._flushed:]
        self._flushed = len(self.sent)
        for topic, key, raw in batch:
            backend = next(name for name, address in TOPICS.items() if address == topic)
            event = json.loads(raw)
            if self.consumer.assignment() and backend not in self.missing:
                reply = {"v": 1, "backend": backend, "correlation_id": event["correlation_id"],
                         "ts": event["ts"], "status": "ok", "items": ROWS[backend]}
                for payload in self.encode_replies(reply):
                    self.consumer.inbox.append(_Message(payload, topic=REPLY, key=key))
        with pytest.raises(_EndOfBatch):
            self.orch._consume_loop()
        return 0

    def assign(self, *partitions):
        self.consumer.rebalance("on_assign", [TopicPartition(REPLY, p) for p in partitions])

    def lose(self, callback):
        self.consumer.rebalance(callback, self.consumer.assignment())

    def direct_branch(self, backend, event):
        self.direct.append((backend, deepcopy(event)))
        return deepcopy(ROWS[backend])


@pytest.fixture
def reply_kafka(offline_kafka):
    import isolated_mcp
    import orchestrator

    broker = _ReplyBroker()
    patch = offline_kafka
    patch.setattr(orchestrator, "Producer", lambda _config: broker)
    patch.setattr(orchestrator, "Consumer", lambda _config: broker.consumer)
    patch.setattr(orchestrator, "ThreadPoolExecutor", _InlinePool)
    patch.setattr(orchestrator, "threading", SimpleNamespace(
        Event=_NoWaitEvent, Lock=threading.Lock, Thread=_NoThread,
    ))

    def start(mode="kafka", *, isolated=True):
        direct = {backend: lambda event, b=backend: broker.direct_branch(b, event) for backend in TOPICS}
        cls = isolated_mcp._ReadOrchestrator if isolated else orchestrator.Orchestrator
        settings = {} if isolated else {"reply_topic": REPLY}
        broker.orch = cls(bootstrap_servers=BROKER, query_timeout_ms=TIMEOUT_MS,
                          direct=direct, read_mode=mode, **settings)
        assert broker.consumer.topics == [REPLY]
        return broker

    return start
