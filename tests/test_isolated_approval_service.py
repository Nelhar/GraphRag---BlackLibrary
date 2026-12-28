"""I22-03/04: offline acceptance of the L1 owner and its separate CLIs."""

import builtins
import importlib
import inspect
import io
import json
import os
import re
import socket
import sqlite3
import sys
import threading
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest
from common import delete_authority, isolated_ipc, kafka_security
from common.deletion_fence import Fence
from common.destructive import SIGNATURE_FIELD, verify_event
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from isolated_owner_fixture import forget, ordinary
from l1 import L1Store

DLQ = "graphrag.dlq.v1"
INGEST = "graphrag.ingest.v1"
DIM = 4
QUEUE_TABLES = {
    "l1_entries", "l1_vec", "ingest_batches", "ingest_failures",
    "pending_writes", "approval_jobs", "isolated_dlq_positions",
}


class _EndOfInput(BaseException):
    """Stop a polling loop without a retry handler swallowing the signal."""


class _CommitFailed(Exception):
    pass


@dataclass(frozen=True)
class _Position:
    topic: str
    partition: int
    offset: int
    error: object = None


class _Message:
    def __init__(self, offset=41, *, partition=3, topic=DLQ, raw=None):
        self.position = _Position(topic, partition, offset)
        self._raw = raw if raw is not None else json.dumps({
            "op": "upsert", "batch_id": "i22-batch", "correlation_id": "i22-correlation",
            "source": {"source_id": "i22-source"},
            "failure": {"worker": "neo4j", "kind": "error", "last_error": "i22-failure"},
        }).encode()

    def value(self):
        return self._raw

    def key(self):
        return b"i22-private-kafka-key"

    def error(self):
        return None

    def topic(self):
        return self.position.topic

    def partition(self):
        return self.position.partition

    def offset(self):
        return self.position.offset


class _Broker:
    def __init__(self, messages, observe=lambda: (), *, fail_commit=False, partition_error=None):
        self.input = iter(messages)
        self.observe = observe
        self.fail_commit = fail_commit
        self.partition_error = partition_error
        self.polled = []
        self.commits = []
        self.subscribe = Mock()
        self.close = Mock()

    def poll(self, *_args, **_kwargs):
        msg = next(self.input, None)
        if msg is None:
            raise _EndOfInput
        self.polled.append(msg.position)
        return msg

    def commit(self, message=None, offsets=None, asynchronous=True):
        if message is not None:
            assert offsets is None
            offsets = [_Position(message.topic(), message.partition(), message.offset() + 1)]
        assert offsets is not None, "commit must identify the processed position"
        offsets = [_Position(tp.topic, tp.partition, tp.offset) for tp in offsets]
        # Independent connection: a write visible only on the writer is insufficient.
        self.commits.append((offsets, asynchronous, self.observe()))
        if self.fail_commit:
            raise _CommitFailed("synthetic commit failure")
        return [_Position(tp.topic, tp.partition, tp.offset, self.partition_error) for tp in offsets]


@pytest.fixture
def offline(monkeypatch, tmp_path):
    attempts = []

    def forbidden(*_args, **_kwargs):
        attempts.append("network")
        raise AssertionError("I22 offline tests must not use sockets or DNS")

    class NoSocket(socket.socket):
        __new__ = staticmethod(forbidden)

    monkeypatch.setattr(socket, "socket", NoSocket)
    for name in ("socketpair", "create_connection", "getaddrinfo", "getnameinfo",
                 "gethostbyname", "gethostbyname_ex", "gethostbyaddr"):
        monkeypatch.setattr(socket, name, forbidden)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("SQLITE_PATH", str(tmp_path / "queue # i22.sqlite"))
    monkeypatch.setenv("BL_DELETE_PRIVATE_KEY_FILE", str(tmp_path / "unused-key.pem"))
    monkeypatch.setenv("BL_DELETE_FENCE", str(tmp_path / "unused-fence.sqlite"))
    monkeypatch.setattr(kafka_security, "kafka_bootstrap_servers", lambda *_: "synthetic.invalid:9092")
    monkeypatch.setattr(kafka_security, "kafka_tls", lambda: {})
    kafka = ModuleType("confluent_kafka")
    kafka.Consumer = Mock(side_effect=AssertionError("unexpected Consumer"))
    kafka.Producer = Mock(side_effect=AssertionError("unexpected Producer"))
    kafka.TopicPartition = _Position
    kafka.KafkaException = _CommitFailed
    monkeypatch.setitem(sys.modules, "confluent_kafka", kafka)
    if (legacy := sys.modules.get("dlq_watcher")) is not None:
        monkeypatch.setattr(legacy, "Consumer", kafka.Consumer)
        monkeypatch.setattr(legacy, "kafka_bootstrap_servers", kafka_security.kafka_bootstrap_servers)
        monkeypatch.setattr(legacy, "kafka_tls", kafka_security.kafka_tls)

    def fresh(name):
        # Re-import after the boundary substitutions, even in a full test run.
        monkeypatch.setitem(sys.modules, name, None)
        del sys.modules[name]
        return importlib.import_module(name)

    yield SimpleNamespace(kafka=kafka, fresh=fresh)
    assert attempts == []


@pytest.fixture
def queue(tmp_path):
    path = tmp_path / "dlq # i22.sqlite"

    # These direct calls exercise the DLQ loop, not the queue lifecycle.
    with closing(L1Store(str(path), DIM)._conn) as db, db:
        db.execute("""CREATE TABLE IF NOT EXISTS isolated_dlq_positions (
            topic TEXT NOT NULL, partition INTEGER NOT NULL, offset INTEGER NOT NULL,
            PRIMARY KEY (topic, partition, offset)
        ) WITHOUT ROWID""")

    def observe():
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            return list(db.execute("SELECT batch_id, item_id, error, summary FROM ingest_failures ORDER BY rowid"))

    return SimpleNamespace(path=path, observe=observe, open=lambda: L1Store(str(path), DIM))


def _next(msg):
    p = msg.position
    return _Position(p.topic, p.partition, p.offset + 1)


@pytest.fixture
def drive_dlq(offline, queue):
    def run(broker, *, outcome=(), setup=None):
        factory = offline.kafka.Consumer
        factory.reset_mock()
        factory.side_effect = None
        factory.return_value = broker
        service = offline.fresh("isolated_approval_service")
        store = queue.open()
        with closing(store._conn):
            if setup:
                setup(store._conn)
            try:
                service.run_dlq(store)
            except (_EndOfInput, *outcome):
                pass
        factory.assert_called_once()
        broker.subscribe.assert_called_once_with([DLQ])
        return factory.call_args.args[0]

    return run


def test_dlq_writes_before_synchronous_commit(drive_dlq, queue):
    message = _Message()
    broker = _Broker([message], queue.observe)
    config = drive_dlq(broker)
    rows = queue.observe()
    assert len(rows) == 1 and rows[0][:3] == ("i22-batch", "i22-source", "i22-failure")
    assert broker.commits == [([_next(message)], False, rows)], "saved DLQ position was not synchronously committed"
    assert config["enable.auto.commit"] is False
    assert config["group.id"] == "graphrag-mcp-dlq"


def test_dlq_replay_after_kafka_commit_failure_is_deduplicated_on_reopen(drive_dlq, queue):
    first = _Message()
    broker = _Broker([first], queue.observe, fail_commit=True)
    drive_dlq(broker, outcome=(_CommitFailed,))
    stored = queue.observe()
    assert len(stored) == 1
    assert broker.commits == [([_next(first)], False, stored)]

    # Same Kafka key and body in every record. All three coordinates must matter.
    replay = _Message()
    other_partition = _Message(partition=4)
    other_offset = _Message(offset=42)
    other_topic = _Message(topic="synthetic-other-dlq.v1")
    batch = [replay, other_partition, other_offset, other_topic]
    restarted = _Broker(batch, queue.observe)
    drive_dlq(restarted)
    rows = queue.observe()
    assert rows == stored * 4
    assert restarted.commits == [([_next(msg)], False, stored * count)
                                 for count, msg in enumerate(batch, 1)]


def test_dlq_failed_sqlite_write_cannot_skip_a_position(drive_dlq, queue):
    def fail_insert(db):
        db.execute("""CREATE TEMP TRIGGER reject_failure BEFORE INSERT ON ingest_failures
                      BEGIN SELECT RAISE(ABORT, 'synthetic write failure'); END""")

    first, later = _Message(), _Message(offset=42)
    broker = _Broker([first, later], queue.observe)
    drive_dlq(broker, setup=fail_insert, outcome=(sqlite3.Error,))
    assert broker.polled == [first.position]
    assert broker.commits == [] and queue.observe() == []

    # Reopen with the trigger gone. No committed dedup position can hide the failed insert.
    restarted = _Broker([first], queue.observe)
    drive_dlq(restarted)
    rows = queue.observe()
    assert len(rows) == 1 and restarted.commits == [([_next(first)], False, rows)]


def test_dlq_partition_commit_error_stops_before_next_poll_and_replays_once(drive_dlq, queue):
    first, later = _Message(), _Message(offset=42)
    broker = _Broker([first, later], queue.observe, partition_error=object())
    drive_dlq(broker, outcome=(RuntimeError, _CommitFailed))
    rows = queue.observe()
    assert len(rows) == 1 and broker.commits == [([_next(first)], False, rows)]
    assert broker.polled == [first.position]
    broker.close.assert_called_once_with()

    restarted = _Broker([first], queue.observe)
    drive_dlq(restarted)
    assert queue.observe() == rows and restarted.commits == [([_next(first)], False, rows)]


@pytest.mark.parametrize("raw", [
    b'{"raw":"i22-private-body"',
    b'["i22-private-body"]',
], ids=["broken-json", "non-object"])
def test_dlq_records_invalid_payload_without_leaking_it(drive_dlq, queue, caplog, capsys, raw):
    message = _Message(raw=raw)
    broker = _Broker([message], queue.observe)
    drive_dlq(broker)
    rows = queue.observe()
    assert len(rows) == 1 and broker.commits == [([_next(message)], False, rows)]
    output = capsys.readouterr()
    for private in ("i22-private-body", "i22-private-kafka-key"):
        assert private not in repr(rows) + caplog.text + output.out + output.err


class _Producer:
    def __init__(self):
        self.records = []
        self.deliveries = []
        self.schedule = []

    def produce(self, topic, *, key, value, callback=None, on_delivery=None, **_kwargs):
        self.records.append((topic, key, value, callback or on_delivery))

    def flush(self, *_args, **_kwargs):
        while self.schedule:
            index, error = self.schedule.pop(0)
            topic, key, value, callback = self.records[index]
            self.deliveries.append((index, error))
            callback(error, SimpleNamespace(topic=lambda: topic, key=lambda: key, value=lambda: value))
        return 0  # Zero queued records is not a delivery receipt.

    poll = flush


@pytest.mark.parametrize("mode", ["ack", "no-callback", "delivery-error", "previous-ack"])
def test_publish_requires_this_delivery_callback_without_republish(offline, mode):
    service = offline.fresh("isolated_approval_service")
    producer = _Producer()
    key = "i22-key"
    previous, current = {"batch_id": "i22-previous"}, {"batch_id": "i22-current"}
    producer.schedule = [(0, None)]
    service.publish(producer, key, previous)
    assert producer.deliveries == [(0, None)]
    schedule = {
        "ack": [(1, None)], "no-callback": [],
        "delivery-error": [(1, _CommitFailed("synthetic delivery error"))], "previous-ack": [(0, None)],
    }[mode]
    producer.schedule = list(schedule)
    if mode == "ack":
        service.publish(producer, key, current)
    else:
        with pytest.raises((RuntimeError, _CommitFailed)):
            service.publish(producer, key, current)
    assert producer.deliveries == [(0, None), *schedule]
    assert [(topic, wire_key, json.loads(body)) for topic, wire_key, body, _ in producer.records] == [
        (INGEST, key.encode(), previous), (INGEST, key.encode(), current),
    ]


def _status(main, *args):
    try:
        return main(*args)
    except SystemExit as exc:
        return exc.code


@pytest.fixture
def cli(offline, monkeypatch):
    attempts = []

    def no_db(*_args, **_kwargs):
        attempts.append("SQLite")
        raise AssertionError("CLI must not open SQLite, even read-only")

    import _sqlite3

    for module in (sqlite3, sqlite3.dbapi2, _sqlite3):
        monkeypatch.setattr(module, "connect", no_db)
    client = Mock()
    factory = Mock(return_value=client)
    monkeypatch.setattr(isolated_ipc, "Client", factory)
    console = offline.fresh("isolated_cli")
    yield SimpleNamespace(main=console.main, client=client, factory=factory)
    assert attempts == []
    offline.kafka.Consumer.assert_not_called()
    offline.kafka.Producer.assert_not_called()


@pytest.mark.parametrize("channel,op,args,result", [
    ("diagnostics", "summary", {}, {"pending": 2, "failures": 1}),
    ("operator", "show", {"pid": 17}, {"id": 17, "status": "pending"}),
    ("operator", "approve", {"pid": 17}, {"approved": 17, "batch_id": "i22-batch"}),
    ("operator", "reject", {"pid": 17}, True),
])
def test_cli_uses_only_the_named_channel_and_prints_json(cli, capsys, channel, op, args, result):
    cli.client.call.return_value = result
    argv = [channel, op, *[str(arg) for arg in args.values()]]
    assert _status(cli.main, argv) in (None, 0)
    cli.factory.assert_called_once()
    assert cli.factory.call_args.args == (channel,)
    cli.client.call.assert_called_once_with(op, args)
    assert json.loads(capsys.readouterr().out) == result


@pytest.mark.parametrize("channel,op,tail,error", [
    ("diagnostics", "summary", [], RuntimeError("IPC channel unavailable")),
    ("operator", "approve", ["17"], TimeoutError("IPC exchange interrupted")),
])
def test_cli_fails_closed_without_retry_or_false_zero(cli, capsys, channel, op, tail, error):
    cli.client.call.side_effect = error
    assert _status(cli.main, [channel, op, *tail]) not in (0, None)
    cli.factory.assert_called_once()
    assert cli.factory.call_args.args == (channel,)
    cli.client.call.assert_called_once_with(op, {"pid": 17} if tail else {})
    assert not capsys.readouterr().out.strip()


@pytest.mark.parametrize("argv", [
    ["diagnostics", "approve", "17"],
    ["diagnostics", "reject", "17"],
    ["operator", "summary"],
    ["operator", "approve", '{"pid":17,"channel":"admin"}'],
    ["operator", "reject", "17", "--channel", "diagnostics"],
])
def test_cli_rejects_cross_channel_or_user_selected_destination(cli, capsys, argv):
    assert _status(cli.main, argv) not in (None, 0)
    cli.factory.assert_not_called()
    assert not capsys.readouterr().out.strip()


class _Flock(ModuleType):
    LOCK_EX, LOCK_NB, LOCK_UN = 2, 4, 8

    def __init__(self, volume):
        super().__init__("fcntl")
        self.volume = volume
        self.fd = None
        self.inode = None
        self.acquisitions = []
        self.contentions = 0

    @staticmethod
    def identity(stat):
        return stat.st_dev, stat.st_ino

    def held(self):
        if self.fd is None:
            return False
        try:
            return self.identity(os.fstat(self.fd)) == self.inode
        except OSError:
            return False

    def flock(self, file, flags):
        fd = file if isinstance(file, int) else file.fileno()
        inode = self.identity(os.fstat(fd))
        if flags == self.LOCK_UN:
            assert self.held() and fd == self.fd
            self.fd = None
            return
        assert flags & self.LOCK_EX, "queue lock must be exclusive"
        assert inode in {self.identity(p.stat()) for p in self.volume.iterdir()}, "lock off queue volume"
        if self.held() and inode == self.inode:
            assert flags & self.LOCK_NB, "a second owner must refuse without blocking"
            self.contentions += 1
            raise BlockingIOError(11, "synthetic queue lock contention")
        self.fd, self.inode = fd, inode
        self.acquisitions.append(inode)


@pytest.fixture
def temporary_writes_only(monkeypatch, tmp_path):
    def check(file):
        if not isinstance(file, int):
            assert Path(os.fsdecode(file)).resolve().is_relative_to(tmp_path), "write outside synthetic volume"

    def wrap_open(original):
        def guarded(file, mode="r", *args, **kwargs):
            if any(flag in mode for flag in "wax+"):
                check(file)
            return original(file, mode, *args, **kwargs)

        return guarded

    original_open, original_mkdir = os.open, os.mkdir

    def open_fd(path, flags, *args, **kwargs):
        if flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC):
            check(path)
        return original_open(path, flags, *args, **kwargs)

    def mkdir(path, *args, **kwargs):
        check(path)
        return original_mkdir(path, *args, **kwargs)

    monkeypatch.setattr(builtins, "open", wrap_open(builtins.open))
    monkeypatch.setattr(io, "open", wrap_open(io.open))
    monkeypatch.setattr(os, "open", open_fd)
    monkeypatch.setattr(os, "mkdir", mkdir)


def _queue_schema(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return dict(db.execute("SELECT name, sql FROM sqlite_schema WHERE type = 'table'"))


def _file_state(path):
    if path.exists():
        stat = path.stat()
        return _Flock.identity(stat), stat.st_mtime_ns, path.read_bytes()
    return None


def _refuses(action, *args):
    try:
        return _status(action, *args) not in (0, None)
    except (OSError, ValueError, RuntimeError, sqlite3.Error):
        return True


@pytest.fixture
def initialize(offline, monkeypatch, temporary_writes_only):
    def run(path, lock):
        unexpected = Mock(side_effect=AssertionError("initialization is a queue-only operation"))
        with monkeypatch.context() as setup:
            setup.setitem(sys.modules, "fcntl", lock)
            setup.setenv("SQLITE_PATH", str(path))
            setup.setenv("EMBED_DIM", str(DIM))
            for variable in ("BL_DELETE_FENCE", "BL_DELETE_PRIVATE_KEY_FILE", "BL_KAFKA_TLS_DIR",
                             "KAFKA_BOOTSTRAP_SERVERS"):
                setup.delenv(variable, raising=False)
            for module, name in ((threading, "Thread"), (os, "_exit"), (isolated_ipc, "serve"),
                                 (isolated_ipc, "Client"), (kafka_security, "kafka_bootstrap_servers"),
                                 (kafka_security, "kafka_tls")):
                setup.setattr(module, name, unexpected)
            service = offline.fresh("isolated_approval_service")
            setup.setattr(service, "Owner", unexpected)
            setup.setattr(service, "run_dlq", unexpected)
            try:
                return service.initialize_queue()
            finally:
                unexpected.assert_not_called()
                offline.kafka.Producer.assert_not_called()
                offline.kafka.Consumer.assert_not_called()

    return run


def test_initialize_queue_creates_complete_l1_under_lock_and_closes(offline, initialize, tmp_path, monkeypatch):
    path = Path(os.environ["SQLITE_PATH"])
    lock = _Flock(tmp_path)
    original_flock = lock.flock
    connections = []
    sql_under_lock = []
    connect = sqlite3.connect

    def acquire_before_create(fd, flags):
        if flags & lock.LOCK_EX:
            assert not path.exists(), "queue file created before the volume lock"
        return original_flock(fd, flags)

    def observe_open(database, *args, **kwargs):
        assert lock.held(), "SQLite opened before the queue volume lock"
        db = connect(database, *args, **kwargs)
        db.set_trace_callback(lambda _statement: sql_under_lock.append(lock.held()))
        connections.append(db)
        return db

    monkeypatch.setattr(lock, "flock", acquire_before_create)
    with monkeypatch.context() as probe:
        probe.setattr(sqlite3, "connect", observe_open)
        try:
            assert _status(initialize, path, lock) in (None, 0)
            assert len(lock.acquisitions) == 1 and not lock.held()
            assert connections, "no SQLite connection was observed"
            assert sql_under_lock and all(sql_under_lock), "initialization ran SQL outside the volume lock"
            for db in connections:
                with pytest.raises(sqlite3.ProgrammingError, match="closed"):
                    db.execute("SELECT 1")
        finally:
            for db in connections:
                db.close()

    schema = _queue_schema(path)
    assert QUEUE_TABLES <= schema.keys()
    assert f"float[{DIM}]" in "".join(schema["l1_vec"].lower().split())
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        assert [(row[1], row[5]) for row in db.execute("PRAGMA table_info(isolated_dlq_positions)")] == [
            ("topic", 1), ("partition", 2), ("offset", 3),
        ]
        for table in ("pending_writes", "approval_jobs", "ingest_failures", "isolated_dlq_positions"):
            assert db.execute(f"SELECT COUNT(*) FROM {table}").fetchone() == (0,)


@pytest.mark.parametrize("existing", ["queue", "empty-file"])
def test_initialize_queue_refuses_an_existing_file(offline, initialize, tmp_path, existing):
    path = Path(os.environ["SQLITE_PATH"])
    lock = _Flock(tmp_path)
    if existing == "queue":
        assert _status(initialize, path, lock) in (None, 0)
    else:
        path.touch()
    before = _file_state(path)
    assert before is not None
    assert _refuses(initialize, path, lock)
    assert _file_state(path) == before
    assert not lock.held()


def test_initialize_queue_refuses_a_busy_lock_without_opening_sqlite(offline, initialize, tmp_path, monkeypatch):
    path = Path(os.environ["SQLITE_PATH"])
    lock = _Flock(tmp_path)
    lock_path = path.with_name(f".{path.name}.owner.lock")
    connect = Mock(side_effect=AssertionError("SQLite must not open while another owner holds the lock"))
    monkeypatch.setattr(sqlite3, "connect", connect)
    with lock_path.open("a+b") as held:
        lock.flock(held, lock.LOCK_EX | lock.LOCK_NB)
        assert _refuses(initialize, path, lock)
        assert lock.contentions == 1 and lock.held()
        assert set(tmp_path.iterdir()) == {lock_path}
        connect.assert_not_called()
    assert not lock.held()


def test_main_holds_one_queue_lock_and_exports_separate_channels(offline, tmp_path, monkeypatch,
                                                               initialize):
    lock = _Flock(tmp_path)
    monkeypatch.setitem(sys.modules, "fcntl", lock)
    monkeypatch.setenv("EMBED_DIM", str(DIM))
    path = Path(os.environ["SQLITE_PATH"])
    # Startup opens a prepared queue; creating one is a separate operator action.
    assert _status(initialize, path, lock) in (None, 0)
    assert QUEUE_TABLES <= _queue_schema(path).keys()
    assert len(lock.acquisitions) == 1 and not lock.held()
    init_inode = lock.acquisitions[0]
    connections = []
    producer = Mock()
    offline.kafka.Producer.side_effect = None
    offline.kafka.Producer.return_value = producer
    thread = Mock()
    make_thread = Mock(return_value=thread)
    thread_signature = inspect.signature(threading.Thread)

    def start_worker():
        assert lock.held()
        bound = thread_signature.bind(*make_thread.call_args.args, **make_thread.call_args.kwargs)
        bound.apply_defaults()
        args = bound.arguments
        try:
            args["target"](*args["args"], **(args["kwargs"] or {}))
        except _EndOfInput:
            pass

    thread.start.side_effect = start_worker
    monkeypatch.setattr(threading, "Thread", make_thread)
    monkeypatch.setattr(os, "_exit", Mock(side_effect=_EndOfInput))

    connect = sqlite3.connect

    def observe_open(database, *args, **kwargs):
        assert lock.held(), "SQLite opened before the queue volume lock"
        db_name = os.fsdecode(database)
        assert Path(db_name) == path or db_name.partition("?")[0] == path.as_uri()
        db = connect(database, *args, **kwargs)
        connections.append(db)
        return db

    monkeypatch.setattr(sqlite3, "connect", observe_open)

    def serve(channels, dispatch):
        channels = tuple(channels)
        assert len(channels) == 5
        assert set(channels) == {"state", "editor", "admin", "operator", "diagnostics"}
        assert lock.held()
        assert lock.acquisitions == [init_inode, init_inode], "initializer and main must lock the same inode"
        assert connections
        opened = len(connections)
        make_owner.assert_called_once()
        store = make_owner.call_args.args[0]
        make_thread.assert_called_once()
        thread.start.assert_called_once_with()
        run_dlq.assert_called_once_with(store)

        # Re-enter startup while the first service is active. The fake inode lock
        # must exclude it before a second store, listener or worker is started.
        assert _refuses(service.main)
        assert lock.contentions == 1 and lock.held()
        assert len(connections) == opened
        offline.kafka.Producer.assert_called_once()
        make_owner.assert_called_once()
        make_thread.assert_called_once()

        draft = {"tool": "kb_link", "key": "i22-from", "ledger": None, "event": {
            "v": 1, "op": "upsert", "ts": "2030-01-02T00:00:00Z", "origin": "human",
            "batch_id": "i22-batch", "correlation_id": "i22-correlation",
            "relations": [{"from": "i22-from", "rel": "USES", "to": "i22-to"}],
        }}
        pid = dispatch("editor", "submit", draft)
        args = {"pid": pid}
        assert dispatch("diagnostics", "summary", {}) == {"pending": 1, "failures": 0}
        for op in ("show", "approve", "reject"):
            with pytest.raises(PermissionError):
                dispatch("diagnostics", op, args)
        assert dispatch("operator", "show", args)["status"] == "pending"
        producer.produce.assert_not_called()
        assert dispatch("operator", "reject", args) is True
        assert dispatch("diagnostics", "summary", {}) == {"pending": 0, "failures": 0}
        assert lock.held()

    listener = Mock(side_effect=serve)
    monkeypatch.setattr(isolated_ipc, "serve", listener)
    service = offline.fresh("isolated_approval_service")
    run_dlq = Mock(side_effect=_EndOfInput)
    monkeypatch.setattr(service, "run_dlq", run_dlq)
    make_owner = Mock(wraps=service.Owner)
    monkeypatch.setattr(service, "Owner", make_owner)
    try:
        assert _status(service.main) in (None, 0)
        listener.assert_called_once()
        assert not lock.held(), "service returned without releasing the lock"
    finally:
        for db in connections:
            db.close()


@pytest.mark.parametrize("loss", ["missing", "empty", "approval_jobs", "isolated_dlq_positions"])
def test_main_refuses_lost_queue_before_recreating_state_or_starting_resources(
    offline, tmp_path, monkeypatch, initialize, loss,
):
    path = Path(os.environ["SQLITE_PATH"])
    lock = _Flock(tmp_path)
    if loss == "empty":
        path.write_bytes(b"")
    elif loss != "missing":
        previous = path.with_name("previous # i22.sqlite")
        assert _status(initialize, previous, lock) in (None, 0)
        assert QUEUE_TABLES <= _queue_schema(previous).keys()
        store = L1Store(str(previous), DIM)
        with closing(store._conn):
            pid = store.pending_add("editor", "kb_link", "i22-from", {
                "op": "upsert", "agent": "editor", "relations": [{"from": "i22-from", "rel": "USES", "to": "i22-to"}],
            }, None, "i22 saved link")
            job = store.prepare_approval(pid, lambda: ("i22-old-correlation", "i22-old-batch"),
                                         lambda: "2030-01-02T00:00:00Z")
            assert job["state"] == "queued"
            with store._conn as db:
                db.execute("INSERT INTO isolated_dlq_positions (topic, partition, offset) VALUES (?, ?, ?)",
                           (DLQ, 3, 41))
        previous_state = _file_state(previous)
        path.write_bytes(previous.read_bytes())
        with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db, db:
            db.execute(f"DROP TABLE {loss}")
            assert db.execute("SELECT id, status FROM pending_writes").fetchall() == [(pid, "approved")]
        schema_before = _queue_schema(path)
        assert loss not in schema_before and QUEUE_TABLES - {loss} <= schema_before.keys()
    before = _file_state(path)

    monkeypatch.setitem(sys.modules, "fcntl", lock)
    monkeypatch.setenv("EMBED_DIM", str(DIM))
    newly_created = []
    ddl = []
    connect = sqlite3.connect

    def observe_statement(statement):
        if "CREATE TABLE" in " ".join(statement.upper().split()):
            ddl.append(statement)

    def observe_open(*args, **kwargs):
        assert lock.held(), "SQLite opened before the queue volume lock"
        connection = connect(*args, **kwargs)
        connection.set_trace_callback(observe_statement)
        if loss == "missing" and path.exists():
            newly_created.append(True)
        return connection

    offline.kafka.Producer.side_effect = None
    offline.kafka.Producer.return_value = Mock()
    offline.kafka.Consumer.side_effect = None
    offline.kafka.Consumer.return_value = _Broker([])
    thread = Mock(ident=None)
    make_thread = Mock(return_value=thread)
    thread_signature = inspect.signature(threading.Thread)

    def start_worker():
        bound = thread_signature.bind(*make_thread.call_args.args, **make_thread.call_args.kwargs)
        bound.apply_defaults()
        args = bound.arguments
        try:
            args["target"](*args["args"], **(args["kwargs"] or {}))
        except _EndOfInput:
            pass

    thread.start.side_effect = start_worker
    monkeypatch.setattr(threading, "Thread", make_thread)
    monkeypatch.setattr(os, "_exit", Mock(side_effect=_EndOfInput))
    listener = Mock()
    monkeypatch.setattr(isolated_ipc, "serve", listener)
    with monkeypatch.context() as probe:
        probe.setattr(sqlite3, "connect", observe_open)
        service = offline.fresh("isolated_approval_service")
        run_dlq = Mock(wraps=service.run_dlq)
        probe.setattr(service, "run_dlq", run_dlq)
        refused = _refuses(service.main)

    after = _file_state(path)
    state = "unchanged" if before == after else "created" if before is None else "modified"
    calls = (offline.kafka.Producer.call_count, offline.kafka.Consumer.call_count,
             make_thread.call_count, run_dlq.call_count, listener.call_count)
    assert (refused, state, bool(newly_created), bool(ddl), calls) == (
        True, "unchanged", False, False, (0, 0, 0, 0, 0),
    ), (
        f"refused={refused}, DB={state}, open_created_file={bool(newly_created)}, "
        f"CREATE TABLE attempted={bool(ddl)}, calls (producer, consumer, thread, DLQ, IPC)={calls}"
    )
    assert not lock.held()
    if loss not in ("missing", "empty"):
        assert _queue_schema(path) == schema_before
        assert _file_state(previous) == previous_state


@pytest.fixture
def unknown_deletion(offline, tmp_path, monkeypatch, initialize):
    path = Path(os.environ["SQLITE_PATH"])
    assert _status(initialize, path, _Flock(tmp_path)) in (None, 0)
    fence_path = tmp_path / "fence # i22.sqlite"
    Fence.create(fence_path)
    fence = Fence(fence_path)
    epoch = fence.snapshot()
    monkeypatch.setenv("BL_DELETE_FENCE", str(fence_path))
    signer = Ed25519PrivateKey.generate()
    monkeypatch.setattr(delete_authority, "_operator_signer", lambda: signer)
    first = forget("Source", "i22-first-source", epoch)
    second = forget("Claim", "i22-next-claim", epoch)
    assert first["event"]["op_id"] != second["event"]["op_id"]

    service = offline.fresh("isolated_approval_service")
    producer = _Producer()  # flush returns zero but the broker receipt never arrives.
    store = L1Store(str(path), DIM, isolated_existing=True)
    with closing(store._conn):
        owner = service.Owner(store, publish=lambda key, event: service.publish(producer, key, event),
                              dimension=DIM)
        a = owner.dispatch("admin", "submit", first)
        with pytest.raises(RuntimeError, match="доставка неизвестна"):
            owner.dispatch("operator", "approve", {"pid": a})
        b = owner.dispatch("admin", "submit", second)

    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone() == ("delete",)
        assert db.execute("SELECT id, status FROM pending_writes ORDER BY id").fetchall() == [
            (a, "approved"), (b, "pending"),
        ]
        ((pid, state, acked_at, event_json),) = db.execute(
            "SELECT pending_id, state, acked_at, event_json FROM approval_jobs"
        ).fetchall()
        assert (pid, state, acked_at) == (a, "unknown", None)
    ((topic, key, body, _callback),) = producer.records
    event = json.loads(body)
    assert (topic, key, event, producer.deliveries) == (INGEST, first["key"].encode(), json.loads(event_json), [])
    assert event["op_id"] == first["event"]["op_id"]
    verify_event(event, topic, key, signer.public_key())
    assert fence.snapshot() == epoch  # No active claim and no generation advance.
    with closing(sqlite3.connect(fence_path.as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("SELECT op_id FROM deletion_operations").fetchall() == []
    return SimpleNamespace(path=path, a=a, b=b, fence=fence_path)


@pytest.fixture
def observe_queue_startup(offline, tmp_path, monkeypatch):
    def run(path, on_serve=None, *, producer=None):
        lock = _Flock(tmp_path)
        monkeypatch.setitem(sys.modules, "fcntl", lock)
        monkeypatch.setenv("SQLITE_PATH", str(path))
        monkeypatch.setenv("EMBED_DIM", str(DIM))
        producer = _Producer() if producer is None else producer
        offline.kafka.Producer.side_effect = None
        offline.kafka.Producer.return_value = producer
        offline.kafka.Consumer.side_effect = None
        offline.kafka.Consumer.return_value = _Broker([])
        listener = Mock(side_effect=on_serve)
        monkeypatch.setattr(isolated_ipc, "serve", listener)
        service = offline.fresh("isolated_approval_service")
        dlq = Mock(wraps=service.run_dlq)
        monkeypatch.setattr(service, "run_dlq", dlq)

        def thread(*, target, **_kwargs):
            def start():
                try:
                    target()
                except _EndOfInput:
                    pass
            return SimpleNamespace(start=start, ident=None)

        make_thread = Mock(side_effect=thread)
        monkeypatch.setattr(threading, "Thread", make_thread)
        monkeypatch.setattr(os, "_exit", Mock(side_effect=AssertionError("unexpected process exit")))
        sign = Mock(wraps=delete_authority.sign_event)
        monkeypatch.setattr(delete_authority, "sign_event", sign)
        refused = _refuses(service.main)
        assert not lock.held()
        calls = (offline.kafka.Producer.call_count, offline.kafka.Consumer.call_count,
                 make_thread.call_count, dlq.call_count, listener.call_count)
        return SimpleNamespace(refused=refused, calls=calls, producer=producer, sign=sign)

    return run


def _copy_queue(source):
    path = source.with_name("candidate # i22.sqlite")
    path.write_bytes(source.read_bytes())
    return path


def _sqlite_file_state(path):
    return tuple(_file_state(path.with_name(path.name + suffix)) for suffix in ("", "-journal", "-wal", "-shm"))


def _assert_queue_startup_refused(path, observe_queue_startup):
    before = _sqlite_file_state(path)
    probe = observe_queue_startup(path)
    unchanged = _sqlite_file_state(path) == before
    assert (probe.refused, unchanged, probe.calls) == (True, True, (0, 0, 0, 0, 0)), (
        f"refused={probe.refused}, DB unchanged={unchanged}, "
        f"calls (Producer, Consumer, thread, DLQ, IPC)={probe.calls}"
    )


@pytest.fixture
def queued_approval(offline, tmp_path, initialize, monkeypatch):
    def create(tool):
        path = tmp_path / "queued # i22.sqlite"
        assert _status(initialize, path, _Flock(tmp_path)) in (None, 0)
        service = offline.fresh("isolated_approval_service")
        agent = "editor"
        signer = None
        if tool == "kb_forget":
            fence_path = tmp_path / "queued fence # i22.sqlite"
            Fence.create(fence_path)
            monkeypatch.setenv("BL_DELETE_FENCE", str(fence_path))
            signer = Ed25519PrivateKey.generate()
            monkeypatch.setattr(delete_authority, "_operator_signer", lambda: signer)
            draft = forget("Source", "i22-queued-source", Fence(fence_path).snapshot())
            agent = "admin"
        else:
            draft, _ = ordinary(tool)
        publish = Mock(side_effect=AssertionError("preparing a queued job must not publish"))
        store = L1Store(str(path), DIM, isolated_existing=True)
        with closing(store._conn):
            owner = service.Owner(store, publish=publish, dimension=DIM)
            pid = owner.dispatch(agent, "submit", draft)
            job = store.prepare_approval(pid, lambda: ("i22-job-correlation", "i22-job-batch"),
                                         lambda: "2030-01-03T00:00:00Z")
            request = owner.dispatch("operator", "show", {"pid": pid})
        publish.assert_not_called()
        assert (request["status"], job["state"], job["acked_at"]) == ("approved", "queued", None)
        assert request["event"] == {**draft["event"], "agent": agent}
        assert (job["pending_id"], job["tool"], job["key"], job["agent"]) == (pid, tool, draft["key"], agent)
        assert request["ledger"] == json.loads(job["ledger_json"]) == draft["ledger"]
        expected = request["event"].copy()
        for field in ("batch_id", "correlation_id", "ts"):
            assert expected[field] != job[field]
            expected[field] = job[field]
        event = json.loads(job["event_json"])
        if signer is not None:
            assert SIGNATURE_FIELD not in expected
            verify_event(event, INGEST, job["key"].encode(), signer.public_key())
            del event[SIGNATURE_FIELD]
        assert event == expected
        return SimpleNamespace(path=path, pid=pid, request=request)

    return create


def _change_queue_event(path, table, pid, transform):
    keys = {"pending_writes": "id", "approval_jobs": "pending_id"}
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db, db:
        db.row_factory = sqlite3.Row

        def pair():
            return {name: dict(db.execute(f"SELECT * FROM {name} WHERE {key} = ?", (pid,)).fetchone())
                    for name, key in keys.items()}

        before = pair()
        original = before[table]["event_json"]
        modified = transform(original)
        assert modified != original
        assert db.execute(f"UPDATE {table} SET event_json = ? WHERE {keys[table]} = ?",
                          (modified, pid)).rowcount == 1
        before[table]["event_json"] = modified
        assert pair() == before  # Both rows, including all metadata outside the changed event.


@pytest.mark.parametrize("tool,table,field_path,value", [
    pytest.param("kb_link", "approval_jobs", ("relations", 0, "to"), "i22-other-destination",
                 id="job-destination"),
    pytest.param("kb_link", "pending_writes", ("relations", 0, "to"), "i22-other-destination",
                 id="request-destination"),
    pytest.param("kb_link", "approval_jobs", ("i22_extra",), "i22-unexpected", id="job-extra-field"),
    pytest.param("kb_link", "approval_jobs", ("batch_id",), "i22-other-batch", id="job-batch-id"),
    pytest.param("kb_link", "approval_jobs", ("correlation_id",), "i22-other-correlation", id="job-correlation-id"),
    pytest.param("kb_link", "approval_jobs", ("ts",), "2030-01-04T00:00:00Z", id="job-ts"),
    pytest.param("kb_link", "approval_jobs", ("agent",), "admin", id="job-agent"),
    pytest.param("kb_ingest_image", "approval_jobs", ("chunks", 0, "index"), False, id="job-boolean-index"),
])
def test_main_refuses_inconsistent_queued_event(queued_approval, observe_queue_startup, tool, table, field_path, value):
    seed = queued_approval(tool)
    path = _copy_queue(seed.path)

    def replace_field(raw):
        event = json.loads(raw)
        *parents, field = field_path
        parent = event
        for part in parents:
            parent = parent[part]
        if type(value) is bool:
            # A plain decoded-dict comparison misses this JSON type change.
            assert type(parent[field]) is int and parent[field] == value
        parent[field] = value
        return json.dumps(event, ensure_ascii=False)

    _change_queue_event(path, table, seed.pid, replace_field)
    _assert_queue_startup_refused(path, observe_queue_startup)


@pytest.mark.parametrize("table", ["approval_jobs", "pending_writes"])
def test_main_refuses_duplicate_key_in_queued_event(queued_approval, observe_queue_startup, table):
    seed = queued_approval("kb_link")
    path = _copy_queue(seed.path)

    def duplicate_destination(raw):
        event = json.loads(raw)
        encoded = json.dumps(event, ensure_ascii=False, separators=(",", ":"))
        destination = json.dumps(event["relations"][0]["to"])
        key = '"to":'
        assert encoded.count(key) == 1
        duplicate = encoded.replace(key, f"{key} {destination}, {key}", 1)
        assert duplicate.count(key) == 2 and json.loads(duplicate) == event
        return duplicate

    _change_queue_event(path, table, seed.pid, duplicate_destination)
    _assert_queue_startup_refused(path, observe_queue_startup)


@pytest.mark.parametrize("tool", ["kb_link", "kb_ingest_claim", "kb_ingest_document", "kb_ingest_image", "kb_forget"])
def test_main_reopens_equivalent_queued_events_without_publish(queued_approval, observe_queue_startup, tool):
    seed = queued_approval(tool)
    path = _copy_queue(seed.path)
    _change_queue_event(path, "pending_writes", seed.pid,
                        lambda raw: "\n" + json.dumps(json.loads(raw), sort_keys=True) + "\n")
    _change_queue_event(path, "approval_jobs", seed.pid,
                        lambda raw: json.dumps(json.loads(raw), sort_keys=True, indent=2))
    before = _sqlite_file_state(path)

    def serve(_channels, dispatch):
        assert dispatch("operator", "show", {"pid": seed.pid}) == seed.request

    probe = observe_queue_startup(path, serve)
    assert not probe.refused and probe.calls == (1, 1, 1, 1, 1)
    assert probe.producer.records == []
    probe.sign.assert_not_called()
    assert _sqlite_file_state(path) == before


def test_main_reopens_intact_unknown_deletion_without_retry_or_next_deletion(unknown_deletion, observe_queue_startup):
    seed = unknown_deletion
    before, fence_before = _sqlite_file_state(seed.path), _sqlite_file_state(seed.fence)

    def serve(_channels, dispatch):
        assert dispatch("operator", "show", {"pid": seed.a})["status"] == "approved"
        assert dispatch("operator", "show", {"pid": seed.b})["status"] == "pending"
        with pytest.raises(RuntimeError, match="доставка неизвестна"):
            dispatch("operator", "approve", {"pid": seed.a})
        with pytest.raises((ValueError, RuntimeError)):
            dispatch("operator", "approve", {"pid": seed.b})

    producer = _Producer()  # Any new publication would receive a successful ACK.
    producer.schedule = [(0, None)]
    probe = observe_queue_startup(seed.path, serve, producer=producer)
    assert not probe.refused and probe.calls == (1, 1, 1, 1, 1)
    assert probe.producer.records == []
    probe.sign.assert_not_called()
    assert _sqlite_file_state(seed.path) == before and _sqlite_file_state(seed.fence) == fence_before


@pytest.mark.parametrize("sql", [
    pytest.param("DELETE FROM approval_jobs WHERE pending_id = ?", id="missing-job"),
    pytest.param("DELETE FROM pending_writes WHERE id = ?", id="missing-request"),
    pytest.param("UPDATE pending_writes SET status = 'rejected' WHERE id = ?", id="contradictory-status"),
    # Keep the substituted request internally consistent; only its pairing with the signed job is wrong.
    pytest.param("""UPDATE pending_writes SET key = 'i22-other-key',
                    event_json = json_set(event_json, '$.source.source_id', 'i22-other-key'),
                    preview = replace(preview, key, 'i22-other-key') WHERE id = ?""", id="mismatched-key"),
])
def test_main_refuses_broken_unknown_deletion_pair(unknown_deletion, observe_queue_startup, sql):
    seed = unknown_deletion
    path = _copy_queue(seed.path)
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db, db:
        assert db.execute(sql, (seed.a,)).rowcount == 1
    _assert_queue_startup_refused(path, observe_queue_startup)


def _unique_indexes(db, table):
    return {
        tuple(row[2] for row in db.execute("SELECT * FROM pragma_index_info(?)", (index[1],)))
        for index in db.execute("SELECT * FROM pragma_index_list(?)", (table,)) if index[2]
    }


@pytest.mark.parametrize("table, pattern, column_change", [
    pytest.param("pending_writes", r"(\bstatus\s+TEXT)\s+NOT NULL\b", ("status", 3, 0),
                 id="status-without-not-null"),
    pytest.param("pending_writes", r"(\bstatus\s+TEXT\s+NOT NULL)\s+DEFAULT 'pending'", ("status", 4, None),
                 id="status-without-default"),
    pytest.param("pending_writes", r"(\bcreated_at\s+TEXT)\s+DEFAULT \(datetime\('now'\)\)",
                 ("created_at", 4, None), id="created-at-without-default"),
    pytest.param("approval_jobs", r"(\bbatch_id\s+TEXT\s+NOT NULL)\s+UNIQUE\b", None,
                 id="job-batch-id-without-unique"),
])
def test_main_refuses_broken_queue_constraints(unknown_deletion, observe_queue_startup,
                                             table, pattern, column_change):
    path = _copy_queue(unknown_deletion.path)
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db, db:
        db.execute("BEGIN")
        (ddl,) = db.execute("SELECT sql FROM sqlite_schema WHERE name = ?", (table,)).fetchone()
        changed_ddl, edits = re.subn(pattern, r"\1", ddl, flags=re.IGNORECASE)
        assert edits == 1
        info_sql = "SELECT * FROM pragma_table_info(?) ORDER BY cid"
        expected_info = db.execute(info_sql, (table,)).fetchall()
        expected_unique = _unique_indexes(db, table)
        if column_change is not None:
            name, field, value = column_change
            (i,) = [i for i, row in enumerate(expected_info) if row[1] == name]
            row = expected_info[i]
            assert row[field] != value
            expected_info[i] = (*row[:field], value, *row[field + 1:])
        else:
            expected_unique.remove(("batch_id",))
        rows_sql = f"SELECT * FROM {table} ORDER BY rowid"
        rows = db.execute(rows_sql).fetchall()
        db.execute(f"ALTER TABLE {table} RENAME TO original_i22")
        db.execute(changed_ddl)
        db.execute(f"INSERT INTO {table} SELECT * FROM original_i22")
        db.execute("DROP TABLE original_i22")
        assert db.execute(info_sql, (table,)).fetchall() == expected_info  # Includes column names and PK.
        assert _unique_indexes(db, table) == expected_unique
        assert db.execute(rows_sql).fetchall() == rows
    _assert_queue_startup_refused(path, observe_queue_startup)
