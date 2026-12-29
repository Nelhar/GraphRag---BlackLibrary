"""A22R-02: exercise the socket policy installed by the real H22 fixture."""

import _socket
import asyncio
import os
import socket
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from importlib import import_module
from types import SimpleNamespace

import pytest
from anyio.from_thread import start_blocking_portal

import hybrid_routes_fixture as h22
from hybrid_routes_fixture import hybrid_lab  # noqa: F401
from revocation_helpers import _portal_options, _stub

UNIX = getattr(socket, "AF_UNIX", 1)  # Windows builds need not expose AF_UNIX.
WAKEUP = (UNIX, socket.SOCK_STREAM, 0)
DNS = ("getaddrinfo", "gethostbyname", "gethostbyname_ex", "gethostbyaddr", "getnameinfo")
METHODS = {
    "bind": (("127.0.0.1", 0),),
    "listen": (1,),
    "accept": (),
    "connect": (("127.0.0.1", 1),),
    "connect_ex": (("127.0.0.1", 1),),
    "sendto": (b"offline", ("127.0.0.1", 1)),
}


class _ReachedBackend(Exception):
    """The H22 guard leaked a call to a safe stand-in, never to the OS."""


def _trap(name):
    def reached(*_args, **_kwargs):
        raise _ReachedBackend(f"H22 did not block {name} before the safety trap")
    return reached


def _assert_blocked(call, *args, **kwargs):
    # The existing labs use either pytest.fail or AssertionError. A safety trap
    # (or an error from using a bogus descriptor) must not count as a denial.
    with pytest.raises((pytest.fail.Exception, AssertionError, PermissionError)):
        call(*args, **kwargs)


def _socket_backstop(patch, *, fake_posix=False, make_ends=None, on_init=None):
    """Put inert traps behind hybrid_lab, before it installs its own guard."""
    pending, wrapped, pairs = set(), [], []
    original_init = socket.socket.__init__
    native_pair = getattr(_socket, "socketpair", None)
    posix = fake_posix or os.name == "posix"

    def raw_pair(family=UNIX, type=socket.SOCK_STREAM, proto=0):
        if not posix or (family, type, proto) != WAKEUP:
            _trap("socketpair outside AF_UNIX/SOCK_STREAM/proto=0")()
        if fake_posix:
            fds = (101, 102)
            ends = (make_ends(fds) if make_ends else
                    tuple(SimpleNamespace(detach=lambda fd=fd: fd) for fd in fds))
        else:
            ends = native_pair(family, type, proto)
            fds = tuple(end.fileno() for end in ends)
        pairs.append(fds)
        pending.update(fds)
        return ends

    def init(sock, family=-1, type=-1, proto=-1, fileno=None):
        if (family, type, proto) != WAKEUP or fileno not in pending:
            _trap("socket construction outside the anonymous wakeup pair")()
        if on_init is not None:
            on_init(fileno)
        pending.remove(fileno)
        wrapped.append(fileno)
        if not fake_posix:
            original_init(sock, family, type, proto, fileno)

    if fake_posix or native_pair is not None:
        patch.setattr(_socket, "socketpair", raw_pair, raising=False)
    if fake_posix:
        patch.setattr(socket, "AF_UNIX", UNIX, raising=False)

        def pair(family=None, type=socket.SOCK_STREAM, proto=0):
            # Model the POSIX stdlib calling the raw pair and wrapping its FDs;
            # Windows' stdlib fallback cannot be used for this control.
            family = UNIX if family is None else family
            return tuple(socket.socket(family, type, proto, fileno=end.detach())
                         for end in _socket.socketpair(family, type, proto))

        patch.setattr(socket, "socketpair", pair)
    elif not posix:
        patch.setattr(socket, "socketpair", _trap("socket.socketpair on Windows"))
    class RawSocketTrap(_socket.socket):
        def __new__(cls, *_args, **_kwargs):
            _trap("direct raw socket construction")()

    patch.setattr(_socket, "socket", RawSocketTrap)
    patch.setattr(socket.socket, "__init__", init)
    for name in METHODS:
        patch.setattr(socket.socket, name, _trap(f"socket.socket.{name}"))
    patch.setattr(socket, "create_connection", _trap("socket.create_connection"))
    for module in (socket, _socket):
        patch.setattr(module, "SocketType", RawSocketTrap)
    for name in DNS:
        patch.setattr(socket, name, _trap(f"socket.{name}"))
        patch.setattr(_socket, name, _trap(f"_socket.{name}"), raising=False)
    return pairs, wrapped


@pytest.fixture
def native_guard(monkeypatch, tmp_path, request):
    monkeypatch.chdir(tmp_path)  # No repository .env in the fixture's cwd.
    trace = _socket_backstop(monkeypatch)
    _stub(monkeypatch, "neo4j", GraphDatabase=SimpleNamespace(driver=_trap("neo4j driver")))
    _stub(monkeypatch, "clickhouse_connect", get_client=_trap("ClickHouse driver"))
    _stub(monkeypatch, "confluent_kafka", Producer=_trap("Kafka producer"), Consumer=_trap("Kafka consumer"))
    request.getfixturevalue("hybrid_lab")
    return trace


@pytest.mark.parametrize("module", [socket, _socket], ids=["socket", "_socket"])
@pytest.mark.parametrize(("name", "args"), [
    ("getaddrinfo", ("synthetic.invalid", 1)),
    ("gethostbyname", ("synthetic.invalid",)),
    ("gethostbyname_ex", ("synthetic.invalid",)),
    ("gethostbyaddr", ("192.0.2.1",)),
    ("getnameinfo", (("192.0.2.1", 1), 0)),
], ids=DNS)
def test_hybrid_guard_denies_dns(native_guard, module, name, args):
    _assert_blocked(getattr(module, name), *args)


def test_hybrid_guard_denies_create_connection(native_guard):
    _assert_blocked(socket.create_connection, ("127.0.0.1", 1))


@pytest.mark.parametrize("name", METHODS)
def test_hybrid_guard_denies_socket_methods(native_guard, name):
    # Allocate only a Python object; no descriptor is opened.
    sock = socket.socket.__new__(socket.socket)
    _assert_blocked(getattr(sock, name), *METHODS[name])


@pytest.mark.parametrize("family", [socket.AF_INET, socket.AF_INET6, UNIX], ids=["ipv4", "ipv6", "unix"])
def test_hybrid_guard_denies_fresh_socket(native_guard, family):
    _assert_blocked(socket.socket, family, socket.SOCK_STREAM)


@pytest.mark.parametrize("module,name", [(_socket, "socket"), (_socket, "SocketType"), (socket, "SocketType")],
                         ids=["_socket.socket", "_socket.SocketType", "socket.SocketType"])
def test_hybrid_guard_denies_raw_socket_constructors(native_guard, module, name):
    _assert_blocked(getattr(module, name), socket.AF_INET, socket.SOCK_STREAM)


@pytest.mark.parametrize(("module", "constructor", "args"), [
    ("neo4j", "GraphDatabase.driver", ("bolt://synthetic.invalid:1",)),
    ("clickhouse_connect", "get_client", ()),
    ("confluent_kafka", "Producer", ({"bootstrap.servers": "synthetic.invalid:1"},)),
    ("confluent_kafka", "Consumer", ({"bootstrap.servers": "synthetic.invalid:1", "group.id": "offline"},)),
])
def test_hybrid_guard_denies_external_drivers(native_guard, module, constructor, args):
    try:
        factory = import_module(module)
    except ModuleNotFoundError as exc:
        assert exc.name == module
        return
    for name in constructor.split("."):
        factory = getattr(factory, name)
    _assert_blocked(factory, *args)


def test_hybrid_guard_keeps_the_native_asyncio_portal_working(native_guard):
    pairs, wrapped = native_guard
    # A worker portal exercises asyncio's cross-thread wakeup. On Windows use
    # the existing IOCP factory, not the default (TCP) Proactor self-pipe.
    with start_blocking_portal(backend_options=_portal_options()) as portal:
        assert portal.call(asyncio.sleep, 0, "offline wakeup") == "offline wakeup"
    if os.name == "posix":
        (fds,) = pairs
        assert tuple(wrapped) == fds and fds[0] != fds[1]
    else:
        assert not pairs and not wrapped
        _assert_blocked(socket.socketpair)
        _assert_blocked(socket.socketpair, *WAKEUP)
        _assert_blocked(socket.socket, *WAKEUP, fileno=101)


@pytest.fixture
def simulated_lab(monkeypatch, tmp_path, request):
    @contextmanager
    def activate(os_name, sys_platform):
        monkeypatch.chdir(tmp_path)
        # Simulate the policy branch only, not asyncio or the child/SQLite.
        # Restore host flags before returning control to pytest, even on failure.
        with monkeypatch.context() as platform:
            platform.setattr(h22, "Path", type(tmp_path))
            platform.setattr(h22, "ReaderProcess", lambda *_a, **_kw: nullcontext(object()))
            platform.setattr(h22, "create", lambda *_a, **_kw: "synthetic-rid")
            platform.setattr(os, "name", os_name)
            platform.setattr(sys, "platform", sys_platform)
            request.getfixturevalue("hybrid_lab")
            yield

    return activate


@pytest.fixture
def simulated_posix_guard(monkeypatch, simulated_lab):
    @contextmanager
    def activate(**backstop_options):
        trace = _socket_backstop(monkeypatch, fake_posix=True, **backstop_options)
        with simulated_lab("posix", "linux"):
            yield trace

    return activate


@pytest.mark.parametrize("explicit", [False, True], ids=["asyncio-defaults", "explicit-unix-stream"])
def test_posix_guard_allows_the_anonymous_wakeup_pair(simulated_posix_guard, explicit):
    with simulated_posix_guard() as (pairs, wrapped):
        ends = socket.socketpair(*WAKEUP) if explicit else socket.socketpair()
        assert len(ends) == 2 and ends[0] is not ends[1]
        assert pairs == [(101, 102)] and wrapped == [101, 102]


def test_posix_guard_denies_an_active_wakeup_fd_in_another_thread(simulated_posix_guard, monkeypatch):
    attempted = []
    with ThreadPoolExecutor(max_workers=1) as pool, simulated_posix_guard() as (_, wrapped):
        guarded_init = socket.socket.__init__

        def before_init(sock, family=-1, type=-1, proto=-1, fileno=None):
            if not attempted:
                # The owner waits with the permit live and passes the exact FD object.
                attempted.append(fileno)
                pool.submit(_assert_blocked, socket.socket, *WAKEUP, fileno=fileno).result(timeout=5)
            return guarded_init(sock, family, type, proto, fileno)

        monkeypatch.setattr(socket.socket, "__init__", before_init)
        socket.socketpair()
        assert attempted == [101] and wrapped == [101, 102]


def test_posix_guard_consumes_the_wakeup_fd_before_the_saved_initializer(simulated_posix_guard):
    replayed = []

    def replay(fd):
        if not replayed:
            replayed.append(fd)
            # Re-enter from the saved init, while the wrapper's finally has not run.
            _assert_blocked(socket.socket, *WAKEUP, fileno=fd)

    with simulated_posix_guard(on_init=replay) as (_, wrapped):
        socket.socketpair()
        assert replayed == [101] and wrapped == [101, 102]


def test_windows_guard_never_calls_pair_backends_even_with_raw_pair(monkeypatch, simulated_lab):
    calls = Counter()

    def pair_trap(name):
        def pair(*args, **kwargs):
            calls[name] += 1
            _trap(name)(*args, **kwargs)
        return pair

    _socket_backstop(monkeypatch, fake_posix=True)
    monkeypatch.setattr(_socket, "socketpair", pair_trap("_socket.socketpair"))
    monkeypatch.setattr(socket, "socketpair", pair_trap("socket.socketpair fallback"))
    with simulated_lab("nt", "win32"):
        _assert_blocked(socket.socketpair)
        _assert_blocked(socket.socketpair, *WAKEUP)
        _assert_blocked(_socket.socketpair, *WAKEUP)
        assert not calls


def test_posix_guard_preserves_fd_ownership_on_wrapper_allocation_failure(monkeypatch, simulated_posix_guard):
    opened, owners, closed = Counter(), Counter(), Counter()

    def close(fd):
        if fd not in opened:
            _trap("close of a non-synthetic descriptor")()
        closed[fd] += 1

    class End:
        def __init__(self, fd):
            self.fd = fd
            opened[fd] += 1
            owners[fd] += 1

        def fileno(self):
            return -1 if self.fd is None else self.fd

        def detach(self):
            fd, self.fd = self.fd, None
            owners[fd] -= 1
            return fd

        def close(self):
            if self.fd is not None:
                close(self.detach())

        __del__ = close

    class AllocationFailure(MemoryError):
        pass

    class FailingSocket(socket.socket):
        def __new__(cls, *_args, **_kwargs):
            raise AllocationFailure("synthetic Python socket allocation failure")

    monkeypatch.setattr(socket, "socket", FailingSocket)
    for module in (socket, _socket, os):
        monkeypatch.setattr(module, "close", close)
    with simulated_posix_guard(make_ends=lambda fds: tuple(map(End, fds))) as (_, wrapped):
        with pytest.raises(AllocationFailure):
            socket.socketpair()
        assert not wrapped  # No wrapper initializer accepted a descriptor.
        bad = {fd: (owners[fd], closed[fd]) for fd in opened if owners[fd] + closed[fd] != 1}
        assert not bad, f"FD ownership lost or duplicated (live owners, closes): {bad}"


@pytest.mark.parametrize(("call", "args", "kwargs"), [
    ("socketpair", (socket.AF_INET, socket.SOCK_STREAM, 0), {}),
    ("socketpair", (socket.AF_INET6, socket.SOCK_STREAM, 0), {}),
    ("socketpair", (UNIX, socket.SOCK_DGRAM, 0), {}),
    ("socketpair", (UNIX, socket.SOCK_STREAM, 1), {}),
    ("socket", (socket.AF_INET, socket.SOCK_STREAM, 0), {}),
    ("socket", (socket.AF_INET6, socket.SOCK_STREAM, 0), {"fileno": 101}),
    ("socket", WAKEUP, {}),
    ("socket", WAKEUP, {"fileno": 103}),
], ids=["ipv4-pair", "ipv6-pair", "unix-datagram-pair", "nonzero-protocol-pair",
        "ipv4-socket", "ipv6-fd", "fresh-unix-socket", "unrelated-unix-fd"])
def test_posix_guard_rejects_non_wakeup_sockets(simulated_posix_guard, call, args, kwargs):
    with simulated_posix_guard():
        _assert_blocked(getattr(socket, call), *args, **kwargs)
