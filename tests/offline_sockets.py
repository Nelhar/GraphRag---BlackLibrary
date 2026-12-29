"""Socket guard shared by the offline ASGI fixtures."""

import _socket
import os
import socket
import threading


def _blocked(*_args, **_kwargs):
    raise AssertionError("unexpected socket I/O in an offline lab")


def _block_sockets(monkeypatch):
    socket_init = socket.socket.__init__
    raw_pair = getattr(_socket, "socketpair", None) if os.name == "posix" else None
    unix = getattr(socket, "AF_UNIX", None)
    wakeup = (unix, socket.SOCK_STREAM, 0)
    wrapping = threading.local()

    def local_wakeup_only(sock, family=-1, type=-1, proto=-1, fileno=None):
        fd = getattr(wrapping, "fd", None)
        if fd is None or fileno is not fd or (family, type, proto) != wakeup:
            _blocked()
        wrapping.fd = None  # The permission is single-use, even if initialization fails.
        socket_init(sock, *wakeup, fd)

    def wrap(end):
        fd = end.detach()
        wrapping.fd = fd
        try:
            return socket.socket(*wakeup, fileno=fd)
        finally:
            wrapping.fd = None

    def socketpair(family=None, type=socket.SOCK_STREAM, proto=0):
        # POSIX asyncio uses an anonymous self-pipe. Never invoke the
        # stdlib socketpair wrapper: its Windows fallback opens local TCP.
        family = unix if family is None else family
        if raw_pair is None or unix is None or (family, type, proto) != wakeup:
            _blocked()
        left, right = raw_pair(*wakeup)
        return wrap(left), wrap(right)

    class BlockedRawSocket(_socket.socket):
        # socket.socket.__init__ calls the raw __init__; preserve that method
        # for the guarded wrapper while denying direct raw construction.
        def __new__(cls, *_args, **_kwargs):
            _blocked()

    monkeypatch.setattr(socket.socket, "__init__", local_wakeup_only)
    for attr in ("bind", "listen", "accept", "connect", "connect_ex", "sendto"):
        monkeypatch.setattr(socket.socket, attr, _blocked)
    monkeypatch.setattr(socket, "socketpair", socketpair)
    monkeypatch.setattr(_socket, "socket", BlockedRawSocket)
    for module in (socket, _socket):
        monkeypatch.setattr(module, "SocketType", BlockedRawSocket)
        for attr in ("getaddrinfo", "gethostbyname", "gethostbyname_ex", "gethostbyaddr", "getnameinfo"):
            monkeypatch.setattr(module, attr, _blocked)
    if hasattr(_socket, "socketpair"):
        monkeypatch.setattr(_socket, "socketpair", _blocked)
    for attr in ("create_connection", "create_server", "fromfd", "fromshare", "getfqdn"):
        if hasattr(socket, attr):
            monkeypatch.setattr(socket, attr, _blocked)