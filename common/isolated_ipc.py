"""I22: one named RPC exchange over a Linux Unix-domain stream.

Deployment provides a trusted /run/bl, a separate root-owned volume per
channel (rw for the listener, ro for its client), and the agreed UID mapping.
The listener needs no capabilities; dispatch owns operation authorization.
"""

import errno
import os
import re
import selectors
import socket
import stat
import struct
import sys
from contextlib import ExitStack, contextmanager
from threading import TIMEOUT_MAX
from time import monotonic

from common.hybrid_read_lab import _ERRORS, _decode, _encode, _result_from_wire, _result_to_wire


_ROOT = "/run/bl"
_SOCKET = "rpc.sock"
_LOCK = ".rpc.lock"
_UIDS = {
    "read-mcp": 12001,
    "read-enrich": 12002,
    "state": 12001,
    "editor": 12001,
    "admin": 12001,
    "operator": 12003,
    "diagnostics": 12004,
}
_READ_CHANNELS = {"read-mcp", "read-enrich"}
_UCRED = struct.Struct("3i")
_LIMIT = 1_048_576  # Bytes before LF, in either direction.
_TIMEOUT = 5.0
_JSON_TOKENS = re.compile(rb'\\.|"|[ \t\r]+')


class _IncompleteFrame(ValueError):
    pass


def _channel_uid(channel):
    if type(channel) is not str or channel not in _UIDS:
        raise ValueError("Unknown IPC channel")
    return _UIDS[channel]


def _address(channel):
    return f"{_ROOT}/{channel}/{_SOCKET}"


def _check_timeout(timeout):
    if type(timeout) not in (int, float) or not 0 < timeout <= TIMEOUT_MAX:
        raise ValueError("Invalid IPC timeout")


def _remaining(deadline):
    remaining = deadline - monotonic()
    if remaining <= 0:
        raise TimeoutError("IPC deadline exceeded")
    return remaining


def _receive(conn, deadline):
    data = bytearray()
    while True:
        conn.settimeout(_remaining(deadline))
        part = conn.recv(min(65536, _LIMIT + 1 - len(data)))
        _remaining(deadline)
        if not part:
            raise _IncompleteFrame("No final LF")
        data.extend(part)
        lf = part.find(b"\n")
        if lf != -1:
            if lf != len(part) - 1:
                raise ValueError("Data after IPC frame")
            break
        if len(data) > _LIMIT:
            raise ValueError("IPC frame too large")

    conn.settimeout(_remaining(deadline))
    extra = conn.recv(1)
    _remaining(deadline)
    if extra:
        raise ValueError("Data after IPC frame")
    return bytes(data[:-1])


def _send(conn, raw, deadline):
    remaining = memoryview(raw + b"\n")
    while remaining:
        conn.settimeout(_remaining(deadline))
        sent = conn.send(remaining)
        if not sent:
            raise ConnectionResetError("IPC write interrupted")
        remaining = remaining[sent:]
    conn.settimeout(_remaining(deadline))
    conn.shutdown(socket.SHUT_WR)
    _remaining(deadline)


def _decode_compact(raw):
    in_string = False
    for token in _JSON_TOKENS.finditer(raw):
        first = raw[token.start()]
        if first == ord('"'):
            in_string = not in_string
        elif not in_string:
            raise ValueError("Noncompact IPC frame")
    return _decode(raw)


def _request(raw):
    message = _decode_compact(raw)
    if (type(message) is not dict or message.keys() != {"v", "op", "args"}
            or type(message["v"]) is not int or message["v"] != 1
            or type(message["op"]) is not str or type(message["args"]) is not dict):
        raise ValueError("Invalid IPC request")
    return message["op"], message["args"]


def _reply(raw, channel, op):
    message = _decode_compact(raw)
    if type(message) is dict:
        ok = message.get("ok")
        if ok is True and message.keys() == {"ok", "result"}:
            result = message["result"]
            if channel in _READ_CHANNELS:
                result = _result_from_wire(op, result)
            return result, None
        if ok is False and message.keys() == {"ok", "error"}:
            error = message["error"]
            if type(error) is str and error in _ERRORS:
                return None, error
    raise ValueError("Invalid IPC reply")


class Client:
    """One connection per call; never retry an interrupted exchange."""

    def __init__(self, channel, *, timeout=_TIMEOUT):
        _channel_uid(channel)
        _check_timeout(timeout)
        self._channel = channel
        self._timeout = timeout

    def call(self, op, args):
        deadline = monotonic() + self._timeout
        if type(op) is not str or type(args) is not dict:
            raise ValueError("Invalid IPC request")
        try:
            raw = _encode({"v": 1, "op": op, "args": args}, _LIMIT)
        except (ValueError, RecursionError):
            raise ValueError("Invalid IPC request") from None
        try:
            _remaining(deadline)
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as conn:
                conn.settimeout(_remaining(deadline))
                conn.connect(_address(self._channel))
                _send(conn, raw, deadline)
                result, error = _reply(_receive(conn, deadline), self._channel, op)
                _remaining(deadline)
        except (TimeoutError, ConnectionResetError, _IncompleteFrame):
            raise TimeoutError("IPC exchange interrupted") from None
        except OSError:
            raise RuntimeError("IPC channel unavailable") from None
        except (ValueError, RecursionError):
            raise ValueError("Invalid IPC reply") from None
        if error is not None:
            raise _ERRORS[error](error)
        return result


def _peer_allowed(conn, uid):
    try:
        raw = conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _UCRED.size)
        _, peer_uid, _ = _UCRED.unpack(raw)
    except (OSError, AttributeError, TypeError, struct.error):
        return False
    return peer_uid == uid


def _error(code):
    return _encode({"ok": False, "error": code}, _LIMIT)


def encode_success_reply(result):
    """Encode a successful IPC reply, enforcing its byte limit before LF."""
    return _encode({"ok": True, "result": result}, _LIMIT)


def _dispatch(conn, channel, dispatch, deadline):
    try:
        op, args = _request(_receive(conn, deadline))
    except (ValueError, RecursionError):
        return _error("invalid")
    _remaining(deadline)
    try:
        result = dispatch(channel, op, args)
    except ValueError:
        return _error("invalid")
    except PermissionError:
        return _error("forbidden")
    except Exception:
        return _error("unavailable")
    _remaining(deadline)
    try:
        if channel in _READ_CHANNELS:
            result = _result_to_wire(op, result)
            # Never put a result on the wire that the H22 decoder would reject.
            _result_from_wire(op, result)
        return encode_success_reply(result)
    except (ValueError, TypeError, RecursionError):
        return _error("unavailable")


def handle(conn, *, channel, dispatch, timeout=_TIMEOUT):
    """Handle one accepted connection. The caller closes it on return.

    A synchronous dispatch already underway cannot be cancelled by the IPC
    deadline; a late result is discarded, never resent or dispatched again.
    """
    _check_timeout(timeout)
    deadline = monotonic() + timeout
    uid = _channel_uid(channel)
    try:
        conn.settimeout(_remaining(deadline))
        if _peer_allowed(conn, uid):
            reply = _dispatch(conn, channel, dispatch, deadline)
        else:
            reply = _error("forbidden")
        _send(conn, reply, deadline)
    except OSError:
        pass  # The connection timed out or broke; the outcome may be unknown.


def _open_directory(stack, path, *, dir_fd=None):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd)
    stack.callback(os.close, fd)
    info = os.fstat(fd)
    if info.st_uid != 0 or info.st_mode & 0o022:
        raise PermissionError("IPC directory must be writable only by root")
    return fd


def _socket_entry(directory):
    try:
        return os.stat(_SOCKET, dir_fd=directory, follow_symlinks=False)
    except FileNotFoundError:
        return None


def _owned_socket(info):
    return (info is not None and stat.S_ISSOCK(info.st_mode)
            and info.st_uid == 0 and info.st_nlink == 1)


def _unlink_same_socket(directory, expected):
    current = _socket_entry(directory)
    if (_owned_socket(current)
            and (current.st_dev, current.st_ino) == (expected.st_dev, expected.st_ino)):
        os.unlink(_SOCKET, dir_fd=directory)
        return True
    return False


def _require_stale(address):
    # The lock covers our listeners. Also refuse an already listening socket
    # that does not use this lock. A full backlog is not a stale socket.
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
        probe.setblocking(False)
        if probe.connect_ex(address) != errno.ECONNREFUSED:
            raise RuntimeError("Existing IPC socket is not confirmed stale")


@contextmanager
def _listener(base, channel):
    import fcntl  # Linux only; the protocol can be tested without it.

    with ExitStack() as stack:
        directory = _open_directory(stack, channel, dir_fd=base)
        flags = os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
        lock = os.open(_LOCK, flags, 0o600, dir_fd=directory)
        stack.callback(os.close, lock)
        info = os.fstat(lock)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != 0 or info.st_nlink != 1 or info.st_mode & 0o022:
            raise PermissionError("Unsafe IPC lock file")
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("IPC channel is already locked") from None

        address = _address(channel)
        old = _socket_entry(directory)
        if old is not None:
            if not _owned_socket(old):
                raise PermissionError("Refusing to replace IPC socket path")
            _require_stale(address)
            if not _unlink_same_socket(directory, old):
                raise RuntimeError("IPC socket changed during startup")

        # Traversal for the client and Linux connect(2) write permission on the
        # socket, not on the directory. Separate ro mounts and SO_PEERCRED
        # restrict access; no chown or capability is needed.
        os.fchmod(directory, 0o711)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
            listener.bind(address)
            bound = _socket_entry(directory)
            if not _owned_socket(bound):
                raise RuntimeError("IPC socket not owned by listener")
            stack.callback(_unlink_same_socket, directory, bound)
            os.chmod(_SOCKET, 0o622, dir_fd=directory)
            listener.listen(16)
            listener.setblocking(False)
            yield listener
        # Close the listener before unlinking, and keep the lock inode across
        # restarts. ExitStack releases the lock only after socket cleanup.


def serve(channels, dispatch):
    """Serve the given pre-mounted Linux channels sequentially."""
    channels = tuple(channels)
    for channel in channels:
        _channel_uid(channel)
    if not channels or len(set(channels)) != len(channels):
        raise ValueError("Expected distinct IPC channels")
    if sys.platform != "linux" or not hasattr(socket, "SO_PEERCRED"):
        raise RuntimeError("IPC listener requires Linux SO_PEERCRED")
    if os.geteuid() != 0:
        raise PermissionError("IPC listener must run as root")

    with ExitStack() as stack:
        base = _open_directory(stack, _ROOT)
        selector = stack.enter_context(selectors.DefaultSelector())
        for channel in channels:
            listener = stack.enter_context(_listener(base, channel))
            selector.register(listener, selectors.EVENT_READ, channel)
        while True:
            for key, _ in selector.select():
                try:
                    conn, _ = key.fileobj.accept()
                except (BlockingIOError, ConnectionAbortedError):
                    continue
                with conn:
                    handle(conn, channel=key.data, dispatch=dispatch)
