"""Exercise the worker and real urllib3 retry/redirect logic without sockets."""
import logging
import socket
import traceback
from base64 import b64encode
from email import policy
from email.parser import BytesParser
from io import BytesIO
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest
from clickhouse_connect.driver.exceptions import DatabaseError, OperationalError
from urllib3.connectionpool import HTTPConnectionPool
from urllib3.exceptions import NewConnectionError
from urllib3.response import HTTPResponse

from test_batch_order import _load_worker


HOST = "clickhouse.invalid"
USER = "synthetic-user"
PASSWORD = "synthetic-password"
AUTH = "Basic " + b64encode(f"{USER}:{PASSWORD}".encode()).decode()
TARGET = "цель'\\&=+#; --"
BIND = "цель\\'\\\\&=+#; --"
OTHER = "another-source"
DELETE = ("ALTER TABLE graphrag.chunks DELETE WHERE source_id = {source_id:String} "
          "SETTINGS mutations_sync = 2")
EVENT = {"op": "delete", "source": {"source_id": TARGET}}


class Wire:
    def __init__(self):
        self.outcome = "success"
        self.requests = []
        self.deletes = []
        self.rows = {TARGET: "original chunk", OTHER: "keep this chunk"}

    def reply(self, statement, params, conn):
        if conn.host == "redirect.invalid":  # count a followed redirect even with no original params
            return 500, {}, b"synthetic unintended request"
        if statement == "SELECT version(), timezone()":  # old path's lazy client initialization
            return 200, {}, b"25.3.1.1\tUTC\n"
        if statement.startswith(("SELECT name, value,", "SELECT 1 AS check")):
            return 200, {}, b""
        assert statement == DELETE
        assert params["param_source_id"] == BIND
        if len(self.deletes) == 1:
            reflected = f"echoed {TARGET} {PASSWORD} {AUTH}".encode()
            if self.outcome == "refused":
                raise NewConnectionError(conn, "synthetic connection refusal")
            if self.outcome == "reset":
                # The server applied the deletion, but the client never saw its ACK.
                del self.rows[TARGET]
                self.rows[TARGET] = "replacement chunk"
                raise ConnectionResetError("synthetic reset before ACK")
            if self.outcome == "redirect":
                location = "http://redirect.invalid/leak?" + urlencode({"echo": BIND})
                return 307, {"Location": location}, b""
            if self.outcome == "exception_header":
                return 200, {"X-ClickHouse-Exception-Code": "241"}, b""
            if self.outcome == "late_error":
                return 200, {}, reflected
            if isinstance(self.outcome, int):
                return self.outcome, {"Retry-After": "0"}, reflected
        self.rows.pop(TARGET, None)
        return 200, {}, b""

    def request(self, pool, conn, method, url, *, body, headers, timeout, **_):
        parsed = urlsplit(url)
        params = {name: values[0] for name, values in parse_qs(parsed.query).items()}
        content_type = headers.get("Content-Type", "")
        if content_type.startswith("multipart/form-data"):
            message = BytesParser(policy=policy.default).parsebytes(
                f"Content-Type: {content_type}\r\n\r\n".encode() + body
            )
            fields = {part.get_param("name", header="Content-Disposition"):
                      part.get_payload(decode=True).decode() for part in message.iter_parts()}
            statement = fields.pop("query")
            params.update(fields)
        else:
            statement = (body or b"").decode()
        req = (method, url, headers, params, pool.proxy, timeout)
        self.requests.append(req)
        if statement.startswith("ALTER TABLE"):
            self.deletes.append(req)
        status, response_headers, payload = self.reply(statement, params, conn)
        return HTTPResponse(status=status, headers=response_headers, body=BytesIO(payload),
                            request_method=method, request_url=url)


@pytest.fixture
def worker(monkeypatch, caplog):
    def forbidden(*args, **kwargs):
        pytest.fail("A real socket or DNS lookup was attempted")

    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    for key in ("http_proxy", "HTTP_PROXY", "https_proxy", "HTTPS_PROXY", "no_proxy", "NO_PROXY"):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("CLICKHOUSE_HOST", HOST)
    monkeypatch.setenv("CLICKHOUSE_USER", USER)
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", PASSWORD)
    wire = Wire()
    monkeypatch.setattr(HTTPConnectionPool, "_make_request", lambda pool, *a, **kw: wire.request(pool, *a, **kw))
    caplog.set_level(logging.DEBUG)
    return _load_worker("worker_clickhouse"), wire


@pytest.mark.parametrize("outcome,error", [
    ("refused", OperationalError), ("reset", OperationalError),
    (429, DatabaseError), (500, DatabaseError), (503, DatabaseError), (504, DatabaseError),
    ("redirect", DatabaseError), ("exception_header", DatabaseError), ("late_error", DatabaseError),
])
def test_delete_failure_is_not_replayed(worker, caplog, outcome, error):
    mod, wire = worker
    wire.outcome = outcome
    failure = None
    try:
        mod.process_batch([EVENT])
    except (DatabaseError, OperationalError) as exc:
        failure = exc

    assert len(wire.deletes) == 1, "the source deletion was attempted again"
    assert isinstance(failure, error)
    assert wire.requests == wire.deletes  # cold startup, redirects and follow-up requests
    assert wire.rows == {TARGET: "replacement chunk" if outcome == "reset" else "original chunk",
                         OTHER: "keep this chunk"}
    diagnostic = caplog.text + "".join(traceback.format_exception(failure))
    for value in (TARGET, BIND, PASSWORD, AUTH, "redirect.invalid", "param_source_id"):
        assert value not in diagnostic
    assert "deleted chunks" not in caplog.text


@pytest.mark.parametrize("via_proxy", [False, True])
def test_delete_sends_only_one_bound_mutation_and_removes_only_target(worker, monkeypatch, caplog, via_proxy):
    mod, wire = worker
    if via_proxy:
        monkeypatch.setenv("HTTP_PROXY", "http://proxy.invalid:3128")
    mod.process_batch([EVENT])

    assert len(wire.deletes) == 1
    assert wire.requests == wire.deletes
    method, url, headers, params, proxy, timeout = wire.deletes[0]
    assert method == "POST"
    assert urlsplit(url).netloc == (f"{HOST}:8123" if via_proxy else "")
    assert "param_source_id" not in parse_qs(urlsplit(url).query)
    assert headers["Authorization"] == AUTH
    assert headers["Content-Type"].startswith("multipart/form-data;")
    assert params == {"database": "graphrag", "wait_end_of_query": "1",
                      "send_progress_in_http_headers": "0", "param_source_id": BIND}
    assert (proxy.host if proxy else None) == ("proxy.invalid" if via_proxy else None)
    assert (timeout.connect_timeout, timeout.read_timeout) == (10, 300)
    assert wire.rows == {OTHER: "keep this chunk"}
    assert TARGET not in caplog.text
    assert "deleted chunks" in caplog.text
