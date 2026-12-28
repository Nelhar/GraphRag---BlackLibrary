"""The responder's configured reply topic is authoritative."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from workers import query_responder


DEFAULT_TOPIC = "test.reply"
OTHER_WRITABLE_TOPIC = "test.other-writable"


class StopResponder(Exception):
    """Stop the poll loop after the single synthetic request."""


@pytest.mark.parametrize(
    "routing_fields",
    [{}, {"reply_to": DEFAULT_TOPIC}, {"reply_to": OTHER_WRITABLE_TOPIC}],
    ids=["no-reply-to", "matching-reply-to", "other-writable-topic"],
)
def test_reply_uses_only_configured_topic(monkeypatch, routing_fields):
    correlation_id = "test-correlation"
    request = {"correlation_id": correlation_id, **routing_fields}
    msg = SimpleNamespace(error=lambda: None, value=lambda: json.dumps(request).encode())
    consumer = Mock(spec=["poll", "subscribe"])
    consumer.poll.side_effect = [msg, StopResponder]
    published = []

    def produce(topic, *, key, value):
        # Both topics are writable: broker ACLs would not enforce reply routing.
        assert topic in {DEFAULT_TOPIC, OTHER_WRITABLE_TOPIC}
        published.append((topic, key, json.loads(value)))

    producer = SimpleNamespace(produce=produce, poll=lambda _: None)
    # Run the actual answer callback before the next consumer poll, without a race.
    pool = SimpleNamespace(submit=lambda callback, *args: callback(*args))
    monkeypatch.setattr(query_responder, "Consumer", lambda *a, **kw: consumer)
    monkeypatch.setattr(query_responder, "Producer", lambda *a, **kw: producer)
    monkeypatch.setattr(query_responder, "ThreadPoolExecutor", lambda **kw: pool)
    monkeypatch.setenv("QUERY_CONCURRENCY", "1")

    items = [{"value": "synthetic result"}]
    handle = Mock(return_value=items)
    with pytest.raises(StopResponder):
        query_responder.run(
            backend="test",
            bootstrap_servers="unused",
            group_id="test-group",
            topic="test.query",
            default_reply_topic=DEFAULT_TOPIC,
            handle=handle,
        )

    handle.assert_called_once()
    assert len(published) == 1
    topic, key, reply = published[0]
    assert key == correlation_id.encode()
    assert reply["correlation_id"] == correlation_id
    assert reply["status"] == "ok"
    assert reply["items"] == items
    assert topic == DEFAULT_TOPIC
