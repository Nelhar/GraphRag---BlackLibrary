"""H22-04: one spawned queue owner, three role-bound IPC channels, no services."""

import json
from copy import deepcopy

import pytest
from common.delete_authority import TOPIC
from common.deletion_fence import Fence
from common.destructive import SIGNATURE_FIELD, permit_for, verify_event
from fence_helpers import apply_delivery, meet
from hybrid_queue_fixture import AUTHOR, LIMIT, queue_lab  # noqa: F401 (fixture)

FIRST = "h22-source-ёж"
SECOND = "h22-source-two"


def _ok(response):
    assert set(response) == {"ok", "result"} and response["ok"] is True, response
    return response["result"]


def _refused(response, *errors):
    assert set(response) == {"ok", "error"} and response["ok"] is False, response
    assert response["error"] in errors, response


def _pending_count(client, expected):
    summary = _ok(client.call("summary"))
    assert isinstance(summary, dict) and set(summary) == {"pending"}
    assert type(summary["pending"]) is int and summary["pending"] == expected


def _saved_request(row, source, status, epoch):
    assert (row["agent"], row["tool"], row["key"], row["status"]) == (AUTHOR.name, "kb_forget", source, status)
    assert json.loads(row["ledger_json"]) is None and source in row["preview"]
    event = json.loads(row["event_json"])
    assert set(event) == {"v", "op_id", "generation", "correlation_id", "ts", "batch_id", "agent", "op", "source"}
    assert (event["v"], event["agent"], event["op"], event["source"], event["generation"]) == (
        1, AUTHOR.name, "delete", {"source_id": source}, epoch)
    return event


def _saved_send(lab, pid, source, epoch, *, result=None, state="acknowledged"):
    snapshot = lab.snapshot()
    row = next(row for row in snapshot["pending_writes"] if row["id"] == pid)
    request = _saved_request(row, source, "approved", epoch)
    job = next(row for row in snapshot["approval_jobs"] if row["pending_id"] == pid)
    ((key, event),) = lab.last
    assert key == source == job["key"]
    assert (job["state"], job["agent"], job["tool"]) == (state, AUTHOR.name, "kb_forget")
    assert bool(job["acked_at"]) is (state == "acknowledged")
    assert event == json.loads(job["event_json"])
    assert event == {**request, **{field: job[field] for field in ("batch_id", "correlation_id", "ts")},
                     SIGNATURE_FIELD: event[SIGNATURE_FIELD]}
    assert not snapshot["ingest_batches"] and json.loads(job["ledger_json"]) is None
    verify_event(event, TOPIC, key.encode("utf-8"), lab.public_key)
    if state == "acknowledged":
        assert result == {"approved": pid, "batch_id": job["batch_id"], "agent": AUTHOR.name, "tool": "kb_forget"}
    return permit_for(event, TOPIC, key.encode("utf-8"))


def test_channel_roles_are_not_request_fields_and_only_operator_decides(queue_lab):
    lab = queue_lab
    epoch = lab.generation()
    draft = lab.draft(FIRST, epoch)
    with lab.owner() as c:
        _pending_count(c.diagnostics, 0)
        approve = lab.submit(c.requester, FIRST, epoch)
        reject = lab.submit(c.requester, SECOND, epoch)
        assert approve != reject
        _pending_count(c.diagnostics, 2)
        for client in (c.operator, c.diagnostics):
            _refused(client.call("submit", **draft), "forbidden")
        for client in (c.requester, c.diagnostics):
            _refused(client.call("approve", pid=approve), "forbidden")
            _refused(client.call("reject", pid=reject), "forbidden")
            _refused(client.call("approve", pid=approve, role="operator"), "invalid", "forbidden")
            _refused(client.exchange(b'{"op":"reject","args":{"pid":%d},"role":"operator"}' % reject),
                     "invalid", "forbidden")
            _refused(client.call("decision", pid=approve), "invalid", "forbidden")
        for field, value in (("agent", "h22-someone-else"), ("role", "operator"),
                             ("address", "synthetic-other-publisher"), (SIGNATURE_FIELD, "pretend-signature")):
            changed = deepcopy(draft)
            changed["event"][field] = value
            _refused(c.requester.call("submit", **changed), "invalid", "forbidden")
        missing_author = deepcopy(draft)
        del missing_author["event"]["agent"]
        _refused(c.requester.call("submit", **missing_author), "invalid", "forbidden")
        _refused(c.requester.call("submit", **{**draft, "key": "wrong-destination"}), "invalid", "forbidden")
        for field, value in (("tool", "kb_ingest_claim"), ("ledger", None), ("agent", "h22-someone-else"),
                             ("address", "synthetic-other-publisher")):
            _refused(c.requester.call("submit", **draft, **{field: value}), "invalid", "forbidden")
        _refused(c.diagnostics.call("summary", event=True), "invalid", "forbidden")
        c.requester.close()  # EOF on one channel must not stop either other one.
        _pending_count(c.diagnostics, 2)
    before = lab.snapshot()
    assert not lab.last and not before["approval_jobs"] and not before["ingest_batches"]
    assert lab.calls == ["pending_add", "pending_add"]
    for row, pid, key in zip(before["pending_writes"], (approve, reject), (FIRST, SECOND), strict=True):
        assert row["id"] == pid and row["decided_at"] is None
        _saved_request(row, key, "pending", epoch)

    with lab.owner() as c:
        _pending_count(c.diagnostics, 2)  # same file, new spawned owner
        assert _ok(c.operator.call("reject", pid=reject)) is True
        assert _ok(c.operator.call("reject", pid=reject)) is False
        result = _ok(c.operator.call("approve", pid=approve))
        assert _ok(c.operator.call("approve", pid=approve)) == result  # prior decision, no resending
        for client in (c.requester, c.diagnostics):
            _refused(client.call("approve", pid=approve), "forbidden")
            _refused(client.call("decision", pid=approve), "invalid", "forbidden")
            _refused(client.call("decision", pid=reject), "invalid", "forbidden")
        _pending_count(c.diagnostics, 0)
    assert lab.calls == ["pending_decide", "pending_decide", "approve_pending_v1", "approve_pending_v1"]
    after = lab.snapshot()
    rejected = next(row for row in after["pending_writes"] if row["id"] == reject)
    _saved_request(rejected, SECOND, "rejected", epoch)
    assert rejected["decided_at"] and [job["pending_id"] for job in after["approval_jobs"]] == [approve]
    _saved_send(lab, approve, FIRST, epoch, result=result)


def test_json_frames_have_exact_shape_and_a_byte_limit(queue_lab):
    lab = queue_lab
    summary = b'{"op":"summary","args":{}}'
    with lab.owner() as c:
        _pending_count(c.diagnostics, 0)
        for malformed in (b'{"op":"summary","args":{"x":"\xff"}}', b"not JSON",
                          b'{"op":"summary","op":"summary","args":{}}', b'{"op":"summary"}',
                          b'{"op":"summary","args":null}', b'{"op":"summary","args":{},"v":1}',
                          summary + summary, summary.decode("ascii").encode("utf-16")):
            _refused(c.diagnostics.exchange(malformed), "invalid")
        _refused(c.operator.exchange(b'{"op":"approve","args":{"pid":NaN}}'), "invalid")
        for bad_pid in (True, "1", -1):
            _refused(c.operator.call("approve", pid=bad_pid), "invalid")
        assert _ok(c.diagnostics.exchange(summary.ljust(LIMIT))) == {"pending": 0}
        _refused(c.diagnostics.exchange(summary.ljust(LIMIT + 1)), "invalid")
    snapshot = lab.snapshot()
    assert not lab.last and not lab.calls and not snapshot["pending_writes"] and not snapshot["approval_jobs"]


def test_summary_counts_expired_but_stored_pending_without_mutation(queue_lab):
    lab = queue_lab
    epoch = lab.generation()
    with lab.owner() as c:
        pid = lab.submit(c.requester, FIRST, epoch)
        _pending_count(c.diagnostics, 1)
    assert not lab.last
    lab.expire_between_runs(pid)
    original = lab.snapshot()
    (row,) = original["pending_writes"]
    assert row["id"] == pid and row["created_at"] == "2000-01-01 00:00:00" and row["decided_at"] is None
    _saved_request(row, FIRST, "pending", epoch)

    with lab.owner() as c:
        _pending_count(c.diagnostics, 1)
        _pending_count(c.diagnostics, 1)
    assert lab.snapshot() == original
    assert not lab.last and not lab.calls


def test_lost_ack_survives_restart_without_retry_or_next_dispatch(queue_lab):
    lab = queue_lab
    epoch = lab.generation()
    with lab.owner(lose_ack=True) as c:
        first = lab.submit(c.requester, FIRST, epoch)
        second = lab.submit(c.requester, SECOND, epoch)
        _refused(c.operator.call("approve", pid=first), "unavailable")
        _pending_count(c.diagnostics, 1)
    _saved_send(lab, first, FIRST, epoch, state="unknown")
    original = lab.snapshot()
    assert [job["pending_id"] for job in original["approval_jobs"]] == [first]
    assert [(row["id"], row["status"]) for row in original["pending_writes"]] == [(first, "approved"), (second, "pending")]

    with lab.owner() as c:  # no fault injected into the new sender
        _pending_count(c.diagnostics, 1)
        _refused(c.operator.call("approve", pid=first), "unavailable")
        _refused(c.operator.call("approve", pid=second), "unavailable", "invalid")
        _pending_count(c.diagnostics, 1)
    assert not lab.last and lab.snapshot() == original


@pytest.mark.parametrize("projections", [("neo4j", "clickhouse"), ("clickhouse", "neo4j")])
def test_approval_needs_ack_and_both_exact_fence_receipts(queue_lab, projections):
    lab = queue_lab
    epoch = lab.generation()
    with lab.owner() as c:
        first = lab.submit(c.requester, FIRST, epoch)
        second = lab.submit(c.requester, SECOND, epoch)
        result = _ok(c.operator.call("approve", pid=first))
        _refused(c.operator.call("approve", pid=second), "invalid", "unavailable")
        _pending_count(c.diagnostics, 1)
    permit = _saved_send(lab, first, FIRST, epoch, result=result)
    original = lab.snapshot()
    assert [job["pending_id"] for job in original["approval_jobs"]] == [first]
    assert [(row["id"], row["status"]) for row in original["pending_writes"]] == [(first, "approved"), (second, "pending")]

    # A trusted test fixture supplies projection receipts between owner runs;
    # only the actual Fence executes here and each external effect is a marker.
    a, b = Fence(lab.fence_path), Fence(lab.fence_path)
    a.peer_timeout = b.peer_timeout = 3
    applied = []
    p, q = projections
    meet(a, b, p, permit)
    assert a.apply(p, permit, lambda: applied.append(p)) is True
    assert applied == [p]
    with lab.owner() as c:
        _refused(c.operator.call("approve", pid=second), "invalid", "unavailable")
        _pending_count(c.diagnostics, 1)
    assert not lab.last and lab.snapshot() == original

    assert apply_delivery(b, q, permit, lambda: applied.append(q)) is True
    assert applied == [p, q]
    fresh_epoch = lab.generation()
    assert fresh_epoch != epoch
    with lab.owner() as c:
        _refused(c.operator.call("approve", pid=second), "invalid", "unavailable")  # stale preview
        fresh = lab.submit(c.requester, SECOND, fresh_epoch)
        assert fresh not in {first, second}
        result = _ok(c.operator.call("approve", pid=fresh))
        _pending_count(c.diagnostics, 1)
    _saved_send(lab, fresh, SECOND, fresh_epoch, result=result)
    after = lab.snapshot()
    assert [job["pending_id"] for job in after["approval_jobs"]] == [first, fresh]
    assert after["pending_writes"][:2] == original["pending_writes"] and after["approval_jobs"][0] == original["approval_jobs"][0]
