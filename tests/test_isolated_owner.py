"""I22-03: application-level channels of the sole SQLite owner, no services."""

import io
import json
import sqlite3
import sys
from contextlib import closing
from copy import deepcopy
from unittest.mock import Mock

import pytest
from approval import approve_pending_v1
from common import delete_authority, isolated_ipc
from common.delete_authority import TOPIC
from common.deletion_fence import Fence
from common.destructive import SIGNATURE_FIELD, permit_for, verify_event
from fence_helpers import apply_delivery, meet
from isolated_owner_fixture import PACK, ordinary, owner_lab  # noqa: F401 (fixture)

CHANNELS = {"editor", "admin", "operator", "diagnostics", "state", "read"}
DENIED = (PermissionError, ValueError)


def _submit(owner, channel, draft):
    pid = owner.dispatch(channel, "submit", deepcopy(draft))
    assert type(pid) is int and pid > 0
    return pid


def _show(owner, pid, channel, draft):
    shown = owner.dispatch("operator", "show", {"pid": pid})
    assert isinstance(shown, dict)
    assert {field: shown[field] for field in ("id", "agent", "tool", "key")} == {
        "id": pid, "agent": channel, "tool": draft["tool"], "key": draft["key"],
    }
    assert isinstance(shown["preview"], str) and shown["preview"].strip()
    return shown["preview"]


def _queued(lab, pid, channel, draft, preview):
    state = lab.snapshot()
    row = next(row for row in state["pending_writes"] if row["id"] == pid)
    assert (row["status"], row["decided_at"], row["agent"], row["tool"], row["key"], row["preview"]) == (
        "pending", None, channel, draft["tool"], draft["key"], preview,
    )
    assert json.loads(row["event_json"]) == {**draft["event"], "agent": channel}
    assert json.loads(row["ledger_json"]) == draft["ledger"]
    assert not lab.sent and not state["approval_jobs"] and not state["ingest_batches"]
    return state


def _job_event(lab, store, pid, channel, draft, *, state, result=None):
    job = store.approval_job(pid)
    assert job is not None and (job["state"], job["agent"], job["tool"]) == (state, channel, draft["tool"])
    assert bool(job["acked_at"]) is (state == "acknowledged")
    if state == "acknowledged":
        assert result == {"approved": pid, "batch_id": job["batch_id"], "agent": channel, "tool": draft["tool"]}
    ((key, event),) = lab.sent
    assert key == draft["key"] == job["key"] and event == json.loads(job["event_json"])
    expected = {**draft["event"], "agent": channel, **{f: job[f] for f in ("batch_id", "correlation_id", "ts")}}
    if draft["tool"] == "kb_forget":
        verify_event(event, TOPIC, key.encode(), lab.public_key)
        expected[SIGNATURE_FIELD] = event[SIGNATURE_FIELD]
    assert event == expected and json.loads(job["ledger_json"]) == draft["ledger"]
    assert store.ledger_get(draft["event"]["batch_id"]) is None
    return job["batch_id"]


def _refused_without_effect(lab, owner, channel, op, args, *, private=()):
    before, calls = lab.snapshot(), deepcopy(lab.sent)
    refused = False
    try:
        owner.dispatch(channel, op, deepcopy(args))
    except DENIED as exc:
        refused = True
        assert all(marker not in str(exc) for marker in private), (channel, op, "leak in the rejection")
    assert lab.snapshot() == before and lab.sent == calls, (channel, op, "effect of an unauthorized request")
    assert refused, (channel, op, "accepted an unauthorized request")


def test_admin_requests_deletion_but_only_operator_can_approve(owner_lab):
    lab = owner_lab
    draft = lab.delete()
    with lab.opened() as (owner, store):
        pid = _submit(owner, "admin", draft)
        preview = _show(owner, pid, "admin", draft)
        assert draft["key"] in preview and any(label in preview.casefold() for label in ("source", "источник"))
        original = _queued(lab, pid, "admin", draft, preview)

        refused = False
        try:
            owner.dispatch("admin", "approve", {"pid": pid})
        except DENIED:
            refused = True
        job = store.approval_job(pid)
        after = lab.snapshot()
        effect = (after["pending_writes"][0]["status"], job and job["state"], len(lab.sent))
        assert effect == ("pending", None, 0), f"admin may request but not decide/publish: {effect!r}"
        assert refused and after == original

        calls = []

        def watch(frame, event, _arg):
            if event == "call" and frame.f_code is approve_pending_v1.__code__:
                calls.append((frame.f_locals["l1"], frame.f_locals["pid"]))

        previous = sys.getprofile()
        sys.setprofile(watch)
        try:
            result = owner.dispatch("operator", "approve", {"pid": pid})
        finally:
            sys.setprofile(previous)
        assert calls == [(store, pid)]
        _job_event(lab, store, pid, "admin", draft, state="acknowledged", result=result)
        after = lab.snapshot()
        assert after["pending_writes"][0]["status"] == "approved" and not after["ingest_batches"]


@pytest.mark.parametrize("kind,labels", [("Entity", ("entity", "сущност")), ("Claim", ("claim", "утвержден"))])
def test_operator_approves_typed_deletion_of_the_exact_target(owner_lab, kind, labels):
    lab = owner_lab
    # The same literal ID is legal for either node type; the description and event must distinguish them.
    draft = lab.delete(kind, "i22-узел-с-общим-id")
    with lab.opened() as (owner, store):
        pid = _submit(owner, "admin", draft)
        preview = _show(owner, pid, "admin", draft)
        assert draft["key"] in preview and any(label in preview.casefold() for label in labels)
        _queued(lab, pid, "admin", draft, preview)
        result = owner.dispatch("operator", "approve", {"pid": pid})
        _job_event(lab, store, pid, "admin", draft, state="acknowledged", result=result)
        after = lab.snapshot()
        assert after["pending_writes"][0]["status"] == "approved" and not after["ingest_batches"]


@pytest.mark.parametrize("channel,tool", [
    ("admin", "kb_ingest_claim"), ("editor", "kb_ingest_claim"), ("editor", "kb_ingest_document"),
    ("editor", "kb_ingest_image"), ("editor", "kb_link"),
])
def test_ordinary_write_publishes_only_after_approval_and_records_ledger_after_ack(owner_lab, channel, tool):
    lab = owner_lab
    draft, markers = ordinary(tool)
    observations = []
    lab.at_publish = lambda _key, _event: observations.append(lab.snapshot())
    with lab.opened() as (owner, store):
        pid = _submit(owner, channel, draft)
        preview = _show(owner, pid, channel, draft)
        assert all(marker in preview for marker in markers)
        _queued(lab, pid, channel, draft, preview)
        result = owner.dispatch("operator", "approve", {"pid": pid})
        batch_id = _job_event(lab, store, pid, channel, draft, state="acknowledged", result=result)
        (during,) = observations
        (sending,) = during["approval_jobs"]
        assert sending["pending_id"] == pid and sending["state"] == "sending" and sending["acked_at"] is None
        assert during["pending_writes"][0]["status"] == "approved" and not during["ingest_batches"]
        ledger = draft["ledger"]
        committed = lab.snapshot()
        if ledger is None:
            assert store.ledger_get(batch_id) is None and not committed["ingest_batches"]
        else:
            assert store.ledger_get(batch_id) == {**ledger, "agent": channel}
            (saved,) = committed["ingest_batches"]
            assert saved["batch_id"] == batch_id

    with lab.opened() as (owner, _store):
        assert owner.dispatch("operator", "approve", {"pid": pid}) == result
        assert lab.snapshot() == committed and len(lab.sent) == 1


@pytest.mark.parametrize("op", ["show", "approve", "reject"])
def test_only_operator_can_see_or_decide_existing_pending(owner_lab, op):
    lab = owner_lab
    draft = lab.delete()
    with lab.opened() as (owner, _store):
        pid = _submit(owner, "admin", draft)
        args = {"pid": pid}
        shown = _show(owner, pid, "admin", draft)
        for channel in sorted(CHANNELS - {"operator"}):
            _refused_without_effect(lab, owner, channel, op, args, private=(draft["key"],))
            _refused_without_effect(lab, owner, channel, op, {**args, "role": "operator"})
        _refused_without_effect(lab, owner, "operator", op, {**args, "agent": "another-agent"})
        if op == "show":
            assert _show(owner, pid, "admin", draft) == shown
        elif op == "reject":
            assert owner.dispatch("operator", "reject", args) is True
            assert owner.dispatch("operator", "reject", args) is False
            after = lab.snapshot()
            (row,) = after["pending_writes"]
            assert (row["status"], row["agent"]) == ("rejected", "admin") and row["decided_at"]
            assert not lab.sent and not after["approval_jobs"] and not after["ingest_batches"]


def test_submit_channel_cannot_be_chosen_by_the_request(owner_lab):
    lab = owner_lab
    delete = lab.delete()
    claim, _ = ordinary("kb_ingest_claim")
    with lab.opened() as (owner, _store):
        _submit(owner, "admin", delete)
        _submit(owner, "editor", claim)
        for channel in sorted(CHANNELS - {"admin"}):
            _refused_without_effect(lab, owner, channel, "submit", lab.delete(key=f"fresh-{channel}"))
        for channel in sorted(CHANNELS - {"admin", "editor"}):
            _refused_without_effect(lab, owner, channel, "submit", ordinary("kb_ingest_claim")[0])
        _refused_without_effect(lab, owner, "editor", "submit", {**lab.delete(key="fresh-claimed-admin"), "role": "admin"})


# Each invalid request changes only one slot of a draft that is accepted unmodified.
@pytest.mark.parametrize("kind,path,value", [
    pytest.param("Source", ("key",), "other-key", id="source-key-mismatch"),
    pytest.param("Entity", ("key",), "other-key", id="node-key-mismatch"),
    pytest.param("Source", ("event", "source", "source_id"), "other-source", id="source-id-mismatch"),
    pytest.param("Claim", ("event", "delete_ids"), ["i22-target", "other-node"], id="multiple-deletion-ids"),
    pytest.param("Entity", ("event", "delete_kind"), "Chunk", id="invalid-target-type"),
    pytest.param("Entity", ("event", "source"), {"source_id": "i22-target"}, id="mixed-targets"),
    pytest.param("Source", ("event", "source", "title"), "extra", id="extra-target-field"),
    pytest.param("Source", ("event", "agent"), "editor", id="client-supplied-event-author"),
    pytest.param("Source", ("event", "op"), "upsert", id="delete-disguised-as-upsert"),
    pytest.param("Source", ("ledger",), {"source_id": "other", "chunk_ids": [], "entity_ids": [], "claim_ids": []},
                 id="delete-with-ledger"),
])
def test_delete_submit_refuses_changed_material_before_enqueue(owner_lab, kind, path, value):
    lab = owner_lab
    draft = lab.delete(kind, "i22-target")
    with lab.opened() as (owner, _store):
        _refused_without_effect(lab, owner, "admin", "submit", _changed(draft, path, value))
        _submit(owner, "admin", draft)


def test_delete_submit_refuses_even_a_valid_caller_supplied_signature(owner_lab):
    lab = owner_lab
    draft = lab.delete()
    signed = lab.sign_for_test(draft["event"], draft["key"])
    verify_event(signed, TOPIC, draft["key"].encode(), lab.public_key)
    with lab.opened() as (owner, _store):
        _refused_without_effect(lab, owner, "admin", "submit", {**draft, "event": signed})
        _submit(owner, "admin", draft)


def _changed(draft, path, value):
    changed = deepcopy(draft)
    node = changed
    for field in path[:-1]:
        node = node[field]
    node[path[-1]] = deepcopy(value)
    return changed


@pytest.mark.parametrize("tool,path,value", [
    pytest.param("claim", ("agent",), "admin", id="spoofed-args-author"),
    pytest.param("claim", ("preview",), "безопасная операция", id="spoofed-args-preview"),
    pytest.param("claim", ("event", "agent"), "admin", id="spoofed-event-author"),
    pytest.param("claim", ("event", "agent"), "editor", id="author-must-be-absent-even-if-correct"),
    pytest.param("claim", ("event", "claims", 0, "agent"), "admin", id="nested-author"),
    pytest.param("claim", ("event", SIGNATURE_FIELD), "not-an-operator-signature", id="ordinary-with-signature"),
    pytest.param("claim", ("event", "delete_relations"), [], id="ordinary-with-delete-field"),
    pytest.param("claim", ("event", "claims", 0, "op"), "delete", id="ordinary-with-nested-delete-op"),
    pytest.param("document", ("event", "relations", 0, "delete_ids"), ["foreign"], id="nested-delete-ids"),
    pytest.param("claim", ("ledger", "agent"), "admin", id="spoofed-ledger-author"),
    pytest.param("claim", ("ledger", "claim_ids"), ["foreign"], id="foreign-ledger-claim"),
    pytest.param("claim", ("ledger", "source_id"), "foreign", id="foreign-ledger-source"),
    pytest.param("document", ("ledger", "entity_ids"), ["foreign"], id="foreign-ledger-entity"),
    pytest.param("image", ("ledger", "chunk_ids"), ["foreign"], id="foreign-ledger-chunk"),
    pytest.param("link", ("ledger",), {"source_id": None, "chunk_ids": [], "entity_ids": [], "claim_ids": []},
                 id="link-with-ledger"),
    pytest.param("claim", ("ledger",), None, id="claim-without-ledger"),
    pytest.param("claim", ("key",), "foreign", id="claim-key-mismatch"),
    pytest.param("document", ("key",), "foreign", id="document-key-mismatch"),
    pytest.param("image", ("key",), "foreign", id="image-key-mismatch"),
    pytest.param("link", ("key",), "foreign", id="link-key-mismatch"),
    pytest.param("claim", ("tool",), "kb_link", id="tool-does-not-match-event"),
])
def test_ordinary_submit_refuses_changed_material_before_enqueue(owner_lab, tool, path, value):
    lab = owner_lab
    draft, _ = ordinary("kb_link" if tool == "link" else f"kb_ingest_{tool}")
    with lab.opened() as (owner, _store):
        _refused_without_effect(lab, owner, "editor", "submit", _changed(draft, path, value))
        _submit(owner, "editor", draft)


@pytest.mark.parametrize("field", ["tool", "key", "event", "ledger"])
def test_submit_requires_every_field_even_a_null_ledger(owner_lab, field):
    draft = owner_lab.delete()
    with owner_lab.opened() as (owner, _store):
        _refused_without_effect(owner_lab, owner, "admin", "submit", {k: v for k, v in draft.items() if k != field})
        _submit(owner, "admin", draft)


def test_lost_ack_leaves_signed_job_and_blocks_same_and_other_deletions_after_reopen(owner_lab):
    lab = owner_lab
    first = lab.delete()
    second = lab.delete("Claim", "i22-next-target")

    def lose_ack(_key, _event):
        raise OSError("synthetic loss of publication ACK")

    lab.at_publish = lose_ack
    with lab.opened() as (owner, store):
        first_pid = _submit(owner, "admin", first)
        second_pid = _submit(owner, "admin", second)
        with pytest.raises(RuntimeError, match="доставка неизвестна"):
            owner.dispatch("operator", "approve", {"pid": first_pid})
        _job_event(lab, store, first_pid, "admin", first, state="unknown")
    original = lab.snapshot()
    assert [(row["id"], row["status"]) for row in original["pending_writes"]] == [
        (first_pid, "approved"), (second_pid, "pending"),
    ]
    assert [job["pending_id"] for job in original["approval_jobs"]] == [first_pid]
    assert not original["ingest_batches"]

    # A fresh sender would ACK: the stored result, not a repeatedly failing stub, must stop it.
    lab.at_publish = None
    with lab.opened() as (owner, _store):
        with pytest.raises(RuntimeError, match="доставка неизвестна"):
            owner.dispatch("operator", "approve", {"pid": first_pid})
        assert lab.snapshot() == original and len(lab.sent) == 1
        with pytest.raises((ValueError, RuntimeError)):
            owner.dispatch("operator", "approve", {"pid": second_pid})
        assert lab.snapshot() == original and len(lab.sent) == 1


@pytest.mark.parametrize("reuse", [True, False], ids=["reused-op-id", "fresh-op-id"])
def test_deletion_after_exact_receipts_requires_new_op_id(owner_lab, monkeypatch, reuse):
    import isolated_owner

    lab = owner_lab
    sign = Mock(wraps=delete_authority.sign_event)
    monkeypatch.setattr(delete_authority, "sign_event", sign)
    monkeypatch.setattr(isolated_owner, "_new_ids", lambda: ("i22-first-correlation", "i22-first-batch"))
    first = lab.delete()
    with lab.opened() as (owner, store):
        pid = _submit(owner, "admin", first)
        result = owner.dispatch("operator", "approve", {"pid": pid})
        first_batch = _job_event(lab, store, pid, "admin", first, state="acknowledged", result=result)
        sign.assert_called_once()
    key, event = lab.sent[0]
    permit = permit_for(event, TOPIC, key.encode())
    writer, peer = Fence(lab.fence_path), Fence(lab.fence_path)
    effects = []
    meet(writer, peer, "neo4j", permit)
    assert writer.apply("neo4j", permit, lambda: effects.append("neo4j")) is True
    assert apply_delivery(peer, "clickhouse", permit, lambda: effects.append("clickhouse")) is True
    assert effects == ["neo4j", "clickhouse"]
    with closing(sqlite3.connect(lab.fence_path.as_uri() + "?mode=ro", uri=True)) as db:
        receipt = db.execute("SELECT generation, digest, applied FROM deletion_operations WHERE op_id=?",
                             (permit["op_id"],)).fetchone()
    assert receipt == (int(permit["generation"].rsplit(":", 1)[1]), permit["digest"], 3)

    second = lab.delete("Claim", "i22-next-target")
    assert second["event"]["generation"] == writer.snapshot() != event["generation"]
    assert second["event"]["batch_id"] not in (first["event"]["batch_id"], first_batch)
    if reuse:
        second["event"].update(op_id=permit["op_id"], correlation_id=permit["op_id"])
    else:
        assert second["event"]["op_id"] != permit["op_id"]
    new_batch = "i22-next-batch"
    assert new_batch != first_batch
    monkeypatch.setattr(isolated_owner, "_new_ids", lambda: ("i22-next-correlation", new_batch))

    sign.reset_mock()
    sent = deepcopy(lab.sent)
    with lab.opened() as (owner, store):
        before = lab.snapshot()
        if reuse:
            saved_jobs = before["approval_jobs"]
            refused = False
            try:
                next_pid = _submit(owner, "admin", second)
                before = lab.snapshot()  # A denial at decision time must leave the request pending.
                assert before["approval_jobs"] == saved_jobs
                owner.dispatch("operator", "approve", {"pid": next_pid})
            except (PermissionError, ValueError, RuntimeError):
                refused = True
            assert (refused, sign.call_count, len(lab.sent) - len(sent), lab.snapshot() == before) == (
                True, 0, 0, True,
            ), "completed op_id accepted in a fresh generation (refused, signatures, sends, queue unchanged)"
            assert lab.sent == sent
        else:
            next_pid = _submit(owner, "admin", second)
            result = owner.dispatch("operator", "approve", {"pid": next_pid})
            assert result["approved"] == next_pid and result["batch_id"] == new_batch
            job = store.approval_job(next_pid)
            assert job["state"] == "acknowledged" and job["acked_at"]
            ((next_key, next_event),) = lab.sent[len(sent):]
            assert lab.sent[:len(sent)] == sent
            assert next_key == second["key"] and next_event == json.loads(job["event_json"])
            assert next_event["op_id"] == second["event"]["op_id"] and next_event["batch_id"] == new_batch
            assert next_event["generation"] == second["event"]["generation"]
            verify_event(next_event, TOPIC, next_key.encode(), lab.public_key)
            sign.assert_called_once()


IPC_LIMIT = 1_048_576  # OBS-04, bytes before LF.


class _Inbound(io.BytesIO):
    recv = io.BytesIO.read

    def settimeout(self, _seconds):
        pass


def _owner_rpc(owner, channel, op, args):
    request = isolated_ipc._encode({"v": 1, "op": op, "args": args}, IPC_LIMIT)
    conn = _Inbound(request + b"\n")
    reply = isolated_ipc._dispatch(conn, channel, owner.dispatch, isolated_ipc.monotonic() + 5.0)
    return isolated_ipc._reply(reply, channel, op)


@pytest.mark.parametrize("length,fits", [(200_000, True), (300_000, False)], ids=["fits", "show-overflows"])
def test_submit_requires_full_operator_show_to_fit_ipc(owner_lab, length, fits):
    lab = owner_lab
    probe, _ = ordinary("kb_link")
    small_target = probe["event"]["relations"][0]["to"]
    target = "я" * length + "-i22-tail"
    draft = _changed(ordinary("kb_link")[0], ("event", "relations", 0, "to"), target)
    with lab.opened() as (owner, _store):
        seed, error = _owner_rpc(owner, "editor", "submit", probe)
        assert error is None and type(seed) is int
        reference, error = _owner_rpc(owner, "operator", "show", {"pid": seed})
        assert error is None and small_target in reference["preview"]
        projected = {**reference, "event": {**draft["event"], "agent": "editor"},
                     "ledger": draft["ledger"], "preview": reference["preview"].replace(small_target, target)}
        full_reply = {"ok": True, "result": projected}
        # A smaller control proves the algorithm returns the whole event and the preview.
        if fits:
            isolated_ipc._encode(full_reply, IPC_LIMIT)
            pid, error = _owner_rpc(owner, "editor", "submit", draft)
            assert error is None and type(pid) is int and pid != seed
            shown, error = _owner_rpc(owner, "operator", "show", {"pid": pid})
            assert error is None and shown["created_at"]
            assert shown == {**projected, "id": pid, "created_at": shown["created_at"]}
        else:
            with pytest.raises(ValueError):
                isolated_ipc._encode(full_reply, IPC_LIMIT)
            before = lab.snapshot()
            # _owner_rpc encodes the submit frame with the same limit before it calls the real dispatcher.
            pid, error = _owner_rpc(owner, "editor", "submit", draft)
            show_error = _owner_rpc(owner, "operator", "show", {"pid": pid})[1] if type(pid) is int else None
            unchanged = lab.snapshot() == before
            assert pid is None and error is not None and unchanged, (
                f"submit returned pid={pid}, error={error!r}; show error={show_error!r}; queue unchanged={unchanged}"
            )
    assert not lab.sent


def test_busy_pending_add_commit_rolls_back_before_next_submit(owner_lab):
    lab = owner_lab
    first, _ = ordinary("kb_link")
    second, _ = ordinary("kb_ingest_claim")
    with lab.opened() as (owner, store):
        writer = store._conn
        writer.execute("PRAGMA busy_timeout=0")
        trace = []
        writer.set_trace_callback(trace.append)
        with closing(sqlite3.connect(lab.path.as_uri() + "?mode=ro", uri=True)) as reader:
            reader.execute("BEGIN")
            assert reader.execute("SELECT key FROM pending_writes").fetchall() == []
            # Pin a shared lock in rollback-journal mode: the INSERT can run with
            # a reserved lock, but COMMIT cannot acquire the exclusive lock.
            assert reader.execute("PRAGMA journal_mode").fetchone() == ("delete",)
            with pytest.raises(sqlite3.OperationalError) as failure:
                owner.dispatch("editor", "submit", first)
            assert failure.value.sqlite_errorcode == sqlite3.SQLITE_BUSY
            assert any(sql.startswith("INSERT INTO pending_writes") for sql in trace) and "COMMIT" in trace
            left_open = writer.in_transaction
            hidden = writer.execute("SELECT key FROM pending_writes").fetchall()
            assert reader.execute("SELECT key FROM pending_writes").fetchall() == []
            reader.rollback()

        next_pid = _submit(owner, "editor", second)
        after = lab.snapshot()
        persisted = [(row["id"], row["key"]) for row in after["pending_writes"]]
        assert (left_open, hidden, persisted) == (False, [], [(next_pid, second["key"])]), (
            f"after busy COMMIT: transaction open={left_open}, hidden={hidden}, persisted after next submit={persisted}"
        )
        assert not writer.in_transaction and not after["approval_jobs"] and not lab.sent


@pytest.mark.parametrize("op", ["approve", "reject"])
def test_expired_request_cannot_be_approved_or_rejected(owner_lab, op):
    lab = owner_lab
    with lab.opened() as (owner, _store):
        pid = _submit(owner, "admin", lab.delete())
    lab.age(pid)
    with lab.opened() as (owner, _store):
        args = {"pid": pid}
        if op == "approve":
            with pytest.raises(ValueError, match="expired"):
                owner.dispatch("operator", op, args)
        else:
            assert owner.dispatch("operator", op, args) is False
        state = lab.snapshot()
        (row,) = state["pending_writes"]
        assert row["id"] == pid and row["status"] == "expired" and row["decided_at"]
        assert not lab.sent and not state["approval_jobs"] and not state["ingest_batches"]


def _check_summary(result, pending, failures):
    assert result == {"pending": pending, "failures": failures}
    assert all(type(count) is int for count in result.values())


def test_summary_counts_stored_pending_even_after_ttl_without_mutating_sqlite(owner_lab):
    lab = owner_lab
    with lab.opened() as (owner, store):
        _check_summary(owner.dispatch("diagnostics", "summary", {}), pending=0, failures=0)
        active = _submit(owner, "admin", lab.delete(key="fresh-source"))
        old = _submit(owner, "admin", lab.delete(key="expired-source"))
        rejected = _submit(owner, "admin", lab.delete(key="rejected-source"))
        assert owner.dispatch("operator", "reject", {"pid": rejected}) is True
        store.failure_add("batch-with-error", "i22-failed", "synthetic failure", "not for summary output")

    lab.age(old)
    snapshot = lab.snapshot()
    assert [(row["id"], row["status"]) for row in snapshot["pending_writes"]] == [
        (active, "pending"), (old, "pending"), (rejected, "rejected"),
    ]
    saved_old = snapshot["pending_writes"][1]
    assert saved_old["created_at"] == "2000-01-01 00:00:00" and saved_old["decided_at"] is None
    with lab.opened():  # control: reopening alone is not expiry
        pass
    assert lab.snapshot() == snapshot

    with lab.opened() as (owner, _store):
        db_bytes = lab.path.read_bytes()
        for _ in range(2):
            result = owner.dispatch("diagnostics", "summary", {})
            assert lab.snapshot() == snapshot, "summary rewrote stored pending, schema or journals"
            _check_summary(result, pending=2, failures=1)
        for channel in sorted(CHANNELS - {"diagnostics"}):
            _refused_without_effect(lab, owner, channel, "summary", {})
        _refused_without_effect(lab, owner, "diagnostics", "summary", {"pid": old})
        assert lab.path.read_bytes() == db_bytes
    assert lab.snapshot() == snapshot and not lab.sent


def test_summary_does_not_migrate_schema_of_the_already_open_store(owner_lab):
    lab = owner_lab
    with lab.opened() as (owner, store):
        _submit(owner, "admin", lab.delete())
        # A previous queue schema still has all the data needed by summary.
        with store._conn:
            store._conn.execute("ALTER TABLE pending_writes DROP COLUMN approval_protocol")
        before = lab.snapshot()
        assert "approval_protocol" not in before["pending_writes"][0]
        db_bytes = lab.path.read_bytes()
        _check_summary(owner.dispatch("diagnostics", "summary", {}), pending=1, failures=0)
        assert lab.snapshot() == before and lab.path.read_bytes() == db_bytes and not lab.sent


def test_state_batch_status_returns_only_named_result_for_own_channel(owner_lab):
    lab = owner_lab
    with lab.opened() as (owner, store):
        batch_id = "i22-saved-batch"
        args = {"batch_id": batch_id}
        assert owner.dispatch("state", "batch_status", args) is None
        store.ledger_put(batch_id, "i22-source", ["i22-chunk"], ["i22-entity"], ["i22-claim"], "editor")
        store.failure_add(batch_id, "i22-chunk", "synthetic chunk failure")
        store.failure_add(batch_id, "i22-entity", "resolved synthetic failure")
        resolved = next(row for row in store.failures_list() if row["item_id"] == "i22-entity")
        assert store.failure_resolve(resolved["rowid"], "synthetic fix") == 1
        store.failure_add("other-batch", "other-item", "other synthetic failure")
        before = lab.snapshot()
        expected = {"chunk_ids": ["i22-chunk"], "entity_ids": ["i22-entity"], "claim_ids": ["i22-claim"],
                    "agent": "editor", "failed": 1}
        got = owner.dispatch("state", "batch_status", args)
        assert isinstance(got, dict) and {field: got[field] for field in expected} == expected
        assert type(got["failed"]) is int
        for channel in sorted(CHANNELS - {"state"}):
            _refused_without_effect(lab, owner, channel, "batch_status", args, private=("i22-chunk", "i22-claim"))
        _refused_without_effect(lab, owner, "state", "batch_status", {**args, "agent": "admin"})
        assert lab.snapshot() == before and not lab.sent


def test_state_search_patterns_matches_l1_filter_and_limit_without_leaking(owner_lab):
    lab = owner_lab
    with lab.opened() as (owner, store):
        vector = [1.0, 0.0, 0.0, 0.0]
        store.upsert_entry("foreign-pack", "other-pack", "pattern", "Other", {"text": "other pack"}, vector)
        store.upsert_entry("closest-in-pack", PACK, "pattern", "Queue", {"text": "test pattern"}, [0.9, 0.0, 0.0, 0.0])
        store.upsert_entry("second-in-pack", PACK, "pattern", "Store", {"text": "test store"}, [0.5, 0.0, 0.0, 0.0])
        before = lab.snapshot()
        args = {"vector": vector, "pack": PACK, "limit": 1}
        expected = store.search(vector, PACK, 1)
        assert [hit["id"] for hit in expected] == ["closest-in-pack"]
        assert owner.dispatch("state", "search_patterns", args) == expected
        assert owner.dispatch("state", "search_patterns", {**args, "pack": "unknown-pack"}) == []
        assert owner.dispatch("state", "search_patterns", {**args, "pack": None}) == store.search(vector, None, 1)
        for channel in sorted(CHANNELS - {"state"}):
            _refused_without_effect(lab, owner, channel, "search_patterns", args, private=("closest-in-pack", "test pattern"))
        _refused_without_effect(lab, owner, "state", "search_patterns", {**args, "agent": "admin"})
        assert lab.snapshot() == before and not lab.sent
