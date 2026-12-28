"""OBS-04/ADR-08: revocation through the separate lab ASGI boundary."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from revocation_helpers import B, C, WAIT, HoldFetchBody, revocation_mcp  # noqa: F401


B_ID, C_ID = B["id"], C["id"]


def test_real_mcp_fetch_controls(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as client:
        assert client.post("/mcp", headers={"Authorization": "Bearer invalid"}).status_code == 401
        lab.check_fetch(client, B)
        lab.check_fetch(client, C)


def test_lab_allows_only_reads_before_revocation(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as client:
        # The synthetic Bearer profile has write scope; the lab must still
        # deny the request before the MCP tool can attempt a publication.
        text = "lab-forbidden-write"
        response = client.tool("kb_ingest_claim", text=text)
        lab.assert_denied(response, additional_markers=(text,), no_calls_since=0)
        lab.check_fetch(client, B)


@pytest.mark.parametrize("ids", [(B_ID,), (C_ID, B_ID), (C_ID, C_ID)], ids=["B", "mixed", "repeated-C"])
def test_revoked_fetch_is_denied_before_backend(revocation_mcp, ids):
    lab = revocation_mcp
    with lab.client() as client:
        lab.check_fetch(client, B)
        lab.check_fetch(client, C)
        lab.revoke(B_ID)
        lab.check_fetch(client, C)  # deny-all or serving the registry instead of MCP cannot pass
        start = len(lab.backend.calls)
        response = client.fetch(*ids)
        lab.assert_denied(response, no_calls_since=start)


def test_other_read_tool_is_closed_after_revocation(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as client:
        before = client.tool("kb_stats")
        assert before.status_code == 200 and b"documents" in before.content
        assert lab.backend.calls == [("stats", ())]
        lab.revoke(B_ID)
        response = client.tool("kb_stats")
        lab.assert_denied(response, additional_markers=("documents",), no_calls_since=1)


def test_prepared_fetch_cannot_leave_after_revocation(revocation_mcp):
    lab = revocation_mcp
    hold = HoldFetchBody()
    with lab.client(inner=hold) as client, ThreadPoolExecutor(max_workers=1) as requester:
        lab.check_fetch(client, C)
        start = len(lab.backend.calls)
        pending = requester.submit(client.fetch, B_ID)
        try:
            assert hold.ready.wait(WAIT), "server did not prepare a B result"
            assert B["id"].encode() in hold.body and B["text"].encode() in hold.body
            assert not pending.done()
            lab.assert_fetch_path(start, B_ID)
            lab.revoke(B_ID)
        finally:
            hold.release.set()
        response = pending.result(timeout=WAIT)
        lab.assert_fetch_path(start, B_ID)  # one read started before revoke; no retry
        lab.check_fetch(client, C)
        lab.assert_denied(response)


def test_changed_independent_text_is_not_approved_by_id_alone(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as client:
        lab.check_fetch(client, C)
        lab.revoke(B_ID)
        lab.check_fetch(client, C)
        changed_text = "lab-c-different-but-not-a-b-marker"
        lab.backend.rows[C_ID]["text"] = changed_text
        start = len(lab.backend.calls)
        response = client.fetch(C_ID)
        lab.assert_fetch_path(start, C_ID)
        lab.assert_denied(response, additional_markers=(changed_text,))


def test_revocation_survives_fresh_app_and_mcp_session(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as first:
        lab.check_fetch(first, B)
        lab.revoke(B_ID)
        first_session = first.headers["Mcp-Session-Id"]
    with lab.client() as reopened:
        assert reopened.headers["Mcp-Session-Id"] != first_session
        lab.check_fetch(reopened, C)
        start = len(lab.backend.calls)
        response = reopened.fetch(B_ID)
        lab.assert_denied(response, no_calls_since=start)
