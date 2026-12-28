"""OBS-04 / R22-02, R22-06: authenticate before consulting laboratory policy."""

import sqlite3

from revocation_helpers import AGENT, B, C, TOKEN, revocation_mcp  # noqa: F401


B_ID, C_ID = B["id"], C["id"]
UNKNOWN_ID = "lab-unknown-fetch-id"
WRONG_TOKEN = "synthetic-invalid-bearer"
RPC_ID = "lab-unauthenticated-fetch"
AUTH_CASES = {"missing": None, "invalid": f"Bearer {WRONG_TOKEN}"}
FETCH_CASES = {"B": (B_ID,), "unknown": (UNKNOWN_ID,), "C": (C_ID,), "mixed": (C_ID, B_ID)}


def _unauthenticated_fetch(client, authorization, ids):
    # Keep the real MCP session and negotiation headers, but not its good Bearer.
    request = client.build_request("POST", "/mcp", json={
        "jsonrpc": "2.0", "id": RPC_ID, "method": "tools/call",
        "params": {"name": "kb_fetch", "arguments": {"ids": list(ids)}},
    })
    del request.headers["Authorization"]
    if authorization is not None:
        request.headers["Authorization"] = authorization
    return client.send(request)


def _assert_same_unauthorized(lab, responses):
    unexpected = {}
    for case, reply in responses.items():
        observed = reply.status_code, reply.headers.get("www-authenticate")
        if observed != (401, "Bearer"):
            unexpected[case] = observed
    assert not unexpected, f"expected 401 with Bearer challenge; mismatches: {unexpected}"

    markers = (*B.values(), *C.values(), UNKNOWN_ID, RPC_ID, TOKEN, WRONG_TOKEN,
               AGENT, lab.rid, lab.path.name)
    baseline = next(iter(responses.values()))
    for case, reply in responses.items():
        assert reply.json() == {"error": "unauthorized"}, case
        assert reply.content == baseline.content, case
        assert sorted(reply.headers.multi_items()) == sorted(baseline.headers.multi_items()), case
        assert "mcp-session-id" not in reply.headers, case
        outgoing = reply.content + b"\n" + b"\n".join(k + b": " + v for k, v in reply.headers.raw)
        assert not any(marker.encode() in outgoing for marker in markers), case


def test_unauthenticated_fetch_does_not_distinguish_registry_state(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as client:
        start = len(lab.backend.calls)
        replies = {
            f"before/{auth}/{case}": _unauthenticated_fetch(client, header, ids)
            for auth, header in AUTH_CASES.items() for case, ids in FETCH_CASES.items()
        }
        lab.revoke(B_ID)
        replies.update({
            f"after/{auth}/{case}": _unauthenticated_fetch(client, header, ids)
            for auth, header in AUTH_CASES.items() for case, ids in FETCH_CASES.items()
        })
        assert lab.backend.calls[start:] == []
        _assert_same_unauthorized(lab, replies)


def test_authenticated_fetch_distinguishes_revoked_b_from_c(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as client:
        lab.check_fetch(client, B)
        lab.check_fetch(client, C)
        lab.revoke(B_ID)
        lab.check_fetch(client, C)
        start = len(lab.backend.calls)
        lab.assert_denied(client.fetch(B_ID), no_calls_since=start)


def test_unauthenticated_fetch_never_opens_policy_file(revocation_mcp, monkeypatch):
    lab = revocation_mcp
    connect = sqlite3.connect
    policy_paths = {str(lab.path), lab.path.as_uri()}
    opens = []

    def observe_connect(database, *args, **kwargs):
        # Record actual open attempts, without substituting a policy decision.
        if str(database).partition("?")[0] in policy_paths:
            opens.append(database)
        return connect(database, *args, **kwargs)

    lab.revoke(B_ID)
    with lab.client() as client, monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", observe_connect)
        lab.check_fetch(client, C)
        assert opens, "authenticated control did not read the registry"
        opens.clear()
        start = len(lab.backend.calls)
        replies = {f"present/{auth}": _unauthenticated_fetch(client, header, (C_ID,))
                   for auth, header in AUTH_CASES.items()}
        present_opens = len(opens)
        opens.clear()

        displaced = lab.path.with_suffix(".offline")
        lab.path.rename(displaced)
        try:
            replies.update({f"unavailable/{auth}": _unauthenticated_fetch(client, header, (C_ID,))
                            for auth, header in AUTH_CASES.items()})
            unavailable_opens = len(opens)
            lab.assert_denied(client.fetch(C_ID), no_calls_since=start)
            assert not lab.path.exists(), "unavailable registry was recreated"
        finally:
            displaced.replace(lab.path)

    with lab.client() as reopened:
        lab.check_fetch(reopened, C)
        start = len(lab.backend.calls)
        lab.assert_denied(reopened.fetch(B_ID), no_calls_since=start)

    statuses = {case: reply.status_code for case, reply in replies.items()}
    assert (present_opens, unavailable_opens) == (0, 0), (
        f"unauthenticated registry opens: present={present_opens}, unavailable={unavailable_opens}; "
        f"HTTP statuses: {statuses}"
    )
    _assert_same_unauthorized(lab, replies)
