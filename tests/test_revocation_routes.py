"""OBS-04 / ADR-08: revoke at the real MCP client boundary in both read modes."""

import pytest

from common.deletion_fence import Fence
from fence_helpers import PROJECTIONS, apply_delivery, meet
from revocation_helpers import (
    AGENT, B, BATCH_ID, C, CLAIM_ID, CLAIM_TEXT, ENTITY_ID, ENTITY_TITLE, FAILED_ID,
    L1_ID, L1_MARKER, L1_TITLE, QVEC, SEARCH_QUERY, read_result, revocation_mcp,  # noqa: F401
)


B_ID, C_ID = B["id"], C["id"]
UNKNOWN_ID = "lab-unknown-id"


def test_search_denied_before_warm_l1_and_derived_reads(revocation_mcp):
    lab = revocation_mcp
    with lab.client(seed_routes=True) as client:
        start = len(lab.backend.calls)
        before = read_result(client.tool("kb_search", query=SEARCH_QUERY))
        assert before["degraded"] == []
        hits = {item["id"]: item for item in before["items"]}
        assert len(hits) == len(before["items"]) == 3
        assert hits[L1_ID]["kind"] == "l1_pattern"
        assert hits[L1_ID]["title"] == L1_TITLE and L1_MARKER in hits[L1_ID]["snippet"]
        assert hits[CLAIM_ID]["kind"] == "claim" and hits[CLAIM_ID]["snippet"] == CLAIM_TEXT
        assert hits[ENTITY_ID]["title"] == ENTITY_TITLE and hits[ENTITY_ID]["related"] == [B_ID]
        lab.assert_route_calls(start, local=[
            ("embed", (SEARCH_QUERY,)), ("l1:search", QVEC), ("neo4j:entity", QVEC),
            ("neo4j:related", (ENTITY_ID,)), ("neo4j:claim", QVEC), ("clickhouse:search", QVEC),
        ], kafka=[(f"kafka:{target}:search", (SEARCH_QUERY,)) for target in PROJECTIONS])

        lab.revoke(B_ID)
        start = len(lab.backend.calls)
        after = client.tool("kb_search", query=SEARCH_QUERY)
        lab.assert_denied(after, no_calls_since=start, additional_markers=(
            L1_ID, L1_TITLE, L1_MARKER, CLAIM_ID, CLAIM_TEXT, ENTITY_ID, ENTITY_TITLE, SEARCH_QUERY,
            '"items"', '"related"', '"score"',
        ))


@pytest.mark.parametrize("depth", (1, 2))
def test_neighbors_of_independent_c_denied_before_graph_reads(revocation_mcp, depth):
    # C's text is independent, its graph neighborhood is not.
    lab = revocation_mcp
    with lab.client() as client:
        start = len(lab.backend.calls)
        before = read_result(client.tool("kb_neighbors", id=C_ID, depth=depth))
        if depth == 1:
            edges = [dict(rel="ABOUT", dir="in", id=CLAIM_ID, kind="claim", name=CLAIM_TEXT)]
        else:
            edges = [
                {"from": CLAIM_ID, "from_name": CLAIM_TEXT, "rel": "ABOUT", "to": C_ID, "name": C["title"]},
                {"from": CLAIM_ID, "from_name": CLAIM_TEXT, "rel": "SUPPORTED_BY", "to": B_ID, "name": B["title"]},
            ]
        assert before == {"edges": edges}
        lab.assert_route_calls(start, local=[("neo4j:neighbors", (C_ID, depth))],
                               kafka=[("kafka:neo4j:neighbors", (C_ID, depth))])

        lab.revoke(B_ID)
        lab.check_fetch(client, C)
        start = len(lab.backend.calls)
        after = client.tool("kb_neighbors", id=C_ID, depth=depth)
        lab.assert_denied(after, no_calls_since=start, additional_markers=(CLAIM_ID, CLAIM_TEXT, '"edges"'))


def test_ingest_status_denied_before_ledger_and_projection_counts(revocation_mcp):
    lab = revocation_mcp
    with lab.client(seed_routes=True) as client:
        start = len(lab.backend.calls)
        before = read_result(client.tool("kb_ingest_status", batch_id=BATCH_ID))
        assert before == dict(batch_id=BATCH_ID, done=2, pending=1, failed=1, agent=AGENT)
        lab.assert_route_calls(start, local=[
            ("l1:ledger_get", (BATCH_ID,)), ("clickhouse:status", (B_ID, FAILED_ID)),
            ("neo4j:status", (ENTITY_ID, CLAIM_ID)), ("l1:failures_for", (BATCH_ID,)),
        ])

        lab.revoke(B_ID)
        start = len(lab.backend.calls)
        after = client.tool("kb_ingest_status", batch_id=BATCH_ID)
        lab.assert_denied(after, no_calls_since=start, additional_markers=(
            BATCH_ID, FAILED_ID, CLAIM_ID, ENTITY_ID, '"done"', '"pending"', '"failed"',
        ))


def test_reused_b_id_and_unknown_id_have_same_nonrevealing_denial(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as client:
        lab.check_fetch(client, B)
        start = len(lab.backend.calls)
        lab.assert_read(client.fetch(UNKNOWN_ID))
        lab.assert_fetch_path(start, UNKNOWN_ID)

        lab.revoke(B_ID)
        replacement = dict(B, title="lab-reinserted-title", source_uri="synthetic://lab-reinserted-uri",
                           text="lab-reinserted-text")
        lab.backend.rows[B_ID] = replacement
        lab.check_fetch(client, C)
        start = len(lab.backend.calls)
        reused = client.fetch(B_ID)
        split = len(lab.backend.calls)
        missing = client.fetch(UNKNOWN_ID)
        markers = (UNKNOWN_ID, replacement["title"], replacement["source_uri"], replacement["text"])
        lab.assert_denied(reused, no_calls_since=start, calls_through=split, additional_markers=markers)
        lab.assert_denied(missing, no_calls_since=split, additional_markers=markers)
        assert reused.content == missing.content
        assert [(k, v) for k, v in reused.headers.raw if k.lower() != b"date"] == [
            (k, v) for k, v in missing.headers.raw if k.lower() != b"date"
        ]


def test_revoking_c_closes_its_only_permitted_fetch_without_reopening_b(revocation_mcp):
    lab = revocation_mcp
    with lab.client() as client:
        lab.check_fetch(client, B)
        lab.revoke(B_ID)
        lab.check_fetch(client, C)
        lab.revoke(C_ID)
        start = len(lab.backend.calls)
        revoked_c = client.fetch(C_ID)
        split = len(lab.backend.calls)
        still_revoked_b = client.fetch(B_ID)
        lab.assert_denied(revoked_c, no_calls_since=start, calls_through=split)
        lab.assert_denied(still_revoked_b, no_calls_since=split)


@pytest.mark.parametrize("first,second", [PROJECTIONS, PROJECTIONS[::-1]])
def test_b_stays_revoked_through_real_fence_completion_of_a(revocation_mcp, tmp_path, first, second):
    lab = revocation_mcp
    fence_path = tmp_path / "physical-a.sqlite"
    Fence.create(fence_path)
    fence = Fence(fence_path)
    generation = fence.snapshot()
    permit = dict(op_id="synthetic-A", generation=generation, digest="a" * 64)
    effects = []

    with lab.client() as client:
        lab.check_fetch(client, B)
        lab.check_fetch(client, C)
        meet(fence, Fence(fence_path), first, permit)
        assert fence.apply(first, permit, lambda: effects.append(first)) is True
        assert effects == [first]
        with pytest.raises(RuntimeError, match="Снимок доступен только в покое"):
            Fence(fence_path).snapshot()

        lab.revoke(B_ID)  # acknowledge the separate revocation while A is still only half applied
        assert effects == [first]
        with pytest.raises(RuntimeError, match="Снимок доступен только в покое"):
            Fence(fence_path).snapshot()
        lab.check_fetch(client, C)
        paused_start = len(lab.backend.calls)
        while_paused = client.fetch(B_ID)
        paused_end = len(lab.backend.calls)

        assert apply_delivery(Fence(fence_path), second, permit, lambda: effects.append(second)) is True
        assert effects == [first, second]
        assert Fence(fence_path).snapshot() != generation
        assert lab.backend.rows[B_ID] == B  # A did not physically erase B
        lab.check_fetch(client, C)
        start = len(lab.backend.calls)
        after_completion = client.fetch(B_ID)
        lab.assert_denied(while_paused, no_calls_since=paused_start, calls_through=paused_end)
        lab.assert_denied(after_completion, no_calls_since=start)
