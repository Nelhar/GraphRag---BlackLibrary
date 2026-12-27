"""Offline T08a contract tests; all documents and candidates are synthetic."""

import pytest

import obs02_runner as runner


def document(id_, *, source_id=None, version=1, active=True, kind="chunk",
             pack="alpha", text="Synthetic note.", origin=None):
    return {
        "id": id_, "source_id": source_id or f"src-{id_}", "version": version,
        "active": active, "kind": kind, "pack": pack, "text": text, "origin": origin,
    }


def query(id_="q", *, term="ion spindle", packs=("alpha",), share_personal=False,
          relevant=(), candidates=(), lexical=()):
    return {
        "id": id_, "group": "normal", "query": term, "packs": list(packs),
        "share_personal": share_personal, "relevant": list(relevant),
        "candidates": [{"id": id_, "score": score} for id_, score in candidates],
        "lexical": list(lexical),
    }


def dataset(documents, *queries, k=4):
    return {"schema": 1, "k": k, "documents": list(documents), "queries": list(queries)}


def assert_result(result, id_, returned, strong, recall, rr):
    assert result["id"] == id_
    assert result["returned"] == returned
    assert result["strong"] is strong
    assert result["recall"] == recall
    assert result["rr"] == rr


@pytest.mark.parametrize(
    ("relevant", "returned", "k", "expected"),
    [
        pytest.param(["a", "b"], ["x", "a", "y", "b"], 4, (1, 0.5), id="hit-at-k"),
        pytest.param(["a", "b"], ["x", "a", "y", "z", "b"], 4, (0.5, 0.5),
                     id="hit-beyond-k-ignored"),
        pytest.param(["a", "a", "b"], ["x", "a", "a", "y", "b"], 4, (0.5, 0.5),
                     id="unique-relevance-raw-ranks"),
        pytest.param(["a"], ["x", "x", "a"], 3, (1, 1 / 3), id="rr-counts-duplicate-slots"),
        pytest.param(["a"], ["x", "y", "a"], 2, (0, 0), id="first-hit-outside-window"),
        pytest.param(["a"], [], 4, (0, 0), id="empty-result"),
        pytest.param([], ["a"], 4, (None, None), id="no-judgments"),
    ],
)
def test_metrics(relevant, returned, k, expected):
    assert runner.metrics(relevant, returned, k) == expected


def test_exact_lexical_match_promotes_dense_chunk_and_makes_result_strong():
    docs = [document("dense-first"), document("exact", text="The ion spindle rotates.")]
    candidates = [("dense-first", 0.56), ("exact", 0.52)]
    off, on = runner.evaluate(dataset(
        docs,
        query("z-no-lex", relevant=["exact"], candidates=candidates),
        query("a-with-lex", relevant=["exact"], candidates=candidates, lexical=["exact"]),
    ))
    assert_result(off, "z-no-lex", ["dense-first", "exact"], False, 1, 0.5)
    assert_result(on, "a-with-lex", ["exact", "dense-first"], True, 1, 1)


def test_exact_lexical_match_outside_dense_pool_is_a_miss():
    docs = [document("weak"), document("exact", text="The ion spindle rotates.")]
    result, = runner.evaluate(dataset(docs, query(
        relevant=["exact"], candidates=[("weak", 0.54)], lexical=["exact"],
    )))
    assert_result(result, "q", ["weak"], False, 0, 0)


@pytest.mark.parametrize("kind,origin,score", [
    pytest.param("claim", "llm", 0.73, id="claim"),
    pytest.param("l1", None, 0.74, id="l1"),
])
def test_only_dense_chunks_can_receive_lexical_signal(kind, origin, score):
    docs = [document("exact", kind=kind, origin=origin, text="The ion spindle rotates.")]
    result, = runner.evaluate(dataset(docs, query(
        relevant=["exact"], candidates=[("exact", score)], lexical=["exact"],
    )))
    assert_result(result, "q", ["exact"], False, 1, 1)


def test_inactive_and_out_of_scope_documents_cannot_contribute_to_ranking():
    docs = [
        document("old", source_id="src-note", active=False, text="The ion spindle rotates."),
        document("current", source_id="src-note", version=2),
        document("foreign", pack="beta", text="The ion spindle rotates."),
    ]
    result, = runner.evaluate(dataset(docs, query(
        relevant=["current"], candidates=[("old", 0.99), ("foreign", 0.98), ("current", 0.54)],
        lexical=["old", "foreign"],
    )))
    assert_result(result, "q", ["current"], False, 1, 1)


def test_empty_pack_selection_allows_chunks_in_every_pack():
    docs = [document("in-alpha"), document("in-beta", pack="beta")]
    result, = runner.evaluate(dataset(docs, query(
        packs=[], relevant=["in-alpha", "in-beta"],
        candidates=[("in-beta", 0.83), ("in-alpha", 0.81)],
    )))
    assert_result(result, "q", ["in-beta", "in-alpha"], True, 1, 1)


def test_l1_uses_only_first_pack_in_query_order():
    docs = [document("alpha-def", kind="l1"), document("beta-def", kind="l1", pack="beta")]
    candidates = [("alpha-def", 0.95), ("beta-def", 0.75)]
    beta, alpha = runner.evaluate(dataset(
        docs,
        query("beta-first", packs=["beta", "alpha"], relevant=["beta-def"], candidates=candidates),
        query("alpha-first", packs=["alpha", "beta"], relevant=["alpha-def"], candidates=candidates),
    ))
    assert_result(beta, "beta-first", ["beta-def"], False, 1, 1)
    assert_result(alpha, "alpha-first", ["alpha-def"], True, 1, 1)


def test_personal_claim_is_filtered_before_strong_match_unless_sharing_is_enabled():
    docs = [document("private", kind="claim", origin="human"),
            document("public", kind="claim", origin="llm")]
    candidates = [("private", 0.95), ("public", 0.74)]
    hidden, shared = runner.evaluate(dataset(
        docs,
        query("hidden", relevant=["public"], candidates=candidates),
        query("shared", share_personal=True, relevant=["private"], candidates=candidates),
    ))
    assert_result(hidden, "hidden", ["public"], False, 1, 1)
    assert_result(shared, "shared", ["private", "public"], True, 1, 1)


def test_weak_matches_are_truncated_below_k():
    docs = [document(id_) for id_ in ("a", "b", "c", "d")]
    result, = runner.evaluate(dataset(docs, query(
        relevant=["a", "d"],
        candidates=[("d", 0.51), ("b", 0.54), ("a", 0.56), ("c", 0.52)],
    )))
    assert_result(result, "q", ["a", "b", "c"], False, 0.5, 1)


def test_dense_scores_below_floor_produce_empty_result_with_a_judged_miss():
    result, = runner.evaluate(dataset(
        [document("a")], query(relevant=["a"], candidates=[("a", 0.40)]),
    ))
    assert_result(result, "q", [], False, 0, 0)


def test_empty_pool_without_judgments_produces_no_metrics():
    result, = runner.evaluate(dataset([], query()))
    assert_result(result, "q", [], False, None, None)


def test_strong_ranking_applies_source_cap_before_k_and_scores_final_output():
    docs = [document(id_, source_id="one-source") for id_ in ("a", "b", "c")]
    docs += [document("d"), document("e"), document("f")]
    result, = runner.evaluate(dataset(docs, query(
        relevant=["c", "d", "f"], candidates=[
            ("f", 0.65), ("e", 0.70), ("d", 0.75), ("c", 0.80), ("b", 0.85), ("a", 0.90),
        ],
    )))
    assert_result(result, "q", ["a", "b", "d", "e"], True, 1 / 3, 1 / 3)


@pytest.mark.parametrize("overrides", [
    pytest.param({"relevant": ["missing"]}, id="relevant"),
    pytest.param({"candidates": [("missing", 0.9)]}, id="dense"),
    pytest.param({"lexical": ["missing"]}, id="lexical"),
])
def test_unknown_document_id_is_a_labeling_error(overrides):
    with pytest.raises(ValueError):
        runner.evaluate(dataset([document("ok")], query(**overrides)))


def test_duplicate_document_id_is_a_labeling_error():
    with pytest.raises(ValueError):
        runner.evaluate(dataset([document("d"), document("d", version=2)], query()))


def test_duplicate_query_id_is_a_labeling_error():
    with pytest.raises(ValueError):
        runner.evaluate(dataset([document("d")], query("same"), query("same")))


@pytest.mark.parametrize("doc_fields,query_fields", [
    pytest.param({"active": False}, {}, id="inactive"),
    pytest.param({"pack": "beta"}, {}, id="out-of-scope-pack"),
    pytest.param({"kind": "l1", "pack": "beta"}, {"packs": ["alpha", "beta"]},
                 id="l1-in-second-pack"),
    pytest.param({"kind": "claim", "origin": "human"}, {}, id="private-claim"),
])
def test_relevant_document_must_be_visible_even_when_not_a_candidate(doc_fields, query_fields):
    with pytest.raises(ValueError):
        runner.evaluate(dataset([document("d", **doc_fields)], query(relevant=["d"], **query_fields)))


@pytest.mark.parametrize("section,field", [
    *(("dataset", key) for key in ("schema", "k", "documents", "queries")),
    *(("document", key) for key in ("id", "source_id", "version", "active", "kind", "pack", "text", "origin")),
    *(("query", key) for key in ("id", "group", "query", "packs", "share_personal", "relevant", "candidates", "lexical")),
    ("candidate", "id"), ("candidate", "score"),
])
def test_all_schema_fields_are_required(section, field):
    data = dataset([document("d")], query(relevant=["d"], candidates=[("d", 0.9)]))
    sections = {
        "dataset": data, "document": data["documents"][0], "query": data["queries"][0],
        "candidate": data["queries"][0]["candidates"][0],
    }
    del sections[section][field]
    with pytest.raises(ValueError):
        runner.evaluate(data)
