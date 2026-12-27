"""T2.1: токенизатор лексической ветки и честный RRF (аудит A8)."""

from test_rank_and_trim import FLOOR, STRONG, chunk, orch

from common.lexical import tokenize


def test_tokenize_basic():
    assert tokenize("SLA Inversion") == ["sla", "inversion"]
    assert tokenize("ISO 15288 жизненный цикл") == ["iso", "15288", "жизненн", "цикл"]


def test_tokenize_stopwords_short_dupes():
    assert tokenize("где объясняется, почему ручной SQL опаснее ORM") == ["ручн", "sql", "опасн", "orm"]
    assert tokenize("отказов отказов") == ["отказ"]
    assert tokenize("a к и") == []


def lex(i, cov, strong=False, src=None):
    return {"id": f"c{i}", "kind": "chunk", "title": f"t{i}", "score": cov, "snippet": "x",
            "source_id": src or f"s{i}", "group": "lex", "lex_strong": strong}


def test_rrf_sums_across_groups():
    # c2 второй по dense, но есть и в лексике → обгоняет c1, найденный только dense
    dense = [chunk(1, STRONG + 0.05, "s1"), chunk(2, STRONG + 0.04, "s2"), chunk(3, STRONG + 0.03, "s3")]
    out, _ = orch.rank_and_trim(dense + [lex(2, 1.0)], 8, 200, 4000)
    assert [o["id"] for o in out][:2] == ["c2", "c1"]
    # наружу показан dense-score, а не покрытие лексики
    assert out[0]["score"] == round(STRONG + 0.04, 3)


def test_lex_does_not_introduce_new_candidates():
    out, _ = orch.rank_and_trim([chunk(1, STRONG + 0.05, "s1"), lex(9, 0.8)], 8, 200, 4000)
    assert [o["id"] for o in out] == ["c1"]


def test_lex_strong_flag_governs_strong():
    weak_dense = [chunk(9, FLOOR + 0.001, "s1")]
    assert orch.rank_and_trim(weak_dense + [lex(9, 1.0, strong=False)], 8, 200, 4000)[1] is False
    assert orch.rank_and_trim(weak_dense + [lex(9, 1.0, strong=True)], 8, 200, 4000)[1] is True


def test_lex_below_floor_adds_nothing():
    base, _ = orch.rank_and_trim([chunk(1, STRONG + 0.05, "s1"), chunk(2, STRONG + 0.04, "s2")], 8, 200, 4000)
    out, _ = orch.rank_and_trim([chunk(1, STRONG + 0.05, "s1"), chunk(2, STRONG + 0.04, "s2"), lex(2, 0.4)], 8, 200, 4000)
    assert [o["id"] for o in out] == [o["id"] for o in base]


def ent(i, score, related=None):
    it = {"id": f"e{i}", "kind": "entity", "title": f"E{i}", "score": score, "snippet": "s", "source_id": f"e{i}"}
    if related:
        it["related"] = related
    return it


def test_graph_related_boosts_candidate_and_is_exposed():
    base = [chunk(1, STRONG + 0.05, "s1"), chunk(2, STRONG + 0.04, "s2"), chunk(3, STRONG + 0.03, "s3")]
    out, _ = orch.rank_and_trim(base + [ent(1, 0.9, related=["c3"])], 8, 200, 4000)
    ids = [o["id"] for o in out]
    assert ids.index("c3") < ids.index("c2")          # доказательство сущности поднялось
    e = next(o for o in out if o["id"] == "e1")
    assert e["related"] == ["c3"]                     # и отдано наружу


def test_graph_related_not_a_new_candidate():
    out, _ = orch.rank_and_trim([chunk(1, STRONG + 0.05, "s1"), ent(1, 0.9, related=["c99"])], 8, 200, 4000)
    assert "c99" not in [o["id"] for o in out]
