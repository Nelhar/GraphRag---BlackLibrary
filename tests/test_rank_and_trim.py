"""rank_and_trim: пороги по группам, флаг strong, обрезка без strong,
≤2 чанка на источник, бюджет символов, дедуп по id (инвариант 6)."""
import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("orchestrator", ROOT / "mcp/orchestrator.py")
orch = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(orch)

FLOOR, STRONG = orch.FLOORS["chunk"], orch.STRONG["chunk"]


def chunk(i, score, src="s1", snippet="x"):
    return {"id": f"c{i}", "kind": "chunk", "title": f"t{i}", "score": score,
            "snippet": snippet, "source_id": src}


def run(items, limit=8, snip=200, budget=4000):
    return orch.rank_and_trim([dict(it) for it in items], limit, snip, budget)


def test_below_floor_dropped():
    out, _ = run([chunk(1, FLOOR - 0.01, "a"), chunk(2, STRONG + 0.01, "b")])
    assert [o["id"] for o in out] == ["c2"]


def test_strong_flag():
    assert run([chunk(1, STRONG + 0.01)])[1] is True
    assert run([chunk(1, FLOOR + 0.001)])[1] is False


def test_weak_match_truncated():
    items = [chunk(i, FLOOR + 0.001, f"s{i}") for i in range(8)]
    out, strong = run(items)
    assert not strong and len(out) == orch.WEAK_MATCH_MAX_ITEMS


def test_max_two_per_source():
    items = [chunk(i, STRONG + 0.01 - i * 0.001, "same") for i in range(5)]
    out, _ = run(items)
    assert len(out) == 2


def test_char_budget():
    items = [chunk(i, STRONG + 0.05, f"s{i}", snippet="я" * 200) for i in range(8)]
    out, _ = run(items, budget=700)
    total = sum(len(json.dumps(o, ensure_ascii=False)) for o in out)
    assert total <= 700 and len(out) < 8


def test_snippet_truncated():
    out, _ = run([chunk(1, STRONG + 0.01, snippet="z" * 500)], snip=200)
    assert len(out[0]["snippet"]) == 200


def test_dedup_by_id():
    it = chunk(1, STRONG + 0.01)
    out, _ = run([it, dict(it, source_id="other")])
    assert len(out) == 1


def test_limit_respected_and_max_eight():
    items = [chunk(i, STRONG + 0.01, f"s{i}") for i in range(20)]
    assert len(run(items, limit=8)[0]) == 8
    assert len(run(items, limit=5)[0]) == 5
