"""Инвариант 4: id считаются детерминированно и ровно одной реализацией
(common/ids.py, T3.1), совпадающей с id, уже лежащими в базе."""
import importlib.util
import json
import re
from pathlib import Path

import pytest

from common.ids import make_id, normalize

ROOT = Path(__file__).resolve().parent.parent


def test_single_definition():
    defs = [str(p.relative_to(ROOT)) for d in ("common", "mcp", "workers", "scripts") for p in (ROOT / d).rglob("*.py")
            if not any(x in p.parts for x in (".venv", ".claude", "graphrag-local", "tests"))
            and re.search(r"^def (make_id|normalize)\(", p.read_text(encoding="utf-8"), re.M)]
    assert defs == [str(Path("common/ids.py"))], defs


def test_inject_uses_common():
    spec = importlib.util.spec_from_file_location("inject_script", ROOT / "scripts/inject.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.make_id is make_id and mod.normalize is normalize


@pytest.mark.parametrize("name,expected", [
    ("Transactional Outbox", "transactional outbox"),
    ("  transactional   OUTBOX. ", "transactional outbox"),
    ("—Saga—", "saga"),
])
def test_normalize(name, expected):
    assert normalize(name) == expected


def test_golden_chunk_matches_stored_id():
    g = json.loads((ROOT / "tests/fixtures/golden_chunk.json").read_text(encoding="utf-8"))
    assert make_id(g["source_id"], str(g["chunk_index"]), g["text"]) == g["chunk_id"]
