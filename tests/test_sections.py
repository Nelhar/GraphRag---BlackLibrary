"""T2.4: раздел главы как контекст эмбеддинга."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
from common import sections as sec


def test_heading_kinds():
    assert sec.headings("## Правило зависимостей\nтекст") == ["Правило зависимостей"]
    assert sec.headings("4.10 SLA Inversion\nA service-level agreement") == ["4.10 SLA Inversion"]
    assert sec.headings("Глава 7. Сценарии и шаги") == ["Глава 7. Сценарии и шаги"]
    assert sec.headings("8. Принцип открытости/закрытости") == ["8. Принцип открытости/закрытости"]


def test_not_headings():
    assert sec.headings("4.10 SLA Inversion . . . . . . 102") == []          # строка оглавления
    assert sec.headings("94 Глaва 7") == []                                   # OCR: номер страницы
    assert sec.headings("3. Пользователь может пересортировать их согласно заданному критерию") == []


def test_carry_over_and_skip():
    texts = ["## Введение\nтекст", "продолжение", "4.1 Второй раздел\nтекст", "ещё"]
    assert sec.assign_sections(texts) == ["Введение", "Введение", "4.1 Второй раздел", "4.1 Второй раздел"]
    # заголовки из оглавления (skip) дальше не переносятся
    assert sec.assign_sections(["4.1 Из оглавления", "текст"], [True, False]) == ["4.1 Из оглавления", ""]


def test_single_level_ignored_when_source_has_chapters():
    texts = ["Глава 1. Введение", "3. Пользователь вводит", "текст"]
    assert sec.assign_sections(texts) == ["Глава 1. Введение"] * 3


def test_unreliable_source_gets_no_sections():
    texts = ["4. Observability"] + ["абзац"] * 30
    assert sec.assign_sections(texts) == [""] * 31


def test_embed_input():
    sys.path.insert(0, str(ROOT / "workers"))
    try:
        from test_batch_order import _load_worker
        mod = _load_worker("worker_clickhouse")
    finally:
        sys.path.remove(str(ROOT / "workers"))
    assert mod.embed_input({"title": "Книга", "section": "4.10 SLA Inversion", "text": "T"}) == \
        "Книга\n4.10 SLA Inversion\n\nT"
    assert mod.embed_input({"title": "", "section": "", "text": "T"}) == "T"


def test_page_before_chapter():
    assert sec.headings("123 Глава 3. События") == ["Глава 3. События"]
    assert sec.headings("456 Chapter 5. Storage") == ["Chapter 5. Storage"]
