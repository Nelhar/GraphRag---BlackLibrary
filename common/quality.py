"""Флаг качества чанка (аудит A9). Шум не удаляется — помечается и не
участвует в поиске и обогащении графа.

Классы (по убыванию приоритета):
  tiny        — <100 символов, в поиске только шумит
  toc         — оглавление: строки с отточием до номера страницы
  index       — предметный указатель: «термин, 102, 104–105, 231»
  nav         — навигация сайта: много коротких строк, призывы «Sign up»
  boilerplate — лицензии, копирайты, дисклеймеры (≥2 разных юридических термина
                или однозначная фраза: одно «licensed»/«credit card» — это содержание)
  ok
Пороги подобраны на dry-run по корпусу 2026-09-27 (scripts/quality_dryrun.py).
"""
import re

_TOC = re.compile(r"(?:\.\s?){5,}\s*\d{1,4}\b")
_INDEX = re.compile(r",\s*\d{1,4}[fn]?(?:[–-]\d{1,4})?(?=[,\s]|$)")
_NAV_CTA = re.compile(r"\b(sign up|sign in|log in|get started|subscribe|cookie)\b", re.I)
_LEGAL = re.compile(r"copyright|licens|disclaimer|trademark|warrant|liabilit|patent", re.I)
_LEGAL_SURE = re.compile(r"all rights reserved|c\.f\.r\.|table of contents", re.I)

TINY_CHARS = 100
TOC_MIN = 2
INDEX_PER_KCHAR = 12
NAV_MIN_LINES = 12


def classify(text: str) -> str:
    t = (text or "").strip()
    if len(t) < TINY_CHARS:
        return "tiny"
    if len(_TOC.findall(t)) >= TOC_MIN:
        return "toc"
    if len(_INDEX.findall(t)) * 1000 / len(t) >= INDEX_PER_KCHAR:
        return "index"
    lines = [ln.strip() for ln in t.splitlines() if ln.strip()]
    if len(lines) >= NAV_MIN_LINES:
        short = sum(1 for ln in lines if len(ln) < 30) / len(lines)
        # Только с призывами к действию: подписи диаграмм и таблицы тоже
        # состоят из коротких строк, но это содержание.
        if short >= 0.7 and len(_NAV_CTA.findall(t)) >= 2:
            return "nav"
    if _LEGAL_SURE.search(t) or len({m.group(0).lower()[:5] for m in _LEGAL.finditer(t)}) >= 2:
        return "boilerplate"
    return "ok"
