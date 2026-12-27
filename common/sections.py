"""Раздел (заголовок главы) для чанка — контекст в эмбеддинге (T2.4, аудит A9).

Чанк «Кроме того, это правило нарушается, если…» без заголовка главы почти
не находится: эмбеддер не знает, о каком правиле речь. В эмбеддер подаётся
`title\nsection\n\ntext`, а сам текст и chunk_id не меняются.

Заголовки: markdown `#`, «Глава/Chapter/Часть/Part N …», нумерованные
«4.10 SLA Inversion». Раздел переносится на следующие чанки источника,
пока не встретится новый. Строки оглавлений (с отточием) не заголовки.
"""
import re

_MD = re.compile(r"^#{1,6}\s+(.{2,80})$")
_CHAPTER = re.compile(r"^((?:Глава|ГЛАВА|Chapter|CHAPTER|Часть|Part|PART)\s+\d+[.:]?(?:\s+\S.{0,70})?)$")
_NUMBERED = re.compile(r"^(\d{1,2}(?:\.\d{1,2}){0,3}\.?\s+[A-ZА-ЯЁ][^.!?]{2,70})$")
_LEADER = re.compile(r"(?:\.\s?){4,}|…")
_PAGE_BEFORE_CHAPTER = re.compile(r"^\d{1,4}\s+(?=(?:Глава|ГЛАВА|Chapter|CHAPTER|Часть|Part|PART)\b)")
MAX_LEN = 80
# «8. Принцип открытости» — заголовок, «3. Пользователь может пересортировать их…»
# — шаг сценария (Коберн): одноуровневым номерам верим только на коротких строках.
SINGLE_LEVEL_MAX_WORDS = 6
MULTI_LEVEL_MAX_WORDS = 10
# Источник, давший меньше трёх разных разделов на много чанков, почти наверняка
# поймал пункт списка («4. Observability» на полкниги) — неверный контекст хуже никакого.
MIN_DISTINCT = 3
MIN_CHUNKS_FOR_CHECK = 20


def _headings(text: str) -> list[tuple[str, str]]:
    """[(вид, заголовок)], вид: md | chapter | multi (4.10 …) | single (8. …)."""
    out = []
    for raw in (text or "").splitlines():
        line = _PAGE_BEFORE_CHAPTER.sub("", " ".join(raw.split()))
        if not line or len(line) > MAX_LEN or _LEADER.search(line):
            continue
        if m := _MD.match(line):
            out.append(("md", m.group(1).strip()))
        elif m := _CHAPTER.match(line):
            out.append(("chapter", m.group(1).strip()))
        elif m := _NUMBERED.match(line):
            num, words = line.split()[0], len(line.split()) - 1
            if num.rstrip(".").count(".") > 0:
                if words <= MULTI_LEVEL_MAX_WORDS:
                    out.append(("multi", m.group(1).strip()))
            # «94 Глaва 7» (OCR, латиница внутри слова) — номер страницы, не заголовок:
            # одноуровневый номер без точки не принимаем.
            elif num.endswith(".") and words <= SINGLE_LEVEL_MAX_WORDS:
                out.append(("single", m.group(1).strip()))
    return out


def headings(text: str) -> list[str]:
    return [h for _, h in _headings(text)]


def assign_sections(texts: list[str], skip: list[bool] | None = None) -> list[str]:
    """Раздел для каждого чанка источника (в порядке chunk_index).
    skip[i] — чанк-шум (оглавление и т.п.): свой раздел получает, но
    заголовки из него дальше не переносятся."""
    parsed = [_headings(t) for t in texts]
    # Есть «Глава/Chapter» — структура задана ими; одноуровневые «N. Текст» в таком
    # источнике — пункты списков и шаги сценариев (Коберн), а не заголовки.
    has_chapters = any(kind == "chapter" for hs in parsed for kind, _ in hs)
    carry, out = "", []
    for i, text in enumerate(texts):
        hs = [h for kind, h in parsed[i] if not (has_chapters and kind == "single")]
        first_line = next((ln.strip() for ln in (text or "").splitlines() if ln.strip()), "")
        starts_with_heading = bool(hs) and " ".join(first_line.split()).endswith(hs[0])
        sec = hs[0] if starts_with_heading else (carry or (hs[0] if hs else ""))
        out.append(sec)
        if hs and not (skip and skip[i]):
            carry = hs[-1]
    if len(texts) >= MIN_CHUNKS_FOR_CHECK and len({x for x in out if x}) < MIN_DISTINCT:
        return [""] * len(texts)
    return out
