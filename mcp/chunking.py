"""Чанкинг документа. Порядок предпочтений при разрезе (README.md):
раздел (markdown-заголовок) → абзац → предложение → жёсткий лимит.
Код и таблицы не режутся — держатся целиком, даже длиннее лимита.

Точный токенизатор bge-m3 (XLM-R) тянет за собой transformers+torch — это
несколько ГБ веса в контейнере MCP при бюджете ~0.5 ГБ (README.md).
tiktoken — компромисс: не точный токенизатор модели, но на порядок ближе
к правде, чем оценка по символам, и весит мегабайты, а не гигабайты.
"""
import re

import tiktoken

_ENC = tiktoken.get_encoding("cl100k_base")

_FENCE_RE = re.compile(r"^```")
_HEADING_RE = re.compile(r"^#{1,6}\s+")
_SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?…])\s+(?=[A-ZА-ЯЁ0-9])")


def count_tokens(text: str) -> int:
    return len(_ENC.encode(text, disallowed_special=()))


def detect_lang(text: str) -> str:
    cyr = sum(1 for ch in text if "Ѐ" <= ch <= "ӿ")
    lat = sum(1 for ch in text if "a" <= ch.lower() <= "z")
    letters = cyr + lat
    if letters < 20:
        return "mixed"
    if cyr / letters > 0.6:
        return "ru"
    if lat / letters > 0.6:
        return "en"
    return "mixed"


def _split_blocks(text: str) -> list[str]:
    """Абзацы, с блоками кода (```...```) как неделимым целым."""
    lines = text.split("\n")
    blocks, buf, in_fence = [], [], False
    for line in lines:
        if _FENCE_RE.match(line.strip()):
            if in_fence:
                buf.append(line)
                blocks.append("\n".join(buf))
                buf = []
                in_fence = False
            else:
                if buf:
                    blocks.append("\n".join(buf))
                buf = [line]
                in_fence = True
            continue
        if in_fence:
            buf.append(line)
            continue
        if line.strip() == "":
            if buf:
                blocks.append("\n".join(buf))
                buf = []
        else:
            buf.append(line)
    if buf:
        blocks.append("\n".join(buf))
    return [b for b in blocks if b.strip()]


def _split_sentences(paragraph: str) -> list[str]:
    return [s for s in _SENTENCE_SPLIT_RE.split(paragraph) if s.strip()]


def chunk_document(text: str, target_tokens: int = 512, overlap_tokens: int = 64) -> list[str]:
    blocks = _split_blocks(text.strip())
    if not blocks:
        return []

    units: list[str] = []
    for block in blocks:
        if block.lstrip().startswith("```") or block.count("\n") > 0 and "|" in block.splitlines()[0]:
            units.append(block)  # код / похоже на таблицу — целиком
            continue
        tok = count_tokens(block)
        if tok <= target_tokens:
            units.append(block)
        else:
            units.extend(_split_sentences(block) or [block])

    chunks: list[str] = []
    current: list[str] = []
    current_tok = 0

    def flush():
        nonlocal current, current_tok
        if current:
            chunks.append("\n\n".join(current).strip())
        current, current_tok = [], 0

    for unit in units:
        u_tok = count_tokens(unit)
        is_heading = bool(_HEADING_RE.match(unit.strip()))
        if current and (current_tok + u_tok > target_tokens or is_heading):
            tail = current[-1] if current else ""
            flush()
            if overlap_tokens > 0 and tail and count_tokens(tail) <= overlap_tokens:
                current.append(tail)
                current_tok += count_tokens(tail)
        current.append(unit)
        current_tok += u_tok
    flush()

    return [c for c in chunks if c.strip()]
