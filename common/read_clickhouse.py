"""Запросы чтения ClickHouse (dense-поиск + лексический усилитель, fetch) —
общие для worker-clickhouse (путь через Kafka) и MCP (чтение без Kafka, T3.3).
Клиент передаётся параметром: у каждого процесса свой, без автосессии.
"""
import math
import re
import threading
import time

from common.lexical import tokenize

_SEARCH_SQL = """
SELECT chunk_id AS id, 'chunk' AS kind, title AS title,
       1 - cosineDistance(embedding, {q:Array(Float32)}) AS score,
       -- substring режет по байтам: на кириллице попадает в середину символа,
       -- невалидный UTF-8 уходит клиенту байтами и доезжает до агента hex-строкой.
       substringUTF8(text, 1, 200) AS snippet, source_id AS source_id
FROM graphrag.chunks FINAL
WHERE (length({packs:Array(String)}) = 0 OR pack IN {packs:Array(String)})
  AND quality = 'ok'
ORDER BY score DESC
LIMIT {limit:UInt32}
"""

# Лексика (аудит A8) — не отдельный поиск, а перевзвешивание кандидатов dense
# по точным словам запроса. Проверено на bench v2 (2026-09-27): самостоятельная
# лексическая выдача ухудшала поиск — страницы предметного указателя содержат
# все термины книги и вытесняли определения из квоты «≤2 чанка на источник».
# В роли усилителя dense: точные термины hit@3 5/5, исходные hit@3 7→9/11.
# Побочно — дёшево: полный проход только для df (с кэшем), покрытие — по ≤16 id.
_LEX_DF_SQL = """
SELECT count() AS n,
       sumForEach(arrayMap(t -> toUInt64(positionCaseInsensitiveUTF8(text, t) > 0), {toks:Array(String)})) AS df
FROM graphrag.chunks FINAL
WHERE (length({packs:Array(String)}) = 0 OR pack IN {packs:Array(String)})
  AND quality = 'ok'
"""

_LEX_SCORE_SQL = """
SELECT chunk_id AS id, 'chunk' AS kind, title AS title,
       arraySum(arrayMap((t, w) -> w * (positionCaseInsensitiveUTF8(text, t) > 0),
                         {toks:Array(String)}, {idf:Array(Float64)})) / {idf_sum:Float64} AS score,
       arrayAll(t -> positionCaseInsensitiveUTF8(text, t) > 0, {toks:Array(String)}) AS all_hit,
       substringUTF8(text, 1, 200) AS snippet, source_id AS source_id
FROM graphrag.chunks FINAL
WHERE chunk_id IN {ids:Array(String)}
"""
LEX_MIN_COVERAGE = 0.5
# Точное совпадение — сильный сигнал, только если каждое слово редкое:
# частые слова находятся в случайных чанках на любой теме.
LEX_STRONG_MAX_DF = 0.05
# Страница предметного указателя: «термин, 102, 104–105, 231». До флагов
# качества (T2.2) отсекаем её здесь, иначе она «покрывает» любой запрос.
_INDEX_PAGE = re.compile(r"(,\s*\d{2,3}[f–-]?\s*){3,}")
_DF_MAX = 4096
_DF_TTL_S = 600
_df_cache: dict[tuple, tuple[float, int, int]] = {}
_df_lock = threading.Lock()


def _doc_freqs(client, toks: list[str], packs: list[str]) -> tuple[int, list[int]]:
    now = time.monotonic()
    key_packs = tuple(sorted(packs))
    with _df_lock:
        cached = [_df_cache.get((t, key_packs)) for t in toks]
    if all(c and now - c[0] < _DF_TTL_S for c in cached):
        return cached[0][1], [c[2] for c in cached]
    row = client.query(_LEX_DF_SQL, parameters={"toks": toks, "packs": packs}).result_rows[0]
    n, df = row[0], list(row[1])
    with _df_lock:
        for t, d in zip(toks, df):
            _df_cache[(t, key_packs)] = (now, n, d)
            if len(_df_cache) > _DF_MAX:
                del _df_cache[next(iter(_df_cache))]
    return n, df


def lexical_rescore(client, query_text: str, packs: list[str], candidate_ids: list[str]) -> list[dict]:
    toks = tokenize(query_text or "")
    if not toks or not candidate_ids:
        return []
    n, df = _doc_freqs(client, toks, packs)
    if not n:
        return []
    # Токены, которых нет ни в одном чанке, остаются в знаменателе: запрос
    # «kubernetes ingress» не должен покрываться одним случайным «ingress».
    idf = [math.log((n + 1) / (d + 1)) + 1 for d in df]
    rare = all(d / n <= LEX_STRONG_MAX_DF for d in df)
    res = client.query(_LEX_SCORE_SQL, parameters={
        "toks": toks, "idf": idf, "idf_sum": sum(idf), "ids": candidate_ids})
    out = []
    for r in res.result_rows:
        item = dict(zip(res.column_names, r))
        if item["score"] < LEX_MIN_COVERAGE or _INDEX_PAGE.search(item["snippet"] or ""):
            continue
        item["group"] = "lex"
        item["lex_strong"] = bool(item.pop("all_hit")) and rare
        out.append(item)
    return out


_FETCH_SQL = """
SELECT chunk_id AS id, title AS title, source_uri AS source_uri, text AS text
FROM graphrag.chunks FINAL
WHERE chunk_id IN {ids:Array(String)}
"""


def handle_query(client, ev: dict) -> list[dict]:
    op = ev["op"]
    # Для поиска берём пул шире выдачи: оркестратор оставляет ≤2 чанка на источник,
    # и с пулом ровно в 8 после дедупа чанков в выдаче почти не остаётся.
    limit = min(int(ev.get("limit", 8)) * 2, 16)

    if op == "search":
        kinds = (ev.get("filters") or {}).get("kind") or []
        if kinds and "chunk" not in kinds:
            return []
        packs = ev.get("packs") or []
        result = client.query(_SEARCH_SQL, parameters={"q": ev["query_embedding"], "packs": packs, "limit": limit})
        items = [dict(zip(result.column_names, row)) for row in result.result_rows]
        return items + lexical_rescore(client, ev.get("query_text", ""), packs, [it["id"] for it in items])

    if op == "fetch":
        ids = ev.get("ids") or []
        if not ids:
            return []
        result = client.query(_FETCH_SQL, parameters={"ids": ids})
        return [dict(zip(result.column_names, row)) for row in result.result_rows]

    return []
