"""Запросы чтения Neo4j (search / fetch / neighbors) — общие для worker-neo4j
(путь через Kafka) и MCP (чтение без Kafka, T3.3). Драйвер передаётся
параметром: у каждого процесса свой.
"""

# Поиск узла по id без лейбла — полный скан графа на каждый вызов. Индексы по id
# есть на каждом лейбле ядра, поэтому ищем объединением индексных seek'ов.
_CORE_LABELS = ("Entity", "Claim", "Chunk", "Source")


def _node_by_id(var: str, id_expr: str, imports: str) -> str:
    """CALL-подзапрос, находящий узел по id через индекс своего лейбла.
    imports — переменные внешнего запроса, нужные внутри (Cypher 5: WITH-импорт)."""
    head = f"WITH {imports} " if imports else ""
    branches = " UNION ".join(
        f"{head}MATCH ({var}:{label} {{id: {id_expr}}}) RETURN {var}" for label in _CORE_LABELS
    )
    return f"CALL {{ {branches} }}"


_SEARCH_ENTITIES = """
CALL db.index.vector.queryNodes('entity_vec', $k, $qvec) YIELD node, score
WHERE ($packs_empty OR node.pack IN $packs) AND ($kinds_empty OR node.kind IN $kinds)
RETURN node.id AS id, 'entity' AS kind, node.name + ' [' + node.kind + ']' AS title, score AS score,
       left(coalesce(node.summary, ''), 200) AS snippet, node.id AS source_id, null AS origin
ORDER BY score DESC LIMIT $limit
"""

_SEARCH_CLAIMS = """
CALL db.index.vector.queryNodes('claim_vec', $k, $qvec) YIELD node, score
RETURN node.id AS id, 'claim' AS kind, left(node.text, 60) AS title, score AS score,
       left(node.text, 200) AS snippet, node.id AS source_id, coalesce(node.origin, '') AS origin
ORDER BY score DESC LIMIT $limit
"""

_FETCH = """
UNWIND $ids AS id
CALL { WITH id MATCH (n:Entity {id: id}) RETURN n UNION WITH id MATCH (n:Claim {id: id}) RETURN n }
RETURN n.id AS id, coalesce(n.name, left(n.text, 60)) AS title,
       null AS source_uri, coalesce(n.summary, n.text, '') AS text,
       CASE WHEN n:Claim THEN coalesce(n.origin, '') END AS origin
"""

# origin только у Claim (у остальных null) — MCP по нему скрывает мысли
# человека от агентов без share_personal (план llm-fallback, MCP-3).
_ORIGIN_EXPR = "CASE WHEN %(m)s:Claim THEN coalesce(%(m)s.origin, '') END"

# Короткая подпись узла для выдачи рёбер: агенту не нужен второй вызов,
# чтобы понять, что на том конце.
_LABEL_EXPR = """coalesce(%(m)s.name, %(m)s.title,
         CASE WHEN %(m)s:Chunk THEN '§' + toString(%(m)s.index) + ' ' + left(%(m)s.text_preview, 70) END,
         left(%(m)s.text, 80), '')"""
_KIND_EXPR = """CASE WHEN %(m)s:Entity THEN %(m)s.kind WHEN %(m)s:Chunk THEN 'chunk'
         WHEN %(m)s:Claim THEN 'claim' ELSE 'source' END"""

# depth=1: рёбра вокруг узла глазами центра (dir/id/kind/name второго конца).
# Не больше $per_rel на тип связи, сначала самые весомые: у популярной сущности
# сотни MENTIONS, и без лимита обход съел бы больше токенов, чем сэкономил.
_NEIGHBORS_1 = """
""" + _node_by_id("n", "$id", "") + """
MATCH (n)-[r]-(m)
WHERE size($rels) = 0 OR type(r) IN $rels
WITH n, r, m ORDER BY coalesce(r.w, 0.0) DESC, id(m)
WITH type(r) AS rel, count(*) AS total, collect({r: r, m: m, out: startNode(r) = n})[..$per_rel] AS xs
UNWIND xs AS x
WITH rel, total, x.r AS r, x.m AS m, x.out AS out
RETURN rel, CASE WHEN out THEN 'out' ELSE 'in' END AS dir, m.id AS id,
       """ + _KIND_EXPR % {"m": "m"} + """ AS kind,
       """ + _LABEL_EXPR % {"m": "m"} + """ AS name,
       r.w AS w, total, """ + _ORIGIN_EXPR % {"m": "m"} + """ AS origin
LIMIT $limit
"""

_NEIGHBORS_2 = """
""" + _node_by_id("n", "$id", "") + """
MATCH p = (n)-[*1..2]-(m)
UNWIND relationships(p) AS r
WITH DISTINCT r
WHERE size($rels) = 0 OR type(r) IN $rels
WITH r, startNode(r) AS a, endNode(r) AS b
RETURN a.id AS `from`, """ + _LABEL_EXPR % {"m": "a"} + """ AS from_name,
       type(r) AS rel, b.id AS `to`, """ + _LABEL_EXPR % {"m": "b"} + """ AS name,
       """ + _ORIGIN_EXPR % {"m": "a"} + """ AS from_origin, """ + _ORIGIN_EXPR % {"m": "b"} + """ AS origin
LIMIT $limit
"""


# Граф в поиске (аудит A7): у трёх лучших сущностей — до двух чанков, где о
# ней написано больше всего (вес MENTIONS), без шума (T2.2). Агент получает
# доказательство тем же вызовом: kb_fetch по related без повторного поиска.
RELATED_TOP_ENTITIES = 3
RELATED_PER_ENTITY = 2
_RELATED = """
UNWIND $ids AS id
MATCH (e:Entity {id: id})<-[r:MENTIONS]-(c:Chunk)
WHERE coalesce(c.quality, 'ok') = 'ok'
WITH id, c, r ORDER BY coalesce(r.w, 0.0) DESC, c.index
RETURN id, collect(c.id)[..$per] AS related
"""


def _attach_related(session, entity_rows: list[dict]) -> None:
    top = sorted(entity_rows, key=lambda r: r["score"], reverse=True)[:RELATED_TOP_ENTITIES]
    if not top:
        return
    rel = {r["id"]: r["related"] for r in session.run(
        _RELATED, ids=[t["id"] for t in top], per=RELATED_PER_ENTITY).data()}
    for t in top:
        if rel.get(t["id"]):
            t["related"] = rel[t["id"]]


def handle_query(driver, ev: dict) -> list[dict]:
    op = ev["op"]
    limit = min(int(ev.get("limit", 8)), 8)

    with driver.session() as session:
        if op == "search":
            qvec = ev["query_embedding"]
            packs = ev.get("packs") or []
            kinds = (ev.get("filters") or {}).get("kind") or []
            want_entities = (not kinds) or any(k != "claim" for k in kinds)
            want_claims = (not kinds) or ("claim" in kinds)
            items = []
            if want_entities:
                rows = session.run(
                    _SEARCH_ENTITIES, qvec=qvec, k=max(limit * 3, limit),
                    packs=packs, packs_empty=(len(packs) == 0),
                    kinds=[k for k in kinds if k != "claim"], kinds_empty=(len(kinds) == 0),
                    limit=limit,
                ).data()
                _attach_related(session, rows)
                items.extend(rows)
            if want_claims:
                rows = session.run(_SEARCH_CLAIMS, qvec=qvec, k=max(limit * 3, limit), limit=limit).data()
                items.extend(rows)
            # Сущности и утверждения отдаются отдельными списками без общей
            # сортировки: сырые cosine у них несравнимы (короткий summary даёт
            # завышенную близость), ранги сводит оркестратор (RRF).
            return items

        if op == "fetch":
            ids = ev.get("ids") or []
            rows = session.run(_FETCH, ids=ids).data()
            return rows

        if op == "neighbors":
            depth = min(int(ev.get("depth", 1)), 2)
            rels = ev.get("rels") or []
            limit_n = min(int(ev.get("limit", 60)), 200)
            if depth == 1:
                per_rel = min(int(ev.get("per_rel", 12)), 50)
                return session.run(_NEIGHBORS_1, id=ev["id"], rels=rels, per_rel=per_rel, limit=limit_n).data()
            return session.run(_NEIGHBORS_2, id=ev["id"], rels=rels, limit=limit_n).data()

        raise ValueError(f"неизвестный op: {op}")
