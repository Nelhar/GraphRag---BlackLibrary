"""Именованные чтения лаборатории OBS-04 (ADR-09), не штатный вход.

Роль задаёт доверенный вызывающий код. Порт не удостоверяет личность и не
изолирует процесс или учётную запись БД.
"""

from math import isfinite

from common import read_clickhouse, read_neo4j

_FIELDS = {
    "mcp": {
        "fetch": ("backend", "ids"),
        "search": ("backend", "query_embedding", "query_text", "packs", "limit", "filters"),
        "neighbors": ("backend", "id", "depth", "rels", "limit"),
        "stats": (),
        "node_kind": ("node_id",),
        "preview_node_deletion": ("node_id", "label"),
        "preview_source_deletion": ("source_id",),
        "existing_chunk_ids": ("ids",),
        "existing_entity_claim_ids": ("ids",),
    },
    "enrich": {
        "target_snapshot": (),
        "chunk_neighbors": ("source_id", "indices"),
    },
}
_MAX_NEO4J_INT = (1 << 63) - 1
_MAX_FETCH_IDS = 5

# Лимит сущностей применяется до сбора упоминаний. Группировка по узлу,
# а не по его свойствам, сохраняет одну строку на каждую выбранную сущность.
_SNAPSHOT_QUERIES = (
    ("entities", """
MATCH (e:Entity)
WITH e LIMIT $probe_limit
OPTIONAL MATCH (src:Source)-[:MENTIONS]->(e)
WITH e, collect(src.id) AS sources
RETURN e.id AS id, e.name AS name, e.pack AS pack, e.kind AS kind,
       e.aliases AS aliases, e.summary AS summary, sources
"""),
    ("entity_edges", """
MATCH (a:Entity)-[r]->(b:Entity)
WHERE NOT type(r) IN ['MENTIONS', 'NEXT', 'ABOUT', 'SUPPORTED_BY', 'SIMILAR_TO']
RETURN a.id AS `from`, type(r) AS rel, b.id AS `to`
LIMIT $probe_limit
"""),
    ("sources", """
MATCH (s:Source) RETURN s.id AS id, s.title AS title
LIMIT $probe_limit
"""),
)
_CHUNK_NEIGHBORS = """
MATCH (c:Chunk {source_id: $source_id}) WHERE c.index IN $indices
RETURN c.index AS i, c.id AS id
"""


def _fields(value, expected: tuple[str, ...]) -> dict:
    if type(value) is not dict:
        raise ValueError("Аргументы чтения должны быть словарём")
    fields = value.copy()
    if any(type(key) is not str for key in fields) or fields.keys() != set(expected):
        raise ValueError("Неверный набор полей аргументов чтения")
    return fields


def _text(value, field: str) -> str:
    if type(value) is not str or not value.strip():
        raise ValueError(f"{field}: нужна непустая строка")
    value.encode("utf-8")  # Отклонить некодируемую строку до обращения к драйверу.
    return value


def _integer(value, field: str, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{field}: нужно целое число от {low} до {high}")
    return value


def _strings(value, field: str, *, low: int = 0, high: int | None = None) -> list[str]:
    if type(value) is not list or len(value) < low or (high is not None and len(value) > high):
        raise ValueError(f"{field}: неверный тип или размер списка")
    return [_text(item, field) for item in value]


def _embedding(value, dimension: int) -> list[float]:
    if type(value) is not list or len(value) != dimension:
        raise ValueError("query_embedding: неверный тип или размер вектора")
    vector = []
    for component in value:
        if type(component) not in (int, float):
            raise ValueError("query_embedding: нужны конечные числа")
        try:
            number = float(component)
        except OverflowError as exc:
            raise ValueError("query_embedding: число вне диапазона float") from exc
        if not isfinite(number):
            raise ValueError("query_embedding: нужны конечные числа")
        vector.append(number)
    return vector


def validate_fetch_ids(ids) -> list[str]:
    # Ограниченный снимок: копируем до первого лишнего элемента, не скрывая его.
    if type(ids) is list:
        ids = ids[:_MAX_FETCH_IDS + 1]
    return _strings(ids, "ids", low=1, high=_MAX_FETCH_IDS)


def validate_mcp_query(op: str, args: dict, *, dimension: int) -> dict:
    """Проверить именованный запрос, не открывая драйвер и не вызывая handler."""
    if type(op) is not str or op not in ("fetch", "search", "neighbors"):
        raise ValueError("Недопустимая операция запроса")
    fields = _fields(args, _FIELDS["mcp"][op])
    backend = _text(fields["backend"], "backend")
    if backend != "neo4j" and (backend != "clickhouse" or op == "neighbors"):
        raise ValueError("Недопустимый backend для этой операции")
    if op == "fetch":
        fields["ids"] = validate_fetch_ids(fields["ids"])
    elif op == "search":
        filters = _fields(fields["filters"], ("kind", "lang"))
        if filters["lang"] is not None:
            raise ValueError("filters.lang: ожидается None")
        filters["kind"] = _strings(filters["kind"], "filters.kind")
        fields["filters"] = filters
        fields["query_embedding"] = _embedding(fields["query_embedding"], dimension)
        _text(fields["query_text"], "query_text")
        fields["packs"] = _strings(fields["packs"], "packs")
        _integer(fields["limit"], "limit", 1, 8)
    else:  # neighbors
        _text(fields["id"], "id")
        _integer(fields["depth"], "depth", 1, 2)
        _integer(fields["limit"], "limit", 1, 60)
        fields["rels"] = _strings(fields["rels"], "rels")
    return fields


class ReadPort:
    def __init__(self, db, *, dimension: int, snapshot_limit: int = 10_000):
        self._dimension = _integer(dimension, "dimension", 1, _MAX_NEO4J_INT)
        self._snapshot_limit = _integer(snapshot_limit, "snapshot_limit", 1, _MAX_NEO4J_INT - 1)
        self._db = db

    def call(self, role: str, op: str, args: dict):
        if type(role) is not str or type(op) is not str or role not in _FIELDS or op not in _FIELDS[role]:
            raise PermissionError("Роли не разрешена эта операция чтения")
        if op in ("fetch", "search", "neighbors"):
            fields = validate_mcp_query(op, args, dimension=self._dimension)
            backend = fields.pop("backend")
            event = {"op": op, **fields}
            if backend == "neo4j":
                return read_neo4j.handle_query(self._db.neo4j, event)
            return read_clickhouse.handle_query(self._db.ch, event)
        fields = _fields(args, _FIELDS[role][op])

        match op:
            case "stats":
                return self._db.stats()
            case "node_kind":
                node_id = _text(fields["node_id"], "node_id")
                return self._db.node_kind(node_id)
            case "preview_node_deletion":
                node_id = _text(fields["node_id"], "node_id")
                label = _text(fields["label"], "label")
                if label not in ("Entity", "Claim"):
                    raise ValueError("label: ожидается Entity или Claim")
                return self._db.preview_node_deletion(node_id, label)
            case "preview_source_deletion":
                source_id = _text(fields["source_id"], "source_id")
                return self._db.preview_source_deletion(source_id)
            case "existing_chunk_ids" | "existing_entity_claim_ids":
                ids = _strings(fields["ids"], "ids", high=1024)
                if op == "existing_chunk_ids":
                    return self._db.existing_chunk_ids(ids)
                return self._db.existing_entity_claim_ids(ids)
            case "target_snapshot":
                return self._target_snapshot()
            case "chunk_neighbors":
                return self._chunk_neighbors(fields)

    def _target_snapshot(self) -> dict[str, list[dict]]:
        snapshot = {}
        with self._db.neo4j.session() as session:
            for key, query in _SNAPSHOT_QUERIES:
                rows = session.run(query, probe_limit=self._snapshot_limit + 1).data()
                if len(rows) > self._snapshot_limit:
                    raise RuntimeError(f"Превышен лимит снимка: {key}")
                snapshot[key] = rows
        return snapshot

    def _chunk_neighbors(self, fields: dict) -> dict[int, str]:
        source_id = _text(fields["source_id"], "source_id")
        raw = fields["indices"]
        if type(raw) is not list or not 1 <= len(raw) <= 2:
            raise ValueError("indices: нужны один или два индекса")
        indices = [_integer(i, "indices", 0, _MAX_NEO4J_INT) for i in raw]
        if len(set(indices)) != len(indices):
            raise ValueError("indices: индексы должны различаться")
        # Смотрим только за границами входной партии; индексы вне диапазона
        # Neo4j не могут соответствовать сохранённому чанку.
        neighbors = [i for i in (min(indices) - 1, max(indices) + 1) if 0 <= i <= _MAX_NEO4J_INT]
        with self._db.neo4j.session() as session:
            rows = session.run(_CHUNK_NEIGHBORS, source_id=source_id, indices=neighbors).data()
        return {row["i"]: row["id"] for row in rows}
