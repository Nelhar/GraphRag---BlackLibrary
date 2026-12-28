"""Прямые подключения для служебных проверок и чтения в режимах direct и auto.
Права задаются учётными записями БД. Административные скрипты также используют DB.
"""
import os

import clickhouse_connect
from clickhouse_connect import common as _ch_common

# Автосессия делает клиента непригодным для нескольких потоков: второй запрос
# в той же сессии падает с «session is locked» (аудит A14). Сессии нам не
# нужны (ни временных таблиц, ни SET), выключаем до создания клиента.
_ch_common.set_setting("autogenerate_session_id", False)
from neo4j import GraphDatabase


class DB:
    def __init__(self):
        self.neo4j = GraphDatabase.driver(
            os.environ["NEO4J_URI"],
            auth=(os.environ.get("NEO4J_USER", "neo4j"), os.environ["NEO4J_PASSWORD"]),
        )
        self.ch = clickhouse_connect.get_client(
            host=os.environ["CLICKHOUSE_HOST"],
            username=os.environ.get("CLICKHOUSE_USER", "graphrag"),
            password=os.environ["CLICKHOUSE_PASSWORD"],
            database="graphrag",
        )

    def node_kind(self, node_id: str) -> tuple[str, str] | None:
        """Возвращает (label, kind) для Entity ('Entity', row.kind) или ('Claim', 'claim')."""
        with self.neo4j.session() as s:
            # Без лейбла MATCH (n {id}) — полный скан графа; ищем через индексы лейблов.
            row = s.run(
                "CALL { MATCH (n:Entity {id: $id}) RETURN n UNION MATCH (n:Claim {id: $id}) RETURN n } "
                "RETURN labels(n)[0] AS label, coalesce(n.kind, 'claim') AS kind",
                id=node_id,
            ).single()
        return (row["label"], row["kind"]) if row else None

    def existing_entity_claim_ids(self, ids: list[str]) -> set[str]:
        if not ids:
            return set()
        with self.neo4j.session() as s:
            rows = s.run(
                "UNWIND $ids AS id CALL { WITH id MATCH (n:Entity {id: id}) RETURN n "
                "UNION WITH id MATCH (n:Claim {id: id}) RETURN n } RETURN n.id AS id", ids=ids
            ).data()
        return {r["id"] for r in rows}

    def preview_node_deletion(self, node_id: str, label: str) -> dict:
        """Ищет только узел с запрошенной меткой, без других меток."""
        queries = {
            "Entity": "MATCH (n:Entity {id: $id}) WHERE labels(n) = ['Entity'] RETURN n.id AS id LIMIT 1",
            "Claim": "MATCH (n:Claim {id: $id}) WHERE labels(n) = ['Claim'] RETURN n.id AS id LIMIT 1",
        }
        query = queries[label]
        with self.neo4j.session() as s:
            row = s.run(query, id=node_id).single()
        return {"found": row is not None, "id": node_id, "label": label}

    def existing_chunk_ids(self, ids: list[str]) -> set[str]:
        if not ids:
            return set()
        result = self.ch.query(
            "SELECT DISTINCT chunk_id FROM graphrag.chunks FINAL WHERE chunk_id IN {ids:Array(String)}",
            parameters={"ids": ids},
        )
        return {row[0] for row in result.result_rows}

    def stats(self) -> dict:
        with self.neo4j.session() as s:
            # OPTIONAL MATCH обязателен: обычный MATCH после WITH делает inner join —
            # если хотя бы один лейбл пуст (например, ни одного Claim ещё нет),
            # весь конвейер возвращает 0 строк, и .single() даёт None вместо нулей.
            row = s.run(
                "OPTIONAL MATCH (s:Source) WITH count(DISTINCT s) AS sources "
                "OPTIONAL MATCH (e:Entity) WITH sources, count(DISTINCT e) AS entities "
                "OPTIONAL MATCH (c:Claim) RETURN sources, entities, count(DISTINCT c) AS claims"
            ).single()
        sources, entities, claims = (row["sources"], row["entities"], row["claims"]) if row else (0, 0, 0)
        chunks_row = self.ch.query("SELECT count() FROM graphrag.chunks FINAL").result_rows
        chunks = chunks_row[0][0] if chunks_row else 0
        return {"sources": sources, "chunks": chunks, "entities": entities, "claims": claims}

    def preview_source_deletion(self, source_id: str) -> dict:
        with self.neo4j.session() as s:
            row = s.run(
                "MATCH (s:Source {id: $id}) "
                "WHERE NOT (s:Entity AND s:Claim) "
                "OPTIONAL MATCH (s)-[:HAS_CHUNK]->(c:Chunk) "
                "WHERE NOT (c:Entity AND c:Claim) "
                "OPTIONAL MATCH (s)-[:MENTIONS]->(e:Entity) "
                "RETURN s.title AS title, count(DISTINCT c) AS chunks, "
                "collect(DISTINCT e.name) AS mentioned_entities",
                id=source_id,
            ).single()
        if not row or row["title"] is None:
            return {"found": False}
        return {
            "found": True, "title": row["title"], "chunks": row["chunks"],
            "mentioned_entities": row["mentioned_entities"],
        }
