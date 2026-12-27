"""WRK-1: created_by из agent события — только при создании; без agent — не трогаем."""
import re

from test_batch_order import _load_worker

neo = _load_worker("worker_neo4j")

EV = {"op": "upsert", "batch_id": "B", "correlation_id": "C", "agent": "gemini",
      "source": {"source_id": "s1", "uri": "u", "title": "t"},
      "chunks": [{"chunk_id": "c1", "index": 0, "text": "текст чанка " * 20}],
      "entities": [{"entity_id": "e1", "kind": "pattern", "name": "X", "pack": "p"}],
      "claims": [{"claim_id": "k1", "text": "мысль", "derived_from": "e1"}],
      "relations": [{"from": "e1", "rel": "USES", "to": "e2"},
                    {"from": "c1", "rel": "MENTIONS", "to": "e1", "props": {"w": 2, "origin": "match"}}]}


def test_rows_carry_agent():
    seg = neo._collect_upsert([EV])
    for key in ("sources", "chunks", "entities", "claims"):
        assert all(r["agent"] == "gemini" for r in seg[key]), key
    uses, mentions = seg["relations"]
    assert uses["create_props"] == {"created_by": "gemini"} and uses["props"] is None
    assert mentions["create_props"] == {"w": 2, "origin": "match", "created_by": "gemini"}
    assert mentions["props"] == {"w": 2, "origin": "match"}        # onMatch без created_by


def test_event_without_agent_keeps_created_by():
    ev = {k: v for k, v in EV.items() if k != "agent"}
    seg = neo._collect_upsert([ev])
    assert all(r["agent"] is None for k in ("sources", "chunks", "entities", "claims") for r in seg[k])
    uses, mentions = seg["relations"]
    assert uses["create_props"] is None and mentions["create_props"] == {"w": 2, "origin": "match"}


def test_cypher_created_by_only_on_create():
    for q in (neo._UPSERT_SOURCES, neo._UPSERT_CHUNKS, neo._UPSERT_ENTITIES, neo._UPSERT_CLAIMS):
        on_create = re.search(r"ON CREATE SET(.*?)ON MATCH", q, re.S).group(1)
        on_match = re.search(r"ON MATCH\s+SET(.*?)(\n(SET|WITH|MERGE)|\Z)", q, re.S).group(1)
        assert "created_by = row.agent" in on_create
        assert "created_by" not in on_match.replace("updated_by", "")
        assert "updated_by = coalesce(row.agent" in on_match
    assert "ON CREATE SET h.created_by = row.agent" in neo._UPSERT_CHUNKS
    assert "ON CREATE SET m.created_by = row.agent" in neo._UPSERT_ENTITIES
    assert "ON CREATE SET d.created_by = row.agent" in neo._UPSERT_CLAIMS
    assert "coalesce(row.create_props, {}), b, coalesce(row.props, {})" in neo._MERGE_RELATIONS


ch = _load_worker("worker_clickhouse")


def test_clickhouse_created_by():
    rows = ch._rows([EV])
    assert rows and rows[0]["created_by"] == "gemini"
    assert "created_by" in ch._COLUMNS
    no_agent = {k: v for k, v in EV.items() if k != "agent"}
    assert ch._rows([no_agent])[0]["created_by"] == ""
    # reindex.py: событие без agent, но чанк несёт старый created_by — не теряем
    reindexed = {**no_agent, "chunks": [{**EV["chunks"][0], "created_by": "claude"}]}
    assert ch._rows([reindexed])[0]["created_by"] == "claude"
