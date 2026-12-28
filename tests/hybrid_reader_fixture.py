"""Synthetic child: python -I -B -u hybrid_reader_fixture.py mcp|enrich.

A trusted launcher may call main(trace_path) with a scratch JSONL path. The
trace is out of band and records startup and driver entry, never request data.
"""

import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

if __name__ in {"__main__", "<run_path>"}:
    here = Path(__file__).resolve().parent
    sys.path[:0] = [str(here.parent), str(here)]

from common.read_clickhouse import _FETCH_SQL
from common.read_port_lab import ReadPort
from test_role_enrich_reads import (
    EXPECTED_NEIGHBOR_CYPHER, EXPECTED_SNAPSHOT_CYPHER, SNAPSHOT, SNAPSHOT_LIMIT, _Neo4j,
)
from test_role_mcp_reads import CHUNK, CLAIM, ENTITY, _Drivers

CONTROL_ENV = "BLACK_LIBRARY_H22_SYNTHETIC_PARENT_ONLY"
FAILING_ID = "lab-driver-unavailable"
FAILURE_DETAIL = "fixture driver detail: synthetic-private-marker"
LARGE_ID = "lab-oversized-reply"


class _ObservedDrivers(_Drivers):
    def __init__(self, record):
        super().__init__()
        self.record = record
        self.enrich = _Neo4j(SNAPSHOT)

    def _session(self):
        self.record("neo4j:session")
        return super()._session()

    def _graph(self, query, **params):
        self.record("neo4j:run")
        template = " ".join(query.split())
        if template == EXPECTED_NEIGHBOR_CYPHER or template in EXPECTED_SNAPSHOT_CYPHER.values():
            return self.enrich.run(query, **params)
        return super()._graph(query, **params)

    def _chunks(self, query, *, parameters=None):
        self.record("clickhouse:query")
        if query == _FETCH_SQL and FAILING_ID in parameters["ids"]:
            raise OSError(FAILURE_DETAIL)
        if query == _FETCH_SQL and LARGE_ID in parameters["ids"]:
            return SimpleNamespace(
                column_names=("id", "title", "source_uri", "text"),
                result_rows=[(LARGE_ID, "Large synthetic chunk", None, "ж" * 524_288)],
            )
        return super()._chunks(query, parameters=parameters)

    def node_kind(self, node_id):
        self.record("node_kind")
        return {ENTITY: ("Entity", "concept"), CLAIM: ("Claim", "claim")}.get(node_id)

    def existing_chunk_ids(self, ids):
        self.record("existing_chunk_ids")
        return {CHUNK}.intersection(ids)

    def existing_entity_claim_ids(self, ids):
        self.record("existing_entity_claim_ids")
        return {ENTITY, CLAIM}.intersection(ids)


def main(trace_path=None):
    def offline(event, _args):
        if event.startswith("socket."):
            raise AssertionError("network I/O in the synthetic child")

    sys.addaudithook(offline)
    from common.hybrid_read_lab import serve

    def record(event, **fields):
        if trace_path is not None:
            with trace_path.open("a", encoding="utf-8") as out:
                out.write(json.dumps({"event": event, **fields}) + "\n")

    record("start", pid=os.getpid(), ppid=os.getppid(), control_present=CONTROL_ENV in os.environ)
    port = ReadPort(_ObservedDrivers(record), dimension=4, snapshot_limit=SNAPSHOT_LIMIT)
    serve(port, sys.argv[1])


if __name__ == "__main__":
    main()
