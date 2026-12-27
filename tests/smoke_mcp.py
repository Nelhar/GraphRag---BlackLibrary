"""Run on stdin inside the MCP image with --network none."""

import json
import os
import secrets
import tempfile
from unittest.mock import patch
from starlette.testclient import TestClient
from pathlib import Path
import chunking


assert chunking.count_tokens("hello <|endoftext|>") > 0
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p / "agents.yaml").write_text(
        "agents:\n  demo: {token_env: DEMO_KEY, scope: admin, approval: client, trust: high, share_personal: true}\n"
    )
    (p / "packs").mkdir()
    (p / "packs/demo.yaml").write_text("name: solution-architecture\n")
    os.environ.update(
        DEMO_KEY=secrets.token_hex(32),
        KAFKA_BOOTSTRAP_SERVERS="localhost:9092",
        OLLAMA_URL="http://localhost",
        PACKS_DIR=d + "/packs",
        AGENTS_CONFIG=d + "/agents.yaml",
        SQLITE_PATH=d + "/l1.db",
    )
    with patch("db.DB"), patch("orchestrator.Orchestrator"), patch("dlq_watcher.start_thread"):
        import server

        with TestClient(server.app, base_url="http://localhost:8765") as c:
            assert c.get("/health").status_code == 200
            assert c.post("/mcp").status_code == 401
            c.headers.update(
                {
                    "Authorization": "Bearer " + os.environ["DEMO_KEY"],
                    "Accept": "application/json, text/event-stream",
                }
            )

            def rpc(method, params):
                r = c.post("/mcp", json=dict(jsonrpc="2.0", id=1, method=method, params=params))
                assert r.status_code == 200, r.text
                if "mcp-session-id" in r.headers:
                    c.headers["mcp-session-id"] = r.headers["mcp-session-id"]
                return json.loads(next(l[6:] for l in r.text.splitlines() if l.startswith("data: ")))[
                    "result"
                ]

            rpc(
                "initialize",
                dict(
                    protocolVersion="2025-06-18",
                    capabilities={},
                    clientInfo=dict(name="offline", version="1"),
                ),
            )
            assert c.post("/mcp", json=dict(jsonrpc="2.0", method="notifications/initialized")).is_success
            assert len(rpc("tools/list", {})["tools"]) == 10
            doc = "Synthetic document for a local test. " * 10
            result = rpc(
                "tools/call", dict(name="kb_ingest_document", arguments=dict(uri="example://test", text=doc))
            )
            assert not result.get("isError"), result
            event = server.orch.publish_ingest.call_args.kwargs["event"]
            assert server.l1.ledger_get(event["batch_id"])["chunk_ids"] == [
                x["chunk_id"] for x in event["chunks"]
            ]
            server.embedder.embed_one = lambda q: [0.1] * 1024
            server.orch.query.return_value = dict(items=[], degraded=[], took_ms=1)
            result = rpc("tools/call", dict(name="kb_search", arguments=dict(query="test")))
            assert not result.get("isError"), result
            print("MCP smoke OK")
