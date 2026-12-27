"""Exercise the published ClickHouse DDL and retrieval SQL without network or volumes."""

import json
from pathlib import Path
import subprocess

from common import read_clickhouse as ch


def main():
    root = Path(__file__).resolve().parents[1]
    source = (root / "scripts/init_schemas.sh").read_text(encoding="utf-8")
    ddl = source.split("<<SQL\n", 1)[1].split("\nSQL", 1)[0].replace("$DIM", "1024")
    insert = """
    INSERT INTO graphrag.chunks (chunk_id, source_id, title, text, embedding, quality)
    SELECT toString(number), 'demo', 'Test', 'Синтетический пример',
           arrayWithConstant(1024, toFloat32(1)), if(number=0, 'ok', 'tiny')
    FROM numbers(2);
    """
    args = {
        "q:Array(Float32)": "arrayWithConstant(1024, toFloat32(1))",
        "packs:Array(String)": "CAST([], 'Array(String)')",
        "limit:UInt32": "8",
        "toks:Array(String)": "['пример']",
        "idf:Array(Float64)": "[1.0]",
        "idf_sum:Float64": "1.0",
        "ids:Array(String)": "['0']",
    }
    sql = ddl + insert
    for template in (ch._SEARCH_SQL, ch._LEX_DF_SQL, ch._LEX_SCORE_SQL, ch._FETCH_SQL):
        query = template
        for key, value in args.items():
            query = query.replace("{" + key + "}", value)
        sql += query + " FORMAT JSONEachRow;\n"
    command = [
        "docker",
        "run",
        "--rm",
        "-i",
        "--network",
        "none",
        "--entrypoint",
        "clickhouse",
        "clickhouse/clickhouse-server:25.3",
        "local",
        "--path",
        "/tmp/smoke",
        "--multiquery",
    ]
    result = subprocess.run(command, input=sql.encode(), stdout=subprocess.PIPE, check=True)
    dense, counts, lexical, full = [json.loads(row) for row in result.stdout.splitlines()]
    assert dense["id"] == lexical["id"] == full["id"] == "0"
    assert abs(dense["score"] - 1) < 0.0001 and lexical["score"] == 1
    assert int(counts["n"]) == int(counts["df"][0]) == 1
    assert full["text"] == dense["snippet"] == "Синтетический пример"
    print("ClickHouse smoke OK")


if __name__ == "__main__":
    main()
