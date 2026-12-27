"""OBS-02: measure production ranking over a fixed synthetic candidate pool."""

import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
# server.py defaults; importing it would start real clients. K comes from the fixture.
SNIPPET_CHARS = 200
TOTAL_CHARS = 4000
RANK_ENV = {"RRF_K", "SEARCH_FLOORS", "SEARCH_STRONG"}


def metrics(relevant, returned, k):
    """Use raw ranks in the top K and count each relevant ID only once."""
    relevant = set(relevant)
    if not relevant:
        return None, None
    window = returned[:k]
    rr = next((1 / rank for rank, id_ in enumerate(window, 1) if id_ in relevant), 0.0)
    return len(relevant.intersection(window)) / len(relevant), rr


def _fields(row, where, **types):
    if not isinstance(row, dict):
        raise ValueError(f"{where}: expected an object")
    for key, expected in types.items():
        if key not in row or not isinstance(row[key], expected):
            raise ValueError(f"{where}: missing or invalid {key}")


def _unique(rows, where):
    result = {}
    for row in rows:
        _fields(row, where, id=str)
        id_ = row["id"]
        if not id_ or id_ in result:
            raise ValueError(f"{where}: empty or duplicate id {id_!r}")
        result[id_] = row
    return result


def _validate(corpus):
    _fields(corpus, "corpus", schema=int, k=int, documents=list, queries=list)
    if type(corpus["schema"]) is not int or corpus["schema"] != 1:
        raise ValueError("corpus: expected schema 1")
    if type(corpus["k"]) is not int or corpus["k"] < 1:
        raise ValueError("corpus: expected positive integer k")
    docs = _unique(corpus["documents"], "document")
    for id_, doc in docs.items():
        where = f"document {id_!r}"
        _fields(doc, where, source_id=str, version=int, active=bool, kind=str,
                pack=str, text=str, origin=(str, type(None)))
        if type(doc["version"]) is not int or doc["version"] < 1:
            raise ValueError(f"{where}: expected positive integer version")
        if doc["kind"] not in {"chunk", "claim", "l1"}:
            raise ValueError(f"{where}: unknown kind {doc['kind']!r}")

    queries = _unique(corpus["queries"], "query")
    for id_, query in queries.items():
        where = f"query {id_!r}"
        _fields(query, where, group=str, query=str, packs=list, share_personal=bool,
                relevant=list, candidates=list, lexical=list)
        if any(not isinstance(pack, str) or not pack for pack in query["packs"]):
            raise ValueError(f"{where}: invalid pack")
        candidates = _unique(query["candidates"], f"{where} candidate")
        for candidate in candidates.values():
            _fields(candidate, f"{where} candidate", score=(int, float))
            score = candidate["score"]
            if isinstance(score, bool) or (isinstance(score, float) and not math.isfinite(score)) or not -1 <= score <= 1:
                raise ValueError(f"{where}: expected finite cosine score in [-1, 1]")
        for key in ("relevant", "lexical", "candidates"):
            ids = candidates if key == "candidates" else query[key]
            for ref in ids:
                if not isinstance(ref, str) or ref not in docs:
                    raise ValueError(f"{where}: unknown document id in {key}: {ref!r}")
    return docs, list(queries.values())


def _accessible(docs, query, agent, hide_personal):
    # Active state and requested pack membership are fixture gates, not service auth.
    scoped = {id_: doc for id_, doc in docs.items()
              if doc["active"] and (not query["packs"] or doc["pack"] in query["packs"])}
    # Same input convention as read_neo4j: an unknown claim origin is not public.
    claims = [{"id": id_, "origin": doc["origin"] or ""} for id_, doc in scoped.items()
              if doc["kind"] == "claim"]
    hidden = {claim["id"] for claim in claims} - {
        claim["id"] for claim in hide_personal(agent, claims)
    }
    return scoped.keys() - hidden, hidden


def _is_order_control(query, queries, l1_pack):
    # The protocol's paired permutation keeps the gold set fixed. A later-pack
    # L1 judgment is valid only when a matching control selects that pack first.
    compared = ("group", "query", "share_personal", "relevant", "candidates", "lexical")
    return query["group"] == "pack_order" and any(
        other["packs"] and other["packs"][0] == l1_pack
        and sorted(other["packs"]) == sorted(query["packs"])
        and all(query[key] == other[key] for key in compared)
        for other in queries
    )


def _evaluate(corpus):
    # Imported only in the worker, from the checkout, with default ranking settings.
    from agents import Agent
    from approval import hide_personal
    from orchestrator import rank_and_trim

    docs, queries = _validate(corpus)
    k = corpus["k"]
    results = []
    for query in queries:
        id_, group = query["id"], query["group"]
        agent = Agent("obs02", "read", "queue", "low", query["share_personal"])
        accessible, hidden = _accessible(docs, query, agent, hide_personal)
        first_pack = next(iter(query["packs"]), None)
        # L1 branch selection is separate from document accessibility.
        selected = {ref for ref in accessible
                    if docs[ref]["kind"] != "l1" or first_pack in (None, docs[ref]["pack"])}
        relevant = list(dict.fromkeys(query["relevant"]))
        for ref in relevant:
            if ref not in accessible or (
                ref not in selected and not _is_order_control(query, queries, docs[ref]["pack"])
            ):
                raise ValueError(f"query {id_!r}: inadmissible judgment {ref!r}")

        allowed, l1, dense, lex = [], [], [], []
        for candidate in query["candidates"]:
            ref = candidate["id"]
            if ref not in selected:
                continue
            doc = docs[ref]
            item = dict(candidate, kind=doc["kind"], source_id=doc["source_id"],
                        snippet=doc["text"], origin=doc["origin"])
            allowed.append(ref)
            if doc["kind"] == "l1":
                l1.append(dict(item, _l1=True, source_id=ref))
            else:
                dense.append(item)
        for ref in dict.fromkeys(query["lexical"]):
            if ref in accessible and docs[ref]["kind"] == "chunk":
                doc = docs[ref]
                lex.append(dict(id=ref, kind="chunk", source_id=doc["source_id"],
                                snippet=doc["text"], score=1.0, group="lex", lex_strong=True))
        # Supply lexical matches independently. The product ranker decides if a
        # lexical match overlaps the dense pool and may contribute.
        ranked, strong = rank_and_trim(l1 + dense + lex, k, SNIPPET_CHARS, TOTAL_CHARS)
        returned = [item["id"] for item in ranked]
        if set(returned).difference(allowed):
            raise ValueError(f"query {id_!r}: ranker returned an ID outside the allowed pool")

        denied = group == "denied"
        if denied and (relevant or allowed or not any(c["id"] in hidden for c in query["candidates"])):
            raise ValueError(f"query {id_!r}: denied control must have a hidden candidate and no allowed hits")
        recall, rr = metrics(relevant, returned, k)
        results.append({
            "id": id_, "group": group, "relevant": relevant,
            "allowed_candidates": allowed, "l1_candidates": [item["id"] for item in l1],
            "dense_candidates": [item["id"] for item in dense],
            "lexical_signals": [item["id"] for item in lex],
            "returned": returned, "returned_count": len(returned), "strong": strong,
            "recall": recall, "rr": rr, "status": "denied" if denied else "ok" if returned else "empty",
        })
    return results


def _json_bytes(value):
    return (json.dumps(value, ensure_ascii=False, allow_nan=False) + "\n").encode("utf-8")


def _utf8_stdout(value):
    sys.stdout.buffer.write(_json_bytes(value))


def _worker():
    try:
        results = _evaluate(json.loads(sys.stdin.buffer.read().decode("utf-8")))
    except ValueError as exc:
        _utf8_stdout({"error": str(exc)})
    else:
        _utf8_stdout({"results": results})


def evaluate(corpus):
    """Return query results in fixture order without changing parent imports or env."""
    env = {key: value for key, value in os.environ.items() if key.upper() not in RANK_ENV}
    # Fresh process avoids sharing app globals, import caches or sys.path with tests.
    bootstrap = (
        "import sys; sys.path[:0] = sys.argv[1:]; "
        "from obs02_runner import _worker; _worker()"
    )
    worker = subprocess.run(
        [sys.executable, "-B", "-P", "-c", bootstrap, str(HERE), str(ROOT / "mcp"), str(ROOT)],
        input=_json_bytes(corpus), stdout=subprocess.PIPE, env=env, check=True,
    )
    reply = json.loads(worker.stdout.decode("utf-8"))
    if "error" in reply:
        raise ValueError(reply["error"])
    return reply["results"]


def _group_metrics(results):
    groups = {}
    for row in results:
        judged = groups.setdefault(row["group"], [])
        if row["status"] != "denied" and row["recall"] is not None:
            judged.append(row)
    return {
        group: {"n": len(rows),
                "recall": math.fsum(row["recall"] for row in rows) / len(rows) if rows else None,
                "mrr": math.fsum(row["rr"] for row in rows) / len(rows) if rows else None}
        for group, rows in groups.items()
    }


def _unique_json_keys(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate JSON key {key!r}")
        obj[key] = value
    return obj


def main():
    raw = (HERE / "corpus.json").read_bytes()
    text = raw.decode("utf-8")
    lf = text.replace("\r\n", "\n").replace("\r", "\n").encode("utf-8")
    sha256 = hashlib.sha256(raw).hexdigest()
    sha256_lf = hashlib.sha256(lf).hexdigest()
    corpus = json.loads(text, object_pairs_hook=_unique_json_keys)
    results = evaluate(corpus)
    _utf8_stdout({"k": corpus["k"], "results": results, "groups": _group_metrics(results),
                  "corpus_sha256": sha256, "corpus_sha256_lf": sha256_lf})


if __name__ == "__main__":
    main()
