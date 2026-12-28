"""Named operations of the isolated L1 owner, without transport or service startup.

The caller authenticates the channel before dispatch. The injected publisher
must return only after ACK; an uncertain send is handled by the approval journal.
"""

import json
import math
import sqlite3
import time
from contextlib import closing
from uuid import uuid4

from approval import approve_pending_v1
from common.destructive import DELETE_NODE_KINDS
from common.ids import make_id, normalize
from common.isolated_ipc import encode_success_reply
from common.provenance import REL_TYPE_RE
from l1 import _PENDING_PROTOCOL

_MAX_PENDING_ID = (1 << 63) - 1  # SQLite INTEGER PRIMARY KEY
_SQLITE_DATETIME = "9999-12-31 23:59:59"  # Fixed width of datetime('now').
_CHANNEL_OPS = {
    "editor": {"submit"},
    "admin": {"submit"},
    "operator": {"show", "approve", "reject"},
    "diagnostics": {"summary"},
    "state": {"search_patterns", "batch_status"},
}
_ENVELOPE = {"v", "op", "ts", "batch_id", "correlation_id"}
_UPSERT = _ENVELOPE | {"origin"}
_SOURCE = {"source_id", "uri", "title", "pack", "author", "media"}
_CHUNK = {"chunk_id", "index", "text", "modality", "lang"}
_ENTITY = {"entity_id", "kind", "name", "pack", "aliases", "summary"}
_RELATION = {"from", "rel", "to"}
_TOOLS = {
    "kb_ingest_claim": {"claims"},
    "kb_link": {"relations"},
    "kb_ingest_document": {"source", "chunks", "entities", "relations"},
    "kb_ingest_image": {"source", "chunks"},
}


def _require(condition):
    if not condition:
        raise ValueError("invalid owner arguments")


def _fields(value, required):
    _require(type(value) is dict and value.keys() == required)


def _text(value):
    return type(value) is str


def _identifier(value):
    return _text(value) and bool(value.strip())


def _number(value):
    return type(value) is int or (type(value) is float and math.isfinite(value))


def _new_ids():
    return uuid4().hex, uuid4().hex


def _now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _check_json(value):
    # Reject non-finite numbers and lone surrogates, including in stored results.
    json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")


def _unique_object(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate field in stored JSON")
        obj[key] = value
    return obj


def _deletion(key, event, ledger):
    _require(ledger is None and event["op"] == "delete")
    base = _ENVELOPE | {"op_id", "generation"}
    if "source" in event:
        _fields(event, base | {"source"})
        _fields(event["source"], {"source_id"})
        _require(_identifier(event["source"]["source_id"]) and event["source"]["source_id"] == key)
        kind = "Source"
    else:
        _fields(event, base | {"delete_kind", "delete_ids"})
        kind, ids = event["delete_kind"], event["delete_ids"]
        _require(_text(kind) and kind in DELETE_NODE_KINDS)
        _require(type(ids) is list and len(ids) == 1 and _identifier(ids[0]) and ids[0] == key)
    _require(_identifier(event["generation"]) and _identifier(event["op_id"])
             and event["op_id"] == event["correlation_id"])
    return f"УДАЛЕНИЕ {kind} {key!r}"


def _relation(row):
    # Isolated MCP emits only endpoint IDs and relation type, not a property map.
    _fields(row, _RELATION)
    _require(all(_identifier(row[k]) for k in _RELATION) and REL_TYPE_RE.fullmatch(row["rel"]))


def _source_preview(key, event, *, image):
    source = event["source"]
    _fields(source, _SOURCE)
    _require(all(_text(v) for v in source.values()) and _identifier(source["uri"]) and _identifier(source["pack"]))
    _require(key == source["source_id"] == make_id(source["uri"]))
    chunks = event["chunks"]
    _require(type(chunks) is list and bool(chunks))
    if image:
        _require(len(chunks) == 1 and source["media"] == "image" and source["author"] == "")
    chunk_fields = _CHUNK if image else _CHUNK | {"section"}
    for index, chunk in enumerate(chunks):
        _fields(chunk, chunk_fields)
        _require(type(chunk["index"]) is int and chunk["index"] == index)
        _require(all(_text(chunk[f]) for f in chunk_fields - {"index"}) and bool(chunk["text"].strip()))
        _require(chunk["modality"] == ("image" if image else "text") and chunk["lang"] in ("ru", "en", "mixed"))
        _require(chunk["chunk_id"] == make_id(key, str(index), chunk["text"]))
    if image:
        return f"Изображение {source['uri']!r}: {chunks[0]['text'][:300]!r}", []

    entities, relations = event["entities"], event["relations"]
    _require(type(entities) is list and type(relations) is list)
    for entity in entities:
        _fields(entity, _ENTITY)
        _require(all(_text(entity[f]) for f in _ENTITY - {"aliases"}) and _identifier(entity["kind"]))
        aliases = entity["aliases"]
        _require(type(aliases) is list and all(_text(alias) for alias in aliases))
        _require(entity["pack"] == source["pack"]
                 and entity["entity_id"] == make_id(source["pack"], entity["kind"], normalize(entity["name"])))
    for relation in relations:
        _relation(relation)
    preview = (f"Документ {source['title']!r} ({source['uri']!r}), пак {source['pack']!r}: "
               f"{len(chunks)} чанков, сущности {[e['name'] for e in entities[:20]]!r}, связей {len(relations)}")
    return preview, [e["entity_id"] for e in entities]


def _upsert(key, tool, event, ledger):
    _require(tool in _TOOLS and event["op"] == "upsert")
    _fields(event, _UPSERT | _TOOLS[tool])
    _require(_text(event["origin"]) and (tool == "kb_ingest_claim" or event["origin"] == "human"))
    if tool == "kb_link":
        rows = event["relations"]
        _require(ledger is None and type(rows) is list and len(rows) == 1)
        _relation(rows[0])
        edge = rows[0]
        _require(edge["from"] == key)
        return f"Связь {key!r} -[{edge['rel']}]-> {edge['to']!r}"

    expected = {"source_id": None, "chunk_ids": [], "entity_ids": [], "claim_ids": []}
    if tool == "kb_ingest_claim":
        claims = event["claims"]
        _require(type(claims) is list and len(claims) == 1)
        claim = claims[0]
        _fields(claim, {"claim_id", "text", "origin", "confidence", "derived_from"})
        _require(_text(claim["text"]) and _text(claim["origin"]) and claim["origin"] == event["origin"])
        _require(claim["derived_from"] is None or _text(claim["derived_from"]))
        _require(claim["confidence"] is None or _number(claim["confidence"]))
        _require(_identifier(claim["claim_id"]) and key == claim["claim_id"] == make_id("claim", normalize(claim["text"])))
        expected["claim_ids"] = [key]
        preview = f"Утверждение ({claim['origin']!r}): {claim['text'][:300]!r}"
    else:
        preview, entity_ids = _source_preview(key, event, image=tool == "kb_ingest_image")
        expected.update(source_id=key, chunk_ids=[c["chunk_id"] for c in event["chunks"]], entity_ids=entity_ids)
    _fields(ledger, set(expected))
    _require(ledger["source_id"] is None or _identifier(ledger["source_id"]))
    for field in ("chunk_ids", "entity_ids", "claim_ids"):
        _require(type(ledger[field]) is list and all(_identifier(v) for v in ledger[field]))
    _require(ledger == expected)
    return preview


class Owner:
    def __init__(self, store, *, publish, dimension):
        _require(type(dimension) is int and dimension > 0)
        self._store = store
        self._publish = publish
        self._dimension = dimension

    def dispatch(self, channel, op, args):
        if not (_text(channel) and _text(op) and op in _CHANNEL_OPS.get(channel, ())):
            raise PermissionError("owner operation forbidden on this channel")
        result = self._dispatch(channel, op, args)
        _check_json(result)
        return result

    def _dispatch(self, channel, op, args):
        if op == "submit":
            return self._submit(channel, args)
        if op == "summary":
            _fields(args, set())
            return self._summary()
        if op == "search_patterns":
            _fields(args, {"vector", "pack", "limit"})
            vector, pack, limit = args["vector"], args["pack"], args["limit"]
            _require(type(vector) is list and len(vector) == self._dimension)
            _require(all(_number(x) and abs(x) <= 3.4028234663852886e38 for x in vector))
            _require(pack is None or _identifier(pack))
            # L1 overfetches 4x; sqlite-vec's KNN query supports k <= 4096.
            _require(type(limit) is int and 1 <= limit <= 1024)
            if pack is not None:
                pack.encode("utf-8")
            return self._store.search(vector, pack, limit)
        if op == "batch_status":
            _fields(args, {"batch_id"})
            batch_id = args["batch_id"]
            _require(_identifier(batch_id))
            batch_id.encode("utf-8")
            row = self._store.ledger_get(batch_id)
            return None if row is None else {**row, "failed": len(self._store.failures_for(batch_id))}
        _fields(args, {"pid"})
        pid = args["pid"]
        _require(type(pid) is int and 0 < pid <= _MAX_PENDING_ID)
        if op == "show":
            return self._show(pid)
        if op == "reject":
            return bool(self._store.pending_decide(pid, "rejected"))
        if op == "approve":
            return approve_pending_v1(self._store, pid, self._publish, _new_ids, _now)
        raise PermissionError("owner operation forbidden on this channel")

    def _submit(self, channel, args):
        _fields(args, {"tool", "key", "event", "ledger"})
        tool, key, event, ledger = (args[k] for k in ("tool", "key", "event", "ledger"))
        _require(_text(tool) and _identifier(key) and type(event) is dict and _ENVELOPE <= event.keys())
        if tool == "kb_forget" and channel != "admin":
            raise PermissionError("owner operation forbidden on this channel")
        _require(type(event["v"]) is int and event["v"] == 1 and _text(event["op"]))
        _require(all(_identifier(event[k]) for k in ("ts", "batch_id", "correlation_id")))
        preview = _deletion(key, event, ledger) if tool == "kb_forget" else _upsert(key, tool, event, ledger)
        event = {**event, "agent": channel}
        # Budget the entire show reply before INSERT. For this owner, expired
        # with a decision time and null reason is longer than pending (no
        # decision time) or approved/rejected (one more letter, but reason "").
        encode_success_reply({
            "id": _MAX_PENDING_ID, "agent": channel, "tool": tool, "key": key,
            "event": event, "ledger": ledger, "preview": preview,
            "created_at": _SQLITE_DATETIME, "status": "expired", "decided_at": _SQLITE_DATETIME,
            "reason": None, "approval_protocol": _PENDING_PROTOCOL,
        })
        return self._store.pending_add(channel, tool, key, event, ledger, preview)

    def _show(self, pid):
        # Unlike pending_get, this lookup does not expire any stored request.
        with self._store._lock:
            row = self._store._pending_row(self._store._conn, pid)
        if row is None:
            return None
        row["event"] = json.loads(row.pop("event_json"), object_pairs_hook=_unique_object)
        row["ledger"] = json.loads(row.pop("ledger_json"), object_pairs_hook=_unique_object)
        return row

    def _summary(self):
        # Count persisted state, not the result of pending_list's expiry pass.
        # A read-only reopen also fails if the database file is no longer there.
        with closing(sqlite3.connect(self._store._read_uri, uri=True)) as db:
            pending, failures = db.execute(
                "SELECT (SELECT count(*) FROM pending_writes WHERE status = 'pending'), "
                "(SELECT count(*) FROM ingest_failures)"
            ).fetchone()
        return {"pending": pending, "failures": failures}
