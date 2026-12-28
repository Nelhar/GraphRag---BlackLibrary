"""Offline I22-03 fixtures; the transport records attempts, not projection effects."""

import socket
import sqlite3
from contextlib import closing, contextmanager
from copy import deepcopy
from uuid import uuid4

import pytest
from common.delete_authority import TOPIC, generation
from common.deletion_fence import Fence
from common.destructive import sign_event
from common.ids import make_id, normalize
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from l1 import L1Store

DIMENSION = 4
STAMP = "2030-01-02T00:00:00Z"
PACK = "solution-architecture"


def envelope():
    return {"v": 1, "correlation_id": uuid4().hex, "batch_id": uuid4().hex, "ts": STAMP}


def forget(kind, key, epoch):
    target = {"source": {"source_id": key}} if kind == "Source" else {
        "delete_ids": [key], "delete_kind": kind,
    }
    event = envelope()
    event.update(op="delete", op_id=event["correlation_id"], generation=epoch, **target)
    return {"tool": "kb_forget", "key": key, "event": event, "ledger": None}


def _ledger(source_id=None, *, chunks=(), entities=(), claims=()):
    return {"source_id": source_id, "chunk_ids": list(chunks),
            "entity_ids": list(entities), "claim_ids": list(claims)}


def ordinary(tool):
    """Synthetic prepared events in the shapes that server.py hands to _submit."""
    event = {**envelope(), "op": "upsert", "origin": "human"}
    if tool == "kb_ingest_claim":
        text = "Синтетическое проверяемое утверждение"
        key = make_id("claim", normalize(text))
        event["claims"] = [{"claim_id": key, "text": text, "confidence": 0.75,
                            "origin": "human", "derived_from": None}]
        ledger, markers = _ledger(claims=[key]), (text,)
    elif tool == "kb_link":
        key = "i22-from-node"
        edge = {"from": key, "rel": "REQUIRES", "to": "i22-to-node"}
        event["relations"] = [edge]
        ledger, markers = None, tuple(edge.values())
    elif tool in {"kb_ingest_document", "kb_ingest_image"}:
        image = tool == "kb_ingest_image"
        uri = "urn:i22:image" if image else "urn:i22:document"
        key = make_id(uri)
        title = "Синтетическая схема" if image else "Синтетический документ"
        text = "Описание схемы очереди" if image else "Очередь принадлежит одному владельцу."
        chunk_id = make_id(key, "0", text)
        event["source"] = {"source_id": key, "uri": uri, "title": title, "pack": PACK,
                           "author": "" if image else "Синтетический автор", "media": "image" if image else "book"}
        chunk = {"chunk_id": chunk_id, "index": 0, "text": text, "modality": "image" if image else "text",
                 "lang": "ru"}
        event["chunks"] = [chunk]
        if image:
            ledger, markers = _ledger(key, chunks=[chunk_id]), (uri, text)
        else:
            chunk["section"] = ""
            names = ("Очередь", "SQLite")
            entities = [{"entity_id": make_id(PACK, "pattern", normalize(name)), "kind": "pattern", "name": name,
                         "pack": PACK, "aliases": [], "summary": ""} for name in names]
            entity_ids = [entity["entity_id"] for entity in entities]
            event.update(entities=entities, relations=[{"from": entity_ids[0], "rel": "REQUIRES", "to": entity_ids[1]}])
            ledger, markers = _ledger(key, chunks=[chunk_id], entities=entity_ids), (title, uri, PACK, *names)
    else:
        raise AssertionError(f"unknown fixture tool {tool}")
    return {"tool": tool, "key": key, "event": event, "ledger": ledger}, markers


class Lab:
    def __init__(self, path):
        self.path = path
        self.sent = []
        self.at_publish = None

    @contextmanager
    def opened(self):
        from isolated_owner import Owner

        store = L1Store(str(self.path), DIMENSION)
        with closing(store._conn):
            yield Owner(store, publish=self.publish, dimension=DIMENSION), store

    def publish(self, key, event):
        self.sent.append((key, deepcopy(event)))
        if self.at_publish is not None:
            self.at_publish(key, event)

    def snapshot(self):
        # Never use pending_get/list to observe an expired row: both expire it.
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)) as db:
            db.row_factory = sqlite3.Row
            return {table: [dict(row) for row in db.execute(f"SELECT * FROM {table} ORDER BY rowid")]
                    for table in ("sqlite_schema", "sqlite_sequence", "pending_writes", "approval_jobs",
                                  "ingest_batches", "ingest_failures", "l1_entries")}

    def age(self, *pids):
        with closing(sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True)) as db, db:
            for pid in pids:
                assert db.execute("UPDATE pending_writes SET created_at='2000-01-01 00:00:00' WHERE id=?",
                                  (pid,)).rowcount == 1

    def delete(self, kind="Source", key="i22-источник"):
        return forget(kind, key, generation())


@pytest.fixture
def owner_lab(tmp_path, monkeypatch):
    def no_network(*_args, **_kwargs):
        raise AssertionError("I22-03 must not use sockets or DNS")

    class NoSocket(socket.socket):
        __new__ = staticmethod(no_network)

    monkeypatch.setattr(socket, "socket", NoSocket)
    for name in ("socketpair", "getaddrinfo", "getnameinfo", "gethostbyname", "gethostbyname_ex", "gethostbyaddr"):
        monkeypatch.setattr(socket, name, no_network)

    fence = tmp_path / "fence # i22.sqlite"
    Fence.create(fence)
    key = Ed25519PrivateKey.generate()
    key_path = tmp_path / "synthetic-operator.pem"
    key_path.write_bytes(key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                           serialization.NoEncryption()))
    monkeypatch.setenv("BL_DELETE_FENCE", str(fence))
    monkeypatch.setenv("BL_DELETE_PRIVATE_KEY_FILE", str(key_path))
    lab = Lab(tmp_path / "owner # i22.sqlite")
    lab.fence_path = fence
    lab.public_key = key.public_key()
    lab.sign_for_test = lambda event, target: sign_event(event, TOPIC, target.encode(), key)
    return lab
