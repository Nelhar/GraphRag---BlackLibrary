"""Детерминированные id. Совпадает с scripts/inject.py и README.md —
любое расхождение здесь ломает дедупликацию между прямой инъекцией и обычным ingest."""
import hashlib


def make_id(*parts: str) -> str:
    h = hashlib.blake2b(digest_size=16)
    h.update("|".join(parts).encode("utf-8"))
    return h.hexdigest()


def normalize(name: str) -> str:
    return " ".join(name.lower().split()).strip(" .,:;—-")
