"""Подпись destructive-событий Kafka; подпись сама по себе не даёт разрешения."""

import base64
import hashlib
import json

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

SIGNATURE_FIELD = "delete_signature"
DELETE_NODE_KINDS = ("Entity", "Claim")
_DOMAIN = b"blacklibrary:destructive-ingress:v1\x00"


def is_destructive(body: dict) -> bool:
    """Наличие поля удаления значимо даже при пустом или неверном значении."""
    return body.get("op") == "delete" or bool({"delete_relations", "delete_ids", "delete_kind"} & body.keys())


def _base64(value: bytes) -> str:
    return base64.b64encode(value).decode("ascii")


def _check_json_types(value) -> None:
    # json.dumps молча преобразует нестроковые ключи и кортежи в JSON.
    if type(value) is dict:
        for key, item in value.items():
            if type(key) is not str:
                raise ValueError("ключ JSON-объекта должен быть строкой")
            _check_json_types(item)
    elif type(value) is list:
        for item in value:
            _check_json_types(item)
    elif type(value) not in (str, int, float, bool, type(None)):
        raise ValueError("недопустимый тип значения JSON")


def _signing_bytes(body: dict, topic: str, key: bytes) -> bytes:
    if not isinstance(topic, str) or not topic or not isinstance(key, bytes):
        raise ValueError("для подписи нужны Kafka topic и bytes key")
    payload = {field: value for field, value in body.items() if field != SIGNATURE_FIELD}
    _check_json_types(payload)
    envelope = {"topic": topic, "key": _base64(key), "body": payload}
    canonical = json.dumps(
        envelope, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False,
    )
    return _DOMAIN + canonical.encode("utf-8")


def sign_event(body: dict, topic: str, key: bytes, private_key: Ed25519PrivateKey) -> dict:
    """Вернуть новый JSON-объект с подписью всего тела, topic и bytes key."""
    if not isinstance(body, dict) or not isinstance(private_key, Ed25519PrivateKey):
        raise ValueError("для подписи нужны JSON-объект и закрытый ключ Ed25519")
    signature = private_key.sign(_signing_bytes(body, topic, key))
    return {**body, SIGNATURE_FIELD: _base64(signature)}


def verify_event(body: dict, topic: str, key: bytes, public_key: Ed25519PublicKey) -> None:
    """Проверить подпись; при отказе вернуть только безопасную ошибку ValueError."""
    if not isinstance(body, dict) or not isinstance(public_key, Ed25519PublicKey):
        raise ValueError("для проверки нужны JSON-объект и открытый ключ Ed25519")
    encoded = body.get(SIGNATURE_FIELD)
    if not isinstance(encoded, str) or len(encoded) != 88:  # Base64 для 64 байт Ed25519
        raise ValueError("недействительная подпись удаления")
    try:
        signature = base64.b64decode(encoded, validate=True)
        if len(signature) != 64 or _base64(signature) != encoded:
            raise ValueError
        public_key.verify(signature, _signing_bytes(body, topic, key))
    except (InvalidSignature, ValueError, RecursionError):
        raise ValueError("недействительная подпись удаления") from None


def permit_for(body: dict, topic: str, key: bytes) -> dict:
    """Validate command shape and derive journal identity; NOT signature verification."""
    def identifier(value):
        return isinstance(value, str) and bool(value.strip())

    fields = set(body) - {'op', 'op_id', 'generation', 'v', 'ts', 'batch_id',
                          'correlation_id', 'agent', SIGNATURE_FIELD}
    if not key or not all(identifier(body.get(k)) for k in ('op_id', 'generation')):
        raise ValueError('missing operation identity')
    valid = False
    if body.get('op') == 'delete':
        if fields == {'source'}:
            source = body['source']
            valid = (isinstance(source, dict) and set(source) == {'source_id'}
                     and identifier(source['source_id']))
        elif fields == {'delete_ids', 'delete_kind'}:
            ids = body['delete_ids']
            valid = (body['delete_kind'] in DELETE_NODE_KINDS
                     and isinstance(ids, list) and bool(ids) and all(map(identifier, ids))
                     and len(ids) == len(set(ids)))
    elif body.get('op', 'upsert') == 'upsert' and fields == {'delete_relations'}:
        rows = body['delete_relations']
        valid = isinstance(rows, list) and bool(rows) and all(
            isinstance(row, dict) and set(row) == {'from', 'rel', 'to'}
            and all(map(identifier, row.values())) for row in rows)
    if not valid:
        raise ValueError('invalid or mixed destructive command')
    return {'op_id': body['op_id'], 'generation': body['generation'],
            'digest': hashlib.sha256(_signing_bytes(body, topic, key)).hexdigest()}
