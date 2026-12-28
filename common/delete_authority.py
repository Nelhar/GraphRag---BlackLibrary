"""Bind previews to the exact target and cut. Only the operator signs."""
import hashlib
import json
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from common.destructive import DELETE_NODE_KINDS, permit_for, sign_event, verify_event

TOPIC = 'graphrag.ingest.v1'


@contextmanager
def _idle_fence():
    path = os.environ.get('BL_DELETE_FENCE')
    if not path:
        raise RuntimeError('deletion fence not configured')
    uri = Path(path).absolute().as_uri() + '?mode=ro'
    try:
        with closing(sqlite3.connect(uri, uri=True, timeout=2)) as db:
            db.execute('PRAGMA trusted_schema=OFF')
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            row = db.execute('SELECT registry_id, generation FROM fence_state '
                             'WHERE singleton=1 AND claim IS NULL AND pending_op IS NULL').fetchone()
            if not row or not isinstance(row[0], str) or not row[0] or type(row[1]) is not int or row[1] < 0:
                raise RuntimeError('deletion fence not idle or invalid')
            yield db, *row
    except sqlite3.Error:
        raise RuntimeError('deletion fence unavailable') from None


def generation():
    with _idle_fence() as (_, registry_id, counter):
        return f'{registry_id}:{counter}'


def preview_id(epoch, agent, kind, target, preview):
    # Correlation only. The token grants no rights, even to its original holder.
    raw = json.dumps([epoch, agent, kind, target, preview], allow_nan=False, sort_keys=True)
    return hashlib.sha256(raw.encode()).hexdigest()


def _forget_permit(event, key, agent):
    if not isinstance(event, dict) or not isinstance(key, str) or not key:
        raise ValueError('invalid kb_forget target')
    source_target = event.get('source') == {'source_id': key}
    node_target = event.get('delete_ids') == [key] and event.get('delete_kind') in DELETE_NODE_KINDS
    if event.get('op') != 'delete' or event.get('agent') != agent or not (source_target or node_target):
        raise ValueError('invalid kb_forget target')
    return permit_for(event, TOPIC, key.encode())


def _operator_signer():
    try:
        data = Path(os.environ['BL_DELETE_PRIVATE_KEY_FILE']).read_bytes()
        signer = serialization.load_pem_private_key(data, password=None)
        if not isinstance(signer, Ed25519PrivateKey):
            raise ValueError
    except (OSError, KeyError, TypeError, ValueError):
        raise RuntimeError('operator signing key unavailable') from None
    return signer


def _signed_forget_permit(job, public_key):
    try:
        event = json.loads(job['event_json'])
        key = job['key']
        if not isinstance(key, str):
            raise ValueError
        verify_event(event, TOPIC, key.encode(), public_key)
        return _forget_permit(event, key, job['agent'])
    except (TypeError, ValueError, RecursionError):
        raise ValueError(f"удаление #{job['pending_id']}: сохранённая команда не подтверждена; требуется сверка") from None


def _require_current(permit, other_jobs, public_key):
    for job in other_jobs:
        if job['state'] != 'acknowledged' or not job['acked_at']:
            raise ValueError(f"удаление #{job['pending_id']}: нет подтверждённого завершения отправки; требуется сверка")

    # One snapshot for idle state, operation ID and every application receipt.
    # Generation can also advance on upsert, so it is not evidence without the exact row.
    with _idle_fence() as (db, registry_id, counter):
        for job in other_jobs:
            previous_permit = _signed_forget_permit(job, public_key)
            row = db.execute('SELECT generation, digest, applied FROM deletion_operations WHERE op_id = ?',
                             (previous_permit['op_id'],)).fetchone()
            if row is not None:
                previous, digest, applied = row
                if (type(previous) is int and 0 <= previous < counter
                        and previous_permit['generation'] == f'{registry_id}:{previous}'
                        and digest == previous_permit['digest'] and type(applied) is int and applied == 3):
                    continue
            raise ValueError(f"удаление #{job['pending_id']}: нет точного подтверждения обеих проекций; требуется сверка")
        if db.execute('SELECT 1 FROM deletion_operations WHERE op_id = ?', (permit['op_id'],)).fetchone() is not None:
            raise ValueError('deletion op_id already registered; request a fresh preview')
        if permit['generation'] != f'{registry_id}:{counter}':
            raise ValueError('missing or stale deletion preview; request a fresh preview')


def authorize_forget(event, key, agent, *, other_jobs=()):
    permit = _forget_permit(event, key, agent)
    signer = _operator_signer()
    _require_current(permit, other_jobs, signer.public_key())
    return sign_event(event, TOPIC, key.encode(), signer)


def check_forget_claim(job, other_jobs):
    public_key = _operator_signer().public_key()
    permit = _signed_forget_permit(job, public_key)
    _require_current(permit, other_jobs, public_key)
