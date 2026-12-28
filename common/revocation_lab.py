"""Отдельный журнал запретов для одноразовой лаборатории (ADR-08).

Оператор доверенно задаёт C, хранит ожидаемый RID вне реестра и один имеет
право записи в файл и его каталог. Все участники используют один путь на
локальной ФС с корректными блокировками и синхронизацией SQLite. Не переносить,
не подменять и не восстанавливать файл или служебные файлы живого реестра.
RID не выявляет возврат целого старого снимка того же реестра.

API синхронный: вне event loop. Удерживать release на всём участке выдачи;
закрытие контекста не отзывает данные, уже переданные получателю.
"""

from contextlib import closing, contextmanager
import os
from pathlib import Path
import sqlite3
from uuid import uuid4

_FIELDS = ("id", "title", "source_uri", "text")
_READER_TIMEOUT = 0.05
_WRITER_TIMEOUT = 2.0
_STATE = """CREATE TABLE registry (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    rid TEXT NOT NULL,
    object_id TEXT NOT NULL,
    title TEXT NOT NULL,
    source_uri TEXT NOT NULL,
    body TEXT NOT NULL,
    revocation_count INTEGER NOT NULL
        CHECK (typeof(revocation_count) = 'integer' AND revocation_count >= 0),
    c_revoked INTEGER NOT NULL CHECK (c_revoked IN (0, 1))
)"""
_LOG = """CREATE TABLE revocations (
    target TEXT NOT NULL PRIMARY KEY CHECK (typeof(target) = 'text' AND length(target) > 0)
) WITHOUT ROWID"""
_SCHEMA = {("table", "registry", _STATE), ("table", "revocations", _LOG)}


def _id(value: str) -> None:
    if type(value) is not str or not value.strip() or "\0" in value:
        raise ValueError("Недопустимый идентификатор лабораторного реестра или цели")
    value.encode("utf-8")


def _record(record: dict[str, str]) -> tuple[str, ...]:
    if type(record) is not dict or record.keys() != set(_FIELDS):
        raise ValueError("Некорректный эталон лабораторной выдачи")
    fields = tuple(record[key] for key in _FIELDS)
    for value in fields:
        if type(value) is not str:
            raise ValueError("Поля эталона должны быть строками")
        value.encode("utf-8")
    _id(fields[0])
    return fields


def _connect(path: Path, *, reader: bool) -> sqlite3.Connection:
    mode, timeout = ("ro", _READER_TIMEOUT) if reader else ("rw", _WRITER_TIMEOUT)
    return sqlite3.connect(
        f"{path.as_uri()}?mode={mode}", uri=True, isolation_level=None, timeout=timeout,
    )


def _read_state(db: sqlite3.Connection, rid: str) -> tuple[dict[str, str], int, bool]:
    # Этот запрос берёт снимок и блокировку: одного BEGIN для этого мало.
    schema = set(db.execute("SELECT type, name, sql FROM sqlite_master WHERE sql IS NOT NULL"))
    # В WAL писатель может подтвердить отзыв до окончания старой выдачи.
    if db.execute("PRAGMA journal_mode").fetchone() != ("delete",):
        raise RuntimeError("Лабораторный реестр требует режим журнала SQLite DELETE")
    if schema != _SCHEMA or db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
        raise RuntimeError("Повреждён или неизвестен формат лабораторного реестра")
    rows = db.execute("SELECT * FROM registry LIMIT 2").fetchall()
    if len(rows) != 1:
        raise RuntimeError("Некорректное состояние лабораторного реестра")
    singleton, stored_rid, object_id, title, source_uri, body, count, c_revoked = rows[0]
    if singleton != 1 or stored_rid != rid:
        raise RuntimeError("Идентификатор лабораторного реестра не совпадает")
    record = dict(zip(_FIELDS, (object_id, title, source_uri, body)))
    _record(record)
    actual = db.execute("""
        SELECT (SELECT count(*) FROM revocations),
               EXISTS(SELECT 1 FROM revocations WHERE target = ?)
    """, (object_id,)).fetchone()
    if actual != (count, c_revoked):
        raise RuntimeError("Журнал отзывов не согласован с состоянием реестра")
    return record, count, bool(c_revoked)


def create(path: str | os.PathLike, *, independent: dict[str, str]) -> str:
    """Зарезервировать новый файл и вернуть RID только после инициализации."""
    fields = _record(independent)
    path = Path(path).absolute()
    rid = uuid4().hex
    # На Windows доступ определяется ACL защищённого каталога. Не удаляем
    # зарезервированный файл даже при сбое инициализации.
    os.close(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600))
    with closing(_connect(path, reader=False)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA synchronous=EXTRA")
        if db.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
            raise RuntimeError("Для инициализации нужен журнал SQLite в режиме DELETE")
        db.execute("BEGIN EXCLUSIVE")
        db.execute(_STATE)
        db.execute(_LOG)
        db.execute("INSERT INTO registry VALUES (1, ?, ?, ?, ?, ?, 0, 0)", (rid, *fields))
        db.commit()
    return rid


def revoke(path: str | os.PathLike, rid: str, target: str) -> None:
    """Локально зафиксировать отзыв; обычный возврат подтверждает COMMIT."""
    _id(rid)
    _id(target)
    with closing(_connect(Path(path).absolute(), reader=False)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA synchronous=EXTRA")
        # В DELETE это ждёт окончания уже начатой выдачи, даже при повторе ID.
        db.execute("BEGIN EXCLUSIVE")
        _read_state(db, rid)
        inserted = db.execute("INSERT INTO revocations VALUES (?) ON CONFLICT(target) DO NOTHING", (target,))
        if inserted.rowcount == 1:
            db.execute("""
                UPDATE registry SET revocation_count = revocation_count + 1,
                                    c_revoked = c_revoked OR object_id = ?
                WHERE singleton = 1
            """, (target,))
        db.commit()


@contextmanager
def release(path: str | os.PathLike, rid: str):
    """Держать снимок до выхода: None до отзывов, затем только C или {}."""
    _id(rid)
    with closing(_connect(Path(path).absolute(), reader=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        record, count, c_revoked = _read_state(db, rid)
        yield ({} if c_revoked else record) if count else None
