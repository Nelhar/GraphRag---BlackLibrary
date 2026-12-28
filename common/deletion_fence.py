"""Единый SQLite-барьер для обеих проекций на локальном томе.

Все писатели используют один путь к реестру и одни файлы блокировок на том же
локальном томе. Реестр нельзя копировать, подменять или восстанавливать при
работающих писателях; файлы блокировок нельзя удалять или подменять.
"""

from collections.abc import Callable, Mapping
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path
import sqlite3
from threading import local
import time
from uuid import uuid4


_PROJECTIONS = {"neo4j": 1, "clickhouse": 2}
_BOTH = 3


class StaleBeforeClaim(RuntimeError):
    """Older local generation, no reservation or partial effect for this op_id."""


def _file_id(path):
    try:
        info = path.stat()
    except OSError as exc:
        raise RuntimeError("Файл реестра барьера недоступен") from exc
    return info.st_dev, info.st_ino


def _wait_lock_path(path, bit):
    return path.with_name(f'{path.name}.wait-{bit}')


@contextmanager
def _connect(path, *, timeout=5.0):
    try:
        with closing(sqlite3.connect(
            f"{path.as_uri()}?mode=rw", uri=True, isolation_level=None, timeout=timeout,
        )) as db:
            db.execute("PRAGMA synchronous=FULL")
            mode, = db.execute("PRAGMA journal_mode").fetchone()
            if mode not in {"delete", "persist", "truncate", "wal"}:
                raise RuntimeError("Недопустимый режим журнала барьера")
            yield db
    except sqlite3.Error as exc:
        raise RuntimeError("Реестр барьера недоступен или исход транзакции неизвестен") from exc


class Fence:
    peer_timeout = 30.0
    claim_timeout = 0.0

    @classmethod
    def create(cls, path) -> None:
        """Явно и эксклюзивно зарезервировать новый файл, затем создать схему."""
        path = Path(path).absolute()
        with path.open("xb"):
            pass
        for bit in _PROJECTIONS.values():
            with _wait_lock_path(path, bit).open('xb'):
                pass
        # При ошибке инициализации файл остаётся; обычное открытие его не чинит.
        with _connect(path) as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("""
                CREATE TABLE fence_state (
                    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
                    registry_id TEXT NOT NULL,
                    generation INTEGER NOT NULL
                        CHECK (typeof(generation) = 'integer' AND generation >= 0),
                    pending_op TEXT,
                    claim TEXT
                )
            """)
            db.execute("""
                CREATE TABLE deletion_operations (
                    op_id TEXT PRIMARY KEY NOT NULL,
                    generation INTEGER NOT NULL,
                    digest TEXT NOT NULL,
                    applied INTEGER NOT NULL CHECK (applied IN (0, 1, 2, 3))
                )
            """)
            db.execute("""
                CREATE TABLE arrivals (
                    op_id TEXT NOT NULL, digest TEXT NOT NULL,
                    partition_id INTEGER NOT NULL, position INTEGER NOT NULL,
                    projection INTEGER NOT NULL CHECK (projection IN (1,2)),
                    nonce TEXT, seen_peer TEXT, deadline REAL,
                    CHECK ((nonce IS NULL) = (deadline IS NULL)),
                    PRIMARY KEY (op_id, digest, partition_id, position, projection)
                )
            """)
            db.execute("""
                CREATE TABLE rendezvous (
                    op_id TEXT PRIMARY KEY NOT NULL, generation INTEGER NOT NULL, digest TEXT NOT NULL,
                    partition_id INTEGER NOT NULL, position INTEGER NOT NULL,
                    neo4j_nonce TEXT NOT NULL, clickhouse_nonce TEXT NOT NULL
                )
            """)
            db.execute('CREATE INDEX rendezvous_generation ON rendezvous (generation)')
            db.execute("INSERT INTO fence_state VALUES (1, ?, 0, NULL, NULL)", (uuid4().hex,))
            db.commit()

    def __init__(self, path):
        self._path = Path(path).absolute()
        self._file_id = _file_id(self._path)
        self._delivery = local()
        with self._open() as db:
            registry_id, _, _, _ = self._read_state(db)
            # Не открываем реестр прежнего формата для записи и не мигрируем его.
            db.execute('SELECT generation, op_id FROM rendezvous LIMIT 0')
            db.execute('SELECT deadline FROM arrivals LIMIT 0')
            if not isinstance(registry_id, str) or not registry_id:
                raise RuntimeError("Идентификатор реестра барьера отсутствует")
            self._registry_id = registry_id

    @contextmanager
    def _open(self, *, timeout=5.0):
        if _file_id(self._path) != self._file_id:
            raise RuntimeError("Файл реестра барьера подменён")
        with _connect(self._path, timeout=timeout) as db:
            if _file_id(self._path) != self._file_id:
                raise RuntimeError("Файл реестра барьера подменён")
            yield db

    @staticmethod
    def _read_state(db):
        row = db.execute("""
            SELECT registry_id, generation, pending_op, claim FROM fence_state WHERE singleton = 1
        """).fetchone()
        if row is None:
            raise RuntimeError("Нет состояния реестра барьера")
        return row

    def _state(self, db):
        registry_id, generation, pending_op, claim = self._read_state(db)
        if registry_id != self._registry_id:
            raise RuntimeError("Идентификатор реестра барьера изменился")
        return generation, pending_op, claim

    def _snapshot_token(self, generation):
        return f"{self._registry_id}:{generation}"

    def snapshot(self) -> str:
        with self._open() as db:
            generation, pending_op, claim = self._state(db)
            if claim is not None or pending_op is not None:
                raise RuntimeError("Снимок доступен только в покое")
            return self._snapshot_token(generation)

    @contextmanager
    def _wait_lock(self, bit):
        # Отдельный пустой SQLite-файл на роль: BEGIN IMMEDIATE берёт
        # блокировку ОС даже без записи страниц. Закрытие/выход процесса
        # снимает её. Захват и проверка только под главным BEGIN IMMEDIATE.
        path = _wait_lock_path(self._path, bit)
        with closing(sqlite3.connect(
            f'{path.as_uri()}?mode=rw', uri=True, isolation_level=None, timeout=0,
        )) as lock:
            try:
                lock.execute('BEGIN IMMEDIATE')
            except sqlite3.OperationalError as exc:
                if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                    raise
                yield False
            else:
                yield True

    @staticmethod
    def _meeting(db, op_id):
        return db.execute('''
            SELECT generation, digest, partition_id, position, neo4j_nonce, clickhouse_nonce
            FROM rendezvous WHERE op_id = ?
        ''', (op_id,)).fetchone()

    @staticmethod
    def _forget_unclaimed_arrivals(db, generation):
        db.execute('DELETE FROM arrivals')
        # Подтверждённая позиция уже захваченной операции переживает смену
        # поколения: по ней проверяется повтор после завершения.
        db.execute('''
            DELETE FROM rendezvous WHERE generation = ? AND NOT EXISTS (
                SELECT 1 FROM deletion_operations WHERE op_id = rendezvous.op_id
            )
        ''', (generation,))

    @staticmethod
    def _clear_waiter(db, bit, nonce):
        db.execute('''
            UPDATE arrivals SET nonce = NULL, seen_peer = NULL, deadline = NULL
            WHERE projection = ? AND nonce = ?
        ''', (bit, nonce))

    def _register_waiter(self, db, bit, record, nonce, deadline, generation):
        with self._wait_lock(bit) as free:
            if not free:
                raise RuntimeError('Проекция уже ожидает в другом вызове')
        # Сохраняем историю для crossed, но ни одна старая запись этой роли
        # не может наследовать её следующую блокировку.
        db.execute('''
            UPDATE arrivals SET nonce = NULL, seen_peer = NULL, deadline = NULL
            WHERE projection = ? AND nonce IS NOT NULL
        ''', (bit,))
        db.execute('''
            INSERT INTO arrivals VALUES (?, ?, ?, ?, ?, ?, NULL, ?)
            ON CONFLICT DO UPDATE SET nonce = excluded.nonce, seen_peer = NULL, deadline = excluded.deadline
        ''', (*record, bit, nonce, deadline))
        op_id, digest, partition, _ = record
        crossed = db.execute('''
            SELECT 1 FROM arrivals
            WHERE projection = ? AND (op_id != ? OR digest != ?) AND partition_id != ?
              AND NOT EXISTS (SELECT 1 FROM rendezvous WHERE generation = ?)
            LIMIT 1
        ''', (_BOTH ^ bit, op_id, digest, partition, generation)).fetchone() is not None
        if crossed:
            self._forget_unclaimed_arrivals(db, generation)
            db.execute('UPDATE fence_state SET generation = generation + 1 WHERE singleton = 1')
        db.commit()
        if crossed:
            raise StaleBeforeClaim('Встречные команды в разных партициях; поколение устарело до захвата')

    def _confirm_peer(self, db, held, locked, bit, record, nonce, generation):
        arrivals = {role: (current, seen, deadline) for role, current, seen, deadline in db.execute('''
            SELECT projection, nonce, seen_peer, deadline FROM arrivals
            WHERE op_id = ? AND digest = ? AND partition_id = ? AND position = ?
        ''', record)}
        own, seen, own_deadline = arrivals.get(bit, (None, None, None))
        if own != nonce:
            raise RuntimeError('Ожидание проекции заменено другим вызовом')
        if not locked and not held.enter_context(self._wait_lock(bit)):
            raise RuntimeError('Проекция уже ожидает в другом вызове')
        peer_bit = _BOTH ^ bit
        peer, peer_seen, peer_deadline = arrivals.get(peer_bit, (None, None, None))
        if seen != peer:
            db.execute('UPDATE arrivals SET seen_peer = ? WHERE projection = ? AND nonce = ?', (peer, bit, nonce))
        if peer is not None and peer_seen == nonce:
            # Под главным lock проверяем пересечение именно этих вызовов.
            # Общий монотонный час читаем после обеих проб, у самой записи пары.
            with self._wait_lock(peer_bit) as free:
                now = time.monotonic()
                if free:
                    self._clear_waiter(db, peer_bit, peer)
                elif now < own_deadline and now < peer_deadline:
                    op_id, digest, partition, position = record
                    pair = (nonce, peer) if bit == 1 else (peer, nonce)
                    meeting = (generation, digest, partition, position, *pair)
                    db.execute('''
                        INSERT INTO rendezvous VALUES (?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT DO UPDATE SET neo4j_nonce = excluded.neo4j_nonce,
                                                  clickhouse_nonce = excluded.clickhouse_nonce
                    ''', (op_id, *meeting))
                    self._clear_waiter(db, bit, nonce)
                    self._clear_waiter(db, peer_bit, peer)
                    return meeting
            db.execute('UPDATE arrivals SET seen_peer = NULL WHERE projection = ? AND nonce = ?', (bit, nonce))
        return None

    def await_peer(self, projection, permit, partition, position):
        """Согласовать позицию Kafka перед apply в том же потоке и Fence."""
        bit = _PROJECTIONS[projection]
        tickets = self._delivery.__dict__
        tickets.pop(projection, None)
        op_id, token, digest = (permit[key] for key in ('op_id', 'generation', 'digest'))
        coordinates = (partition, position)
        if any(type(value) is not int or not 0 <= value < 2**63 for value in coordinates):
            raise RuntimeError('Некорректная позиция Kafka')
        record = (op_id, digest, *coordinates)
        nonce = uuid4().hex
        registered = locked = False
        deadline = time.monotonic() + self.peer_timeout
        with ExitStack() as held:
            while True:
                with self._open() as db:
                    db.execute('BEGIN IMMEDIATE')
                    generation, pending, claim = self._state(db)
                    meeting = self._meeting(db, op_id)
                    known = db.execute('SELECT generation, digest FROM deletion_operations WHERE op_id = ?',
                                       (op_id,)).fetchone()
                    if known is not None:
                        # После первого захвата позиция уже устойчива; новый
                        # вызов может продолжить только точную доставку.
                        if (token, digest) != (self._snapshot_token(known[0]), known[1]):
                            raise RuntimeError('Конфликт идентификатора операции удаления')
                        if meeting is None:
                            raise RuntimeError('Встреча не подтверждена')
                        if meeting[:4] != (*known, *coordinates):
                            raise RuntimeError('Позиция не совпадает с подтверждённой встречей')
                        # Участник уже состоявшейся встречи получает билет даже
                        # во время первого эффекта. Новый вызов ждёт снятия claim.
                        if claim is None or nonce == meeting[4 if bit == 1 else 5]:
                            tickets[projection] = (projection, op_id, token, meeting)
                            return
                    elif claim is None and pending is None:
                        if token != self._snapshot_token(generation):
                            registry, _, counter = token.partition(':')
                            if (registry == self._registry_id and counter.isascii() and counter.isdecimal()
                                    and len(counter) <= 19 and str(int(counter)) == counter and int(counter) < generation):
                                raise StaleBeforeClaim('Устаревшее поколение до захвата')
                            raise RuntimeError('Неизвестный реестр или поколение удаления')
                        if meeting is not None:
                            if meeting[:4] != (generation, digest, *coordinates):
                                raise RuntimeError('Позиция не совпадает с подтверждённой встречей')
                            if nonce == meeting[4 if bit == 1 else 5]:
                                tickets[projection] = (projection, op_id, token, meeting)
                                return
                        if not registered:
                            live = time.monotonic() < deadline
                            self._register_waiter(db, bit, record, nonce if live else None,
                                                  deadline if live else None, generation)
                            if live:
                                # Сначала COMMIT nonce, затем захват его роли
                                # под новым BEGIN IMMEDIATE. Даже автоматический
                                # откат SQL не оставит lock под старым nonce.
                                registered = True
                                continue
                        else:
                            meeting = self._confirm_peer(db, held, locked, bit, record, nonce, generation)
                            locked = True
                            if meeting is not None:
                                db.commit()
                                tickets[projection] = (projection, op_id, token, meeting)
                                return
                    expired = not time.monotonic() < deadline
                    if expired and registered:
                        self._clear_waiter(db, bit, nonce)
                    db.commit()
                if expired:
                    raise RuntimeError('Обе проекции не подтвердили готовность; offset не зафиксирован')
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(0.05, remaining))

    @contextmanager
    def _claim_transaction(self, op_id):
        deadline = time.monotonic() + self.claim_timeout
        blocked = None
        while True:
            remaining = deadline - time.monotonic()
            if blocked is not None and remaining <= 0:
                raise RuntimeError(blocked)
            sqlite_timeout = max(0.0, remaining)
            if op_id is not None and self.claim_timeout == 0:
                # Последний опрос второй проекции может совпасть с захватом.
                # Даём SQLite завершить короткую транзакцию, но не ждём claim.
                sqlite_timeout = 0.05
            with self._open(timeout=sqlite_timeout) as db:
                db.execute("BEGIN IMMEDIATE")
                generation, pending_op, current_claim = self._state(db)
                if current_claim is not None:
                    blocked = "Действие уже захвачено или его исход неизвестен"
                elif pending_op is not None and pending_op != op_id:
                    blocked = "Другая операция удаления ещё не завершена"
                else:
                    # После допуска транзакцию и её COMMIT не повторяем.
                    yield db, generation, pending_op
                    return
            # Закрытие соединения откатило читающую транзакцию: владелец
            # может завершить действие, пока конкурент ждёт.
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(blocked)
            time.sleep(min(0.05, remaining))

    def apply(self, projection: str, permit: Mapping | None, effect: Callable[[], object]) -> bool:
        """Вызвать синхронный эффект после захвата; False — подтверждённый повтор.

        Исключение из эффекта не снимает захват, даже если результат неизвестен.
        """
        if not isinstance(projection, str) or projection not in _PROJECTIONS:
            raise RuntimeError("Неизвестная проекция")
        if not callable(effect):
            raise RuntimeError("Эффект должен быть вызываемым")
        op_id = token = digest = None
        authorized_meeting = None
        if permit is not None:
            if not isinstance(permit, Mapping):
                raise RuntimeError("Некорректное разрешение на удаление")
            op_id, token, digest = (permit.get(key) for key in ("op_id", "generation", "digest"))
            if not all(isinstance(value, str) and value for value in (op_id, token, digest)):
                raise RuntimeError("Некорректное разрешение на удаление")
            ticket = self._delivery.__dict__.pop(projection, None)
            if ticket is None or ticket[:3] != (projection, op_id, token) or ticket[3][1] != digest:
                raise RuntimeError('Нет допуска текущего вызова к позиции Kafka')
            authorized_meeting = ticket[3]

        bit = _PROJECTIONS[projection]
        claim = uuid4().hex
        applied = 0
        with self._claim_transaction(op_id) as (db, generation, pending_op):
            if op_id is not None:
                previous = db.execute("""
                    SELECT generation, digest, applied FROM deletion_operations WHERE op_id = ?
                """, (op_id,)).fetchone()
                bound_generation = generation if previous is None else previous[0]
                if (authorized_meeting[:2] != (bound_generation, digest)
                        or self._meeting(db, op_id) != authorized_meeting):
                    raise RuntimeError('Нет допуска на подтверждённой позиции Kafka')
                if previous is None:
                    if pending_op is not None or token != self._snapshot_token(generation):
                        raise RuntimeError("Разрешение не соответствует текущему поколению")
                    db.execute("""
                        INSERT INTO deletion_operations VALUES (?, ?, ?, 0)
                    """, (op_id, generation, digest))
                else:
                    original_generation, original_digest, applied = previous
                    if (token, digest) != (self._snapshot_token(original_generation), original_digest):
                        raise RuntimeError("Конфликт идентификатора операции удаления")
                    if pending_op is None:
                        if applied != _BOTH or original_generation >= generation:
                            raise RuntimeError("Неизвестное состояние операции удаления")
                        return False
                    if generation != original_generation or applied not in (1, 2):
                        raise RuntimeError("Неизвестное состояние операции удаления")
                    if applied & bit:
                        return False
                # Перед CAS сверяем всю запись в той же транзакции, включая пару nonce.
                if self._meeting(db, op_id) != authorized_meeting:
                    raise RuntimeError('Подтверждённая встреча изменилась до захвата')
            changed = db.execute("""
                UPDATE fence_state SET claim = ?, pending_op = ?
                WHERE singleton = 1 AND registry_id = ? AND generation = ?
                    AND claim IS NULL AND pending_op IS ?
            """, (claim, op_id, self._registry_id, generation, pending_op))
            if changed.rowcount != 1:
                raise RuntimeError("Не удалось захватить действие")
            db.commit()

        # Повторно открываем именно текущий файл после COMMIT. Внешний эффект
        # вызывается только после подтверждения захвата и закрытия соединения.
        with self._open() as db:
            if self._state(db) != (generation, op_id, claim):
                raise RuntimeError("Не удалось подтвердить устойчивый захват")
            if op_id is not None and self._meeting(db, op_id) != authorized_meeting:
                raise RuntimeError('Не удалось подтвердить встречу после захвата')
        effect()

        # Короткая транзакция конкурента может занять SQLite, но не может забрать
        # захват. Финализация ждёт эту блокировку, не вызывая эффект повторно.
        with self._open() as db:
            db.execute("BEGIN IMMEDIATE")
            if self._state(db) != (generation, op_id, claim):
                raise RuntimeError("Захват изменился до завершения действия")
            if op_id is not None:
                changed = db.execute("""
                    UPDATE deletion_operations SET applied = ?
                    WHERE op_id = ? AND generation = ? AND digest = ? AND applied = ?
                """, (applied | bit, op_id, generation, digest, applied))
                if changed.rowcount != 1:
                    raise RuntimeError("Не удалось завершить удаление в проекции")
            finished = op_id is None or (applied | bit) == _BOTH
            if finished:
                # После смены поколения ни одна старая отметка уже не пригодна.
                self._forget_unclaimed_arrivals(db, generation)
            changed = db.execute("""
                UPDATE fence_state SET claim = NULL, pending_op = ?, generation = generation + ?
                WHERE singleton = 1 AND registry_id = ? AND generation = ?
                    AND claim = ? AND pending_op IS ?
            """, (None if finished else op_id, int(finished), self._registry_id, generation, claim, op_id))
            if changed.rowcount != 1:
                raise RuntimeError("Не удалось завершить захваченное действие")
            db.commit()
        return True
