"""Автономный контракт допуска восстановленного среза Personal 0.4.0.

Хранитель доверенный, вне восстанавливаемого контура и его резервных копий.
Вызов read_control каждый раз выдаёт свежий согласованный снимок, а не кэш
или манифест самой копии. Целостность, происхождение и полнота обоих входов —
допущения, не вывод проверок. Модуль не открывает данные и не мигрирует их.
"""

from collections.abc import Callable
from dataclasses import dataclass


class RecoveryDenied(ValueError):
    pass


# (Партиция, следующее смещение), строго по возрастанию номера партиции.
Offsets = tuple[tuple[int, int], ...]


@dataclass(frozen=True)
class Stream:
    cluster_id: str
    topic_id: str
    topic_name: str


@dataclass(frozen=True)
class Tail:
    """Границы полуоткрытые; required_end — засвидетельствованный минимум конца.

    available — непересекающиеся интервалы фактически доступных событий
    по возрастанию позиции, а не просто low/high Kafka.
    Метки lineage должны различаться при усечении с повторным занятием позиций;
    способ получить такое доказательство на Kafka здесь не реализован.
    """

    partition: int
    required_end: int
    log_start: int
    log_end: int
    available: tuple[tuple[int, int], ...]
    expected_lineage: str
    observed_lineage: str


@dataclass(frozen=True)
class Ban:
    position: int
    event_id: str
    operation: str
    target_id: str
    policy_version: str
    fingerprint: str


@dataclass(frozen=True)
class BanPrefix:
    """Вся эпоха с позиции 1; position=0 означает доказанный пустой префикс."""

    epoch: str
    position: int
    entries: tuple[Ban, ...]


@dataclass(frozen=True)
class Registry:
    """Операции с неизвестным результатом или частичным эффектом; None — нет сверки."""

    registry_id: str
    generation: int
    unresolved_operations: tuple[str, ...] | None


@dataclass(frozen=True)
class Projection:
    """Отпечаток всего среза и инвентарь ID в области сверки.

    present_ids включает ID, представленные через производные объекты этой
    проекции. ID цели — устойчивый ID объекта/инкарнации, не имя для показа.
    """

    fingerprint: str
    next_offsets: Offsets
    present_ids: frozenset[str]
    applied_deletions: frozenset[str]
    unresolved_operations: tuple[str, ...] | None


@dataclass(frozen=True)
class RecoveryCut:
    """Один поток и одна граница для обеих проекций; bans — применённый префикс."""

    neo4j: Projection
    clickhouse: Projection
    stream: Stream
    bans: BanPrefix | None
    registry: Registry


@dataclass(frozen=True)
class Control:
    """Независимый эталон допустимого среза и свежих наблюдений.

    Хвосты засвидетельствованы именно для stream, а applied_deletions — полный
    накопленный набор подтверждённых удалений, не сбрасываемый сменой эпохи.
    """

    neo4j_fingerprint: str
    clickhouse_fingerprint: str
    stream: Stream
    next_offsets: Offsets
    tails: tuple[Tail, ...]
    bans: BanPrefix | None
    applied_deletions: frozenset[str]
    registry: Registry


def _token(value: object) -> bool:
    return type(value) is str and bool(value.strip())


def _index(value: object) -> bool:
    return type(value) is int and value >= 0


def _pairs(value: object) -> bool:
    return type(value) is tuple and all(
        type(item) is tuple and len(item) == 2 and all(map(_index, item)) for item in value
    )


def _check_offsets(offsets: Offsets) -> None:
    if not _pairs(offsets) or not offsets or any(a[0] >= b[0] for a, b in zip(offsets, offsets[1:])):
        raise RecoveryDenied("неверные следующие смещения Kafka")


def _check_tail(tail: Tail, next_offset: int) -> None:
    error = "не доказан непрерывный хвост Kafka"
    if (not all(map(_index, (tail.required_end, tail.log_start, tail.log_end)))
            or not tail.log_start <= next_offset <= tail.required_end <= tail.log_end
            or not _token(tail.expected_lineage) or not _token(tail.observed_lineage)
            or tail.expected_lineage != tail.observed_lineage or not _pairs(tail.available)):
        raise RecoveryDenied(error)
    cursor, previous_end = next_offset, tail.log_start
    for start, end in tail.available:
        if not previous_end <= start < end <= tail.log_end or start > cursor:
            raise RecoveryDenied(error)
        cursor, previous_end = max(cursor, end), end
    if cursor != tail.log_end:
        raise RecoveryDenied(error)


def _check_prefix(prefix: BanPrefix | None) -> BanPrefix:
    error = "не доказан непрерывный префикс запретов"
    if (type(prefix) is not BanPrefix or not _token(prefix.epoch) or not _index(prefix.position)
            or type(prefix.entries) is not tuple or len(prefix.entries) != prefix.position):
        raise RecoveryDenied(error)
    seen = set()
    for position, event in enumerate(prefix.entries, 1):
        if (type(event) is not Ban or not _index(event.position) or event.position != position
                or not all(map(_token, (event.event_id, event.operation, event.target_id,
                                        event.policy_version, event.fingerprint)))
                or event.operation not in ("erase", "revoke") or event.event_id in seen):
            raise RecoveryDenied(error)
        seen.add(event.event_id)
    return prefix


def _ids(value: object) -> bool:
    return type(value) is frozenset and all(map(_token, value))


def _check_quiescent(unresolved: tuple[str, ...] | None) -> None:
    if type(unresolved) is not tuple or unresolved:
        raise RecoveryDenied("не исключены неопределённые или частичные операции")


def _check_registry(registry: Registry) -> None:
    if type(registry) is not Registry or not _token(registry.registry_id) or not _index(registry.generation):
        raise RecoveryDenied("не доказано поколение реестра")
    _check_quiescent(registry.unresolved_operations)


def _check_against(cut: RecoveryCut, control: Control) -> None:
    _check_registry(cut.registry)
    _check_registry(control.registry)
    if cut.registry != control.registry:
        raise RecoveryDenied("не совпадают ID или поколение реестра")
    if (type(cut.stream) is not Stream or type(control.stream) is not Stream
            or not all(map(_token, (cut.stream.cluster_id, cut.stream.topic_id, cut.stream.topic_name,
                                    control.stream.cluster_id, control.stream.topic_id, control.stream.topic_name)))
            or cut.stream != control.stream):
        raise RecoveryDenied("не совпадает источник Kafka")

    _check_offsets(control.next_offsets)
    for projection, fingerprint in ((cut.neo4j, control.neo4j_fingerprint),
                                    (cut.clickhouse, control.clickhouse_fingerprint)):
        if (type(projection) is not Projection or not _token(projection.fingerprint)
                or not _token(fingerprint) or projection.fingerprint != fingerprint):
            raise RecoveryDenied("не совпадает содержимое проекции")
        _check_quiescent(projection.unresolved_operations)
        _check_offsets(projection.next_offsets)
        if projection.next_offsets != control.next_offsets:
            raise RecoveryDenied("не совпадают следующие смещения Kafka")

    if (type(control.tails) is not tuple
            or not all(type(tail) is Tail and _index(tail.partition) for tail in control.tails)
            or tuple(tail.partition for tail in control.tails) != tuple(p for p, _ in control.next_offsets)):
        raise RecoveryDenied("не совпадают партиции хвоста Kafka")
    for tail, (_, next_offset) in zip(control.tails, control.next_offsets):
        _check_tail(tail, next_offset)

    applied_bans = _check_prefix(cut.bans)
    expected_bans = _check_prefix(control.bans)
    if applied_bans != expected_bans:
        raise RecoveryDenied("не совпадает префикс запретов")

    if not _ids(control.applied_deletions):
        raise RecoveryDenied("нет контрольного множества применённых удалений")
    deletions = control.applied_deletions | {
        event.target_id for event in expected_bans.entries if event.operation == "erase"
    }
    for projection in (cut.neo4j, cut.clickhouse):
        if (not _ids(projection.applied_deletions) or not _ids(projection.present_ids)
                or projection.applied_deletions != deletions or not deletions.isdisjoint(projection.present_ids)):
            raise RecoveryDenied("откат удаления или неполное свидетельство его применения")


def _read_control(read: Callable[[], Control | None]) -> Control:
    error = "нет актуального контрольного свидетельства"
    try:
        control = read()
    except Exception:
        raise RecoveryDenied(error) from None
    if type(control) is not Control:
        raise RecoveryDenied(error)
    return control


def check_recovery_cut(cut: RecoveryCut, read_control: Callable[[], Control | None]) -> None:
    """Отказать через RecoveryDenied либо завершиться без открытия данных.

    Вызывать с закрытыми чтением и внешними эффектами под внешним барьером.
    Вызывающий удерживает барьер, защищающий срез и условия допуска, до самого
    открытия. При изменении свидетельства начать сверку заново. Успех не билет,
    который можно сохранить и предъявить после снятия барьера.
    """
    if type(cut) is not RecoveryCut:
        raise RecoveryDenied("нет восстановленного среза")
    control = _read_control(read_control)
    _check_against(cut, control)

    latest = _read_control(read_control)
    error = "контрольное свидетельство изменилось или непригодно"
    try:
        _check_against(cut, latest)
    except RecoveryDenied:
        raise RecoveryDenied(error) from None
    if latest != control:
        raise RecoveryDenied(error)
