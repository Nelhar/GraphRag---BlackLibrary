"""Только синтетические свидетельства; не стендовые T09/T09a."""

from dataclasses import replace

import pytest
from common.recovery_cut import (
    Ban, BanPrefix, Control, Projection, RecoveryCut, RecoveryDenied, Registry, Stream, Tail, check_recovery_cut,
)


def bans():
    return BanPrefix("epoch-4", 3, (
        Ban(1, "ban-a", "revoke", "document-x", "policy-2", "record-a"),
        Ban(2, "ban-b", "erase", "document-y", "policy-2", "record-b"),
        Ban(3, "ban-c", "revoke", "document-z", "policy-3", "record-c"),
    ))


@pytest.fixture
def recovery():
    cut = RecoveryCut(
        neo4j=Projection("graph-v7", ((0, 3), (2, 8)),
                         frozenset({"document-x"}), frozenset({"document-y", "prior-era"}), ()),
        clickhouse=Projection("index-v7", ((0, 3), (2, 8)),
                              frozenset({"document-x"}), frozenset({"document-y", "prior-era"}), ()),
        stream=Stream("cluster-a", "topic-a", "personal.events"),
        bans=bans(), registry=Registry("registry-a", 7, ()),
    )
    # Эталон не строится из полей восстановленной копии.
    control = Control(
        neo4j_fingerprint="graph-v7", clickhouse_fingerprint="index-v7",
        stream=Stream("cluster-a", "topic-a", "personal.events"),
        next_offsets=((0, 3), (2, 8)),
        tails=(Tail(0, 6, 1, 7, ((1, 2), (3, 5), (5, 7)), "line-a", "line-a"),
               Tail(2, 8, 8, 8, (), "line-b", "line-b")),
        bans=bans(), applied_deletions=frozenset({"prior-era"}), registry=Registry("registry-a", 7, ()),
    )
    return cut, control


def test_matching_projections_are_admissible(recovery):
    cut, control = recovery
    assert check_recovery_cut(cut, lambda: control) is None


@pytest.mark.parametrize("projection", ["neo4j", "clickhouse"])
def test_projection_disagreement_with_control_blocks_admission(recovery, projection):
    cut, control = recovery
    cut = replace(cut, **{projection: replace(getattr(cut, projection), fingerprint="old-projection")})
    with pytest.raises(RecoveryDenied, match="содержимое проекции"):
        check_recovery_cut(cut, lambda: control)


@pytest.mark.parametrize("field", ["cluster_id", "topic_id", "topic_name"])
def test_source_identity_must_match(recovery, field):
    cut, control = recovery
    cut = replace(cut, stream=replace(cut.stream, **{field: "other"}))
    with pytest.raises(RecoveryDenied, match="источник Kafka"):
        check_recovery_cut(cut, lambda: control)


@pytest.mark.parametrize("projection", ["neo4j", "clickhouse"])
@pytest.mark.parametrize("offsets", [((0, 3),), ((0, 3), (2, 8), (3, 0)), ((0, 4), (2, 8)),
                                      ((0, 3), (0, 3), (2, 8)), ((False, 3), (2, 8)),
                                      ((0, 3.0), (2, 8))])
def test_exact_next_offsets_in_each_projection(recovery, projection, offsets):
    cut, control = recovery
    cut = replace(cut, **{projection: replace(getattr(cut, projection), next_offsets=offsets)})
    with pytest.raises(RecoveryDenied, match="следующие смещения"):
        check_recovery_cut(cut, lambda: control)


@pytest.mark.parametrize("patch", [
    {"available": ((3, 4), (5, 7))},     # дыра посередине
    {"available": ((3, 6),)},            # дыра в конце
    {"log_start": 4, "available": ((4, 7),)},  # потерян старт
    {"log_end": 5, "available": ((3, 5),)},    # усечённый, но непрерывный хвост
    {"log_end": 2, "available": ()},   # позиция среза за концом потока
    {"observed_lineage": "rewritten"},  # усечение с повторным использованием offset
], ids=["gap", "lost-end", "lost-start", "truncated", "cut-past-end", "rewritten"])
def test_unavailable_or_truncated_tail_blocks_admission(recovery, patch):
    cut, control = recovery
    control = replace(control, tails=(replace(control.tails[0], **patch), control.tails[1]))
    with pytest.raises(RecoveryDenied, match="хвост Kafka"):
        check_recovery_cut(cut, lambda: control)


@pytest.mark.parametrize("mode", ["missing", "extra", "duplicate"])
def test_tail_evidence_has_exact_partition_set(recovery, mode):
    cut, control = recovery
    first, second = control.tails
    tails = {"missing": (first,), "extra": (*control.tails, replace(second, partition=4)),
             "duplicate": (first, first)}[mode]
    with pytest.raises(RecoveryDenied, match="партиции хвоста"):
        check_recovery_cut(cut, lambda: replace(control, tails=tails))


@pytest.mark.parametrize("mode", ["missing", "stale", "gap", "substituted", "other-epoch", "duplicate"])
def test_restored_bans_need_full_current_prefix(recovery, mode):
    cut, control = recovery
    prefix = cut.bans
    first, middle, last = prefix.entries
    local = {
        "missing": None,
        "stale": replace(prefix, position=2, entries=(first, middle)),
        "gap": replace(prefix, entries=(first, last)),
        "substituted": replace(prefix, entries=(first, replace(middle, fingerprint="replaced"), last)),
        "other-epoch": replace(prefix, epoch="epoch-3"),
        "duplicate": replace(prefix, entries=(first, replace(middle, event_id=first.event_id), last)),
    }[mode]
    with pytest.raises(RecoveryDenied, match="префикс запретов"):
        check_recovery_cut(replace(cut, bans=local), lambda: control)


def test_matching_but_incomplete_prefix_is_not_evidence(recovery):
    cut, control = recovery
    first, _, last = control.bans.entries
    broken = replace(control.bans, entries=(first, last))
    with pytest.raises(RecoveryDenied, match="префикс запретов"):
        check_recovery_cut(replace(cut, bans=broken), lambda: replace(control, bans=broken))


@pytest.mark.parametrize("projection", ["neo4j", "clickhouse"])
@pytest.mark.parametrize("target", ["document-y", "prior-era"])
def test_no_resurrection_even_with_matching_fingerprint_and_receipts(recovery, projection, target):
    cut, control = recovery
    current = getattr(cut, projection)
    reopened = replace(current, present_ids=current.present_ids | {target})
    with pytest.raises(RecoveryDenied, match="откат удаления"):
        check_recovery_cut(replace(cut, **{projection: reopened}), lambda: control)


@pytest.mark.parametrize("projection", ["neo4j", "clickhouse"])
def test_deletion_must_remain_applied_in_both_projections(recovery, projection):
    cut, control = recovery
    incomplete = replace(getattr(cut, projection), applied_deletions=frozenset({"document-y"}))
    with pytest.raises(RecoveryDenied, match="откат удаления"):
        check_recovery_cut(replace(cut, **{projection: incomplete}), lambda: control)


def test_empty_authoritative_prefix_is_allowed_when_replica_matches(recovery):
    cut, control = recovery
    cut = replace(cut, bans=BanPrefix("empty", 0, ()),
                  neo4j=replace(cut.neo4j, applied_deletions=frozenset({"prior-era"})),
                  clickhouse=replace(cut.clickhouse, applied_deletions=frozenset({"prior-era"})))
    control = replace(control, bans=BanPrefix("empty", 0, ()))
    assert check_recovery_cut(cut, lambda: control) is None


@pytest.mark.parametrize("value", [Registry("other-registry", 7, ()), Registry("registry-a", 6, ()),
                                  Registry("registry-a", 7.0, ())])
def test_registry_identity_and_generation_match_external_control(recovery, value):
    cut, control = recovery
    with pytest.raises(RecoveryDenied, match="поколение реестра"):
        check_recovery_cut(replace(cut, registry=value), lambda: control)


@pytest.mark.parametrize("scope", ["neo4j", "clickhouse", "registry", "control"])
@pytest.mark.parametrize("unresolved", [None, ("unknown-result",), ("partial-effect",)])
def test_unknown_or_partial_operations_cannot_open_cut(recovery, scope, unresolved):
    cut, control = recovery
    if scope == "control":
        control = replace(control, registry=replace(control.registry, unresolved_operations=unresolved))
    else:
        cut = replace(cut, **{scope: replace(getattr(cut, scope), unresolved_operations=unresolved)})
    with pytest.raises(RecoveryDenied, match="неопределённые или частичные операции"):
        check_recovery_cut(cut, lambda: control)


def test_fresh_control_is_read_again_before_admission(recovery):
    cut, control = recovery
    reads = []

    def read():
        snapshot = replace(control)
        reads.append(snapshot)
        return snapshot

    assert check_recovery_cut(cut, read) is None
    assert len(reads) == 2


@pytest.mark.parametrize("change", ["late-revoke", "new-tail", "invalid-tail"])
def test_changed_final_control_requires_restart(recovery, change):
    cut, control = recovery
    if change == "late-revoke":
        late = Ban(4, "ban-late", "revoke", "document-y", "policy-4", "record-late")
        latest = replace(control, bans=replace(control.bans, position=4, entries=(*control.bans.entries, late)))
    else:
        first, second = control.tails
        first = (replace(first, log_end=8, available=(*first.available, (7, 8))) if change == "new-tail"
                 else replace(first, log_end=float(first.log_end)))
        latest = replace(control, tails=(first, second))
    snapshots = iter((control, latest))
    with pytest.raises(RecoveryDenied, match="свидетельство изменилось или непригодно"):
        check_recovery_cut(cut, lambda: next(snapshots))


@pytest.mark.parametrize("read_number", [1, 2])
@pytest.mark.parametrize("mode", ["missing", "error"])
def test_loss_of_external_witness_blocks_admission(recovery, read_number, mode):
    cut, control = recovery
    reads = 0

    def read():
        nonlocal reads
        reads += 1
        if reads != read_number:
            return control
        if mode == "error":
            raise TimeoutError("synthetic outage")
        return None

    with pytest.raises(RecoveryDenied, match="нет актуального контрольного свидетельства"):
        check_recovery_cut(cut, read)
    assert reads == read_number
