"""D22-02/03: отказ до захвата Neo4j и подтверждённая безопасная DLQ."""

import json
import logging
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from common.deletion_fence import Fence
from test_batch_order import _load_worker
from test_deletion_worker import KEY, _Message, _Run


_PRIVATE = "synthetic-private-d22"
_RELATION = {"from": f"{_PRIVATE}-from", "to": f"{_PRIVATE}-to", "rel": "USES"}
_AGENT = "synthetic-agent"


@pytest.fixture
def projection(tmp_path, monkeypatch):
    path = tmp_path / "fence.sqlite3"
    Fence.create(path)
    fence = Fence(path)
    initial = fence.snapshot()
    apply = Mock(wraps=fence.apply)
    monkeypatch.setattr(fence, "apply", apply)

    run = _Run(monkeypatch, "neo4j", [])
    neo = _load_worker("worker_neo4j")
    run.worker.fence = fence
    run.worker.prepare_batch = neo.prepare_batch
    run.worker.process_batch = neo.process_batch

    tx = Mock(spec=["run"])
    tx.run.side_effect = lambda query, **params: (
        Mock(**{"single.return_value": {"ids": params["ids"]}})
        if query == neo._EXISTING_IDS else None
    )

    def write(effect):
        missing = effect(tx)
        run.completed.append("neo4j-ack")
        return missing

    @contextmanager
    def session():
        yield SimpleNamespace(execute_write=write)

    driver = Mock(return_value=SimpleNamespace(session=session))
    monkeypatch.setattr(neo, "driver", driver)
    monkeypatch.setattr(neo, "_dlq_producer", lambda: run.producer)
    monkeypatch.setattr(neo, "embedder", Mock(side_effect=AssertionError("Связям не нужны эмбеддинги")))
    return SimpleNamespace(
        run=run, path=path, initial=initial, apply=apply, driver=driver, tx=tx, neo=neo,
    )


def _enqueue(run, body, *, escaped=True):
    # Python принимает одиночный суррогат в escape JSON; UTF-8 сериализация
    # фикстуры _Run не пропустила бы эти данные до настоящего Worker.run.
    raw = json.dumps(body, ensure_ascii=escaped).encode("ascii" if escaped else "utf-8")
    run.consumer.messages.append(_Message(raw, 0))


def _ack_on_flush(run, *, acknowledge=True):
    run.producer.produce.side_effect = None

    def flush(_timeout):
        assert run.consumer.commits == [], "Позиция зафиксирована до ACK от DLQ"
        if acknowledge:
            run.producer.produce.call_args.kwargs["callback"](None, None)
            run.completed.append("dlq-ack")
        return 0  # Даже при пустой очереди `flush` без callback не является ACK.

    run.producer.flush.side_effect = flush


def _assert_rejected_before_claim(projection):
    assert (projection.apply.call_count, projection.driver.call_count) == (0, 0), (
        "Вызовы Fence.apply и драйвера Neo4j"
    )
    assert Fence(projection.path).snapshot() == projection.initial
    assert projection.run.consumer.closed
    assert projection.run.consumer.polled == [0]


def _dlq_record(run):
    run.producer.produce.assert_called_once()
    assert run.producer.flush.called, "DLQ не дождалась подтверждения"
    record = run.producer.produce.call_args
    assert record.args[0] == run.worker.dlq_topic
    dlq = json.loads(record.kwargs["value"].decode("utf-8"))
    assert dlq["failure"]["worker"] == "neo4j"
    assert isinstance(dlq["failure"]["last_error"], str) and dlq["failure"]["last_error"].strip()
    return record, dlq


@pytest.mark.parametrize("agent", [None, _AGENT], ids=["no-agent", "with-agent"])
@pytest.mark.parametrize(
    "props", ["not-a-map", ["not-a-map"], 0, False, "", []],
    ids=["str", "list", "zero", "false", "empty-str", "empty-list"],
)
def test_non_map_props_rejected_before_neo4j_claim(projection, props, agent):
    run = projection.run
    event = {"op": "upsert", "batch_id": "synthetic-props", "relations": [{**_RELATION, "props": props}]}
    if agent is not None:
        event["agent"] = agent
    _enqueue(run, event)
    _ack_on_flush(run)

    error = run.run()

    _assert_rejected_before_claim(projection)
    _dlq_record(run)
    assert error is None, error
    assert run.consumer.commits == [(1, ("dlq-ack",))]


def _assert_relation_written(projection, relation, agent):
    run = projection.run
    error = run.run()
    assert error is None, error
    projection.apply.assert_called_once()
    projection.driver.assert_called_once()
    assert Fence(projection.path).snapshot() != projection.initial
    [row] = next(
        call.kwargs["rows"] for call in projection.tx.run.call_args_list
        if call.args[0] == projection.neo._MERGE_RELATIONS
    )
    assert {key: row[key] for key in ("from", "rel", "to")} == {
        key: relation[key] for key in ("from", "rel", "to")
    }
    # Cypher coalesce подставляет пустую карту только для null.
    props = relation.get("props")
    expected_props = {} if props is None else props
    match_props = row.get("props")
    create_props = row.get("create_props")
    assert ({} if match_props is None else match_props) == expected_props
    assert ({} if create_props is None else create_props) == {
        **expected_props, **({"created_by": agent} if agent is not None else {}),
    }
    run.assert_no_dlq()
    assert run.consumer.commits == [(1, ("neo4j-ack",))]


@pytest.mark.parametrize("agent", [None, _AGENT], ids=["no-agent", "with-agent"])
@pytest.mark.parametrize("with_props", [True, False], ids=["map", "omitted"])
@pytest.mark.parametrize("escaped", [False, True], ids=["utf8", "escaped-pair"])
def test_valid_unicode_relation_is_written(projection, agent, with_props, escaped):
    relation = {**_RELATION, "to": "узел-🌍"}
    if with_props:
        relation["props"] = {"свойство-🚀": "значение-🌍"}
    event = {"op": "upsert", "batch_id": "партия-🌍", "relations": [relation]}
    if agent is not None:
        event["agent"] = agent
    _enqueue(projection.run, event, escaped=escaped)

    _assert_relation_written(projection, relation, agent)


@pytest.mark.parametrize("agent", [None, _AGENT], ids=["no-agent", "with-agent"])
def test_next_with_null_props_is_written(projection, agent):
    relation = {**_RELATION, "rel": "NEXT", "props": None}
    event = {"op": "upsert", "batch_id": "synthetic-next-null", "relations": [relation]}
    if agent is not None:
        event["agent"] = agent
    _enqueue(projection.run, event)

    _assert_relation_written(projection, relation, agent)


def test_worker_enrich_next_is_written_by_neo4j(projection, monkeypatch):
    enrich = _load_worker("worker_enrich")
    publisher = Mock(spec=["produce", "flush"])
    publisher.flush.return_value = 0
    monkeypatch.setattr(enrich, "producer", lambda: publisher)
    monkeypatch.setattr(enrich, "target", lambda: {})
    monkeypatch.setattr(enrich, "_neighbours", lambda _source_id, _indices: {})
    enrich.process_batch([{
        "op": "upsert", "batch_id": "synthetic-enrich-next",
        "source": {"source_id": "synthetic-source"},
        "chunks": [
            {"chunk_id": f"synthetic-chunk-{i}", "index": i, "text": "Синтетический текст"}
            for i in range(2)
        ],
    }])

    publisher.produce.assert_called_once()
    raw = publisher.produce.call_args.kwargs["value"]
    event = json.loads(raw)
    relation = {"from": "synthetic-chunk-0", "rel": "NEXT", "to": "synthetic-chunk-1", "props": None}
    assert event["agent"] == "enrich"
    assert event["relations"] == [relation]
    projection.run.consumer.messages.append(_Message(raw, 0))

    _assert_relation_written(projection, relation, "enrich")


@pytest.mark.parametrize("acknowledge", [True, False], ids=["ack", "missing-ack"])
@pytest.mark.parametrize("location", ["value", "key", "batch-id", "batch-id-with-correlation"])
def test_invalid_unicode_relation_has_anonymous_dlq_before_offset(projection, caplog, location, acknowledge):
    run = projection.run
    # Отсутствующий rel сам по себе делает связь непригодной: проверяем
    # доставку отказа, даже если его обнаружила подготовка, а не парсер.
    relation = {"from": _RELATION["from"], "to": _RELATION["to"]}
    body = {"op": "upsert", "batch_id": f"{_PRIVATE}-batch", "relations": [relation]}
    if location == "value":
        relation["to"] += "\ud800"
    elif location == "key":
        relation["props"] = {f"{_PRIVATE}-prop\udfff": "value"}
    else:
        body["batch_id"] += "\ud800"
        if location == "batch-id-with-correlation":
            body["correlation_id"] = f"{_PRIVATE}-correlation"
    _enqueue(run, body)
    _ack_on_flush(run, acknowledge=acknowledge)
    caplog.set_level(logging.INFO)

    error = run.run()

    _assert_rejected_before_claim(projection)
    record, dlq = _dlq_record(run)
    # Повторное кодирование проверяет и ключи, и значения JSON: экранировать
    # суррогат, оставив в DLQ исходное содержимое, недостаточно.
    public = json.dumps(dlq, ensure_ascii=False) + caplog.text
    public.encode("utf-8")
    public += repr((record.kwargs.get("key"), record.kwargs.get("headers")))
    assert _PRIVATE not in public
    assert KEY.decode("ascii") not in public
    if acknowledge:
        assert error is None, error
        assert run.consumer.commits == [(1, ("dlq-ack",))]
    else:
        assert run.consumer.commits == []


def test_ordinary_relation_dlq_preserves_valid_unicode(projection, caplog):
    run = projection.run
    relation = {"from": "начало-🌍", "to": "конец-🚀"}  # Нет rel, но Unicode корректен.
    event = {"op": "upsert", "batch_id": "партия-🌍", "relations": [relation]}
    _enqueue(run, event)
    _ack_on_flush(run)

    error = run.run()

    _assert_rejected_before_claim(projection)
    record, dlq = _dlq_record(run)
    assert dlq["batch_id"] == event["batch_id"]
    assert dlq["relations"] == [relation]
    assert record.kwargs["key"].decode("utf-8") == event["batch_id"]
    caplog.text.encode("utf-8")
    assert error is None, error
    assert run.consumer.commits == [(1, ("dlq-ack",))]
