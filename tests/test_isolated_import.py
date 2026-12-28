"""I22: ordinary import and the embedding preflight, without real clients."""

import importlib.util
import io
import json
import logging
import re
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[1]
INGEST_TOPIC = "graphrag.ingest.v1"
QUALITY = {"chunk_id": "synthetic-existing-chunk", "quality": "tiny"}
OLLAMA = "http://ollama.invalid"
MODEL = "bge-m3"
DIGEST = "a" * 64


@pytest.fixture
def offline_cli(monkeypatch, tmp_path):
    trace = []
    records = []

    class Producer:
        def __init__(self, _config):
            trace.append("Producer")
            self.callbacks = []

        def produce(self, topic, *, key, value, callback):
            trace.append("produce")
            records.append((topic, key, value))
            self.callbacks.append(callback)

        def poll(self, _timeout):
            trace.append("poll")

        def flush(self, _timeout):
            trace.append("flush")
            for callback in self.callbacks:
                callback(None, None)
            self.callbacks.clear()
            return 0

    monkeypatch.setitem(sys.modules, "confluent_kafka", SimpleNamespace(Producer=Producer))
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "synthetic.invalid:29092")
    monkeypatch.setenv("BL_KAFKA_TLS_DIR", str(tmp_path / "unused-tls"))
    # bl-inject has no isolation flag. The upsert-only restriction is unconditional.
    monkeypatch.delenv("BL_PERSONAL_ISOLATED", raising=False)
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(ROOT))  # Also undo inject.py's sys.path insertion.

    def run(script, *args):
        path = ROOT / "scripts" / script
        monkeypatch.setattr(sys, "argv", [str(path), *args])
        try:
            runpy.run_path(str(path), run_name="__main__")
        except SystemExit as exc:
            return exc.code
        return 0

    return run, trace, records


def _upsert(name):
    return {
        "op": "upsert",
        "source": {"uri": f"synthetic://i22/{name}"},
        "chunks": [{"text": f"Synthetic note: {name}"}],
    }


def _write_jsonl(path, *events):
    path.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    return str(path)


def _assert_no_import_success(code, trace, records, output):
    assert (code not in (0, None), trace, records) == (True, [], []), (
        f"import did not fail before the first Kafka effect: {code=}, {trace=}, {output=}"
    )
    assert not re.search(r"\bbatch_id[\"']?\s*[:=]", output.out + "\n" + output.err, re.IGNORECASE)
    assert "Опубликовано." not in output.out


@pytest.mark.parametrize("options", [("--dry-run",), ()], ids=["dry-run", "publish"])
def test_ordinary_import_rejects_chunk_quality_before_producer(offline_cli, tmp_path, capsys, options):
    run, trace, records = offline_cli
    path = _write_jsonl(tmp_path / "events.jsonl", _upsert("first"), {
        **_upsert("second"), "chunk_quality": [QUALITY],
    })

    code = run("inject.py", "--file", path, *options)
    output = capsys.readouterr()

    assert (code not in (0, None), trace, records) == (True, [], []), (
        f"mixed JSONL did not fail before the first Kafka effect: {code=}, {trace=}, {output=}"
    )
    assert "chunk_quality" in output.err


@pytest.mark.parametrize("options", [("--dry-run",), ()], ids=["dry-run", "publish"])
@pytest.mark.parametrize("kind", ["Entity", "", None], ids=["entity", "empty", "null"])
def test_ordinary_import_rejects_delete_kind_before_producer(offline_cli, tmp_path, capsys, options, kind):
    run, trace, records = offline_cli
    path = _write_jsonl(tmp_path / "events.jsonl", _upsert("first"), {
        **_upsert("second"), "delete_kind": kind,
    })

    code = run("inject.py", "--file", path, *options)
    _assert_no_import_success(code, trace, records, capsys.readouterr())


@pytest.mark.parametrize("options", [("--dry-run",), ()], ids=["dry-run", "publish"])
@pytest.mark.parametrize("text", ["", " \t\n\n  ", "// heading\n \t// another comment\n\n"],
                         ids=["empty", "whitespace", "comments"])
def test_ordinary_import_rejects_file_without_events(offline_cli, tmp_path, capsys, options, text):
    run, trace, records = offline_cli
    path = tmp_path / "events.jsonl"
    path.write_text(text, encoding="utf-8")

    code = run("inject.py", "--file", str(path), *options)
    _assert_no_import_success(code, trace, records, capsys.readouterr())


def _unicode_upsert(name, field, value):
    event = _upsert(name)
    if field == "title":
        event["source"]["title"] = value
    else:
        event["chunks"][0]["metadata"] = {"label": value}
    return event


@pytest.mark.parametrize("options", [("--dry-run",), ()], ids=["dry-run", "publish"])
@pytest.mark.parametrize("field", ["title", "nested-label"])
def test_ordinary_import_rejects_unpaired_surrogate_before_any_effect(offline_cli, tmp_path, capsys, options, field):
    run, trace, records = offline_cli
    first = "i22-first-private"
    second = "i22-second-private"
    marker = "i22-value-private"
    path = _write_jsonl(tmp_path / "events.jsonl", _upsert(first),
                        _unicode_upsert(second, field, marker + "\ud800"))
    assert rb"\ud800" in Path(path).read_bytes().splitlines()[1]

    try:
        code = run("inject.py", "--file", path, *options)
    except UnicodeEncodeError:
        output = capsys.readouterr()
        pytest.fail(f"uncaught UnicodeEncodeError: {trace=}, sent={len(records)}, stdout={bool(output.out)}",
                    pytrace=False)
    output = capsys.readouterr()
    _assert_no_import_success(code, trace, records, output)
    assert type(code) is int and code != 0
    assert output.out == "", "invalid input must not produce a success summary or dry-run preview"
    assert re.search(r"\bстрока\s+2\b", output.err, re.IGNORECASE)
    assert all(value not in output.err.lower() for value in (first, second, marker, r"\ud800", "traceback"))
    assert not re.search(r"Проверено:|Сухой прогон|Опубликовано\.", output.err, re.IGNORECASE)


@pytest.mark.parametrize("options", [("--dry-run",), ()], ids=["dry-run", "publish"])
def test_ordinary_import_accepts_paired_surrogates_as_utf8(offline_cli, tmp_path, capsys, options):
    run, trace, records = offline_cli
    first = _unicode_upsert("first", "title", "First \U0001f642")
    second = _unicode_upsert("second", "nested-label", "Second \U0001f680")
    path = _write_jsonl(tmp_path / "events.jsonl", first, second)
    lines = Path(path).read_bytes().splitlines()
    assert rb"\ud83d\ude42" in lines[0] and rb"\ud83d\ude80" in lines[1]

    assert run("inject.py", "--file", path, *options) == 0
    output = capsys.readouterr()
    assert output.err == ""
    if options:
        assert first["source"]["title"] in output.out
        assert trace == records == []
    else:
        assert trace == ["Producer", "produce", "poll", "produce", "poll", "flush"]
        ((topic1, key1, value1), (topic2, key2, value2)) = records
        assert topic1 == topic2 == INGEST_TOPIC
        assert isinstance(value1, bytes) and isinstance(value2, bytes)
        assert b"First \xf0\x9f\x99\x82" in value1 and b"Second \xf0\x9f\x9a\x80" in value2
        event1, event2 = (json.loads(value.decode("utf-8")) for value in (value1, value2))
        assert event1["source"]["title"] == first["source"]["title"]
        assert event2["chunks"][0]["metadata"] == second["chunks"][0]["metadata"]
        for key, event, original in ((key1, event1, first), (key2, event2, second)):
            assert event["source"]["uri"] == original["source"]["uri"]
            assert key == event["source"]["source_id"].encode("ascii")
        assert key1 != key2


@pytest.fixture
def strict_cli(offline_cli, monkeypatch):
    run, trace, records = offline_cli

    def run_with_streams(*args, stdout_encoding="utf-8", stderr_encoding="utf-8"):
        out_bytes, err_bytes = io.BytesIO(), io.BytesIO()
        with (
            io.TextIOWrapper(out_bytes, encoding=stdout_encoding, errors="strict", write_through=True) as stdout,
            io.TextIOWrapper(err_bytes, encoding=stderr_encoding, errors="strict", write_through=True) as stderr,
            monkeypatch.context() as streams,
        ):
            streams.setattr(sys, "stdout", stdout)
            streams.setattr(sys, "stderr", stderr)
            code = run("inject.py", *args)
            output = SimpleNamespace(out=out_bytes.getvalue().decode(stdout_encoding),
                                     err=err_bytes.getvalue().decode(stderr_encoding))
        return code, output

    return run_with_streams, trace, records


@pytest.mark.parametrize("encoding", ["cp1251", "utf-8"])
def test_ordinary_import_renders_valid_surrogate_pair_in_dry_run(strict_cli, tmp_path, encoding):
    run, trace, records = strict_cli
    title = "Первый \U0001f642"
    first = _unicode_upsert("first", "title", title)
    path = _write_jsonl(tmp_path / "events.jsonl", first, _upsert("second"))
    pair = r"\ud83d\ude42"
    assert pair.encode("ascii") in Path(path).read_bytes().splitlines()[0]

    code, output = run("--file", path, "--dry-run", stdout_encoding=encoding)

    assert code == 0
    assert trace == records == []
    assert output.err == ""
    assert "Traceback" not in output.out
    summary, brace, body = output.out.partition("{")
    assert "Проверено:" in summary and "Сухой прогон" in summary
    preview = brace + body
    source = json.loads(preview)["source"]
    assert source["uri"] == first["source"]["uri"] and source["title"] == title
    if encoding == "cp1251":
        assert pair in preview.lower()
    else:
        assert title in preview


@pytest.mark.parametrize("options", [("--dry-run",), ()], ids=["dry-run", "publish"])
def test_ordinary_import_warns_about_unicode_relation_on_cp1251_stderr(strict_cli, tmp_path, options):
    run, trace, records = strict_cli
    external = "i22-external-\U0001f642"
    relation = {"from": "i22-from", "rel": "USES", "to": external}
    # Keep the emoji out of the first event's preview: only stderr is under test.
    second = {**_upsert("second"), "relations": [relation]}
    path = _write_jsonl(tmp_path / "events.jsonl", _upsert("first"), second)

    code, output = run("--file", path, *options, stderr_encoding="cp1251")

    assert code == 0, output.err
    assert not re.search(r"некорректные данные|битый JSON|traceback", output.err, re.IGNORECASE)
    assert re.search(r"предупреждение[^\n]*строка\s+2\b[^\n]*\bUSES\b[^\n]*"
                     r"i22-external-(?:\\u0001f642|\\ud83d\\ude42|U\+1f642)[^\n]*вне этой партии",
                     output.err, re.IGNORECASE)
    if options:
        assert trace == records == []
    else:
        assert trace[0] == "Producer" and len(records) == 2
        assert json.loads(records[1][2])["relations"] == [relation]


@pytest.mark.parametrize("options", [("--dry-run",), ()], ids=["dry-run", "publish"])
def test_ordinary_import_rejects_raw_invalid_utf8_on_second_line(offline_cli, tmp_path, capsys, options):
    run, trace, records = offline_cli
    first, second, marker = "i22-first-private", "i22-second-private", "i22-raw-byte-private"
    path = tmp_path / "events.jsonl"
    valid = json.dumps(_upsert(first)).encode("utf-8")
    invalid = json.dumps(_unicode_upsert(second, "title", marker + "<bad-byte>")).encode("utf-8")
    path.write_bytes(valid + b"\n" + invalid.replace(b"<bad-byte>", b"\xff", 1) + b"\n")

    code = run("inject.py", "--file", str(path), *options)

    output = capsys.readouterr()
    _assert_no_import_success(code, trace, records, output)
    assert type(code) is int and code != 0
    assert output.out == ""
    assert re.search(r"\bстрока\s+2\b", output.err, re.IGNORECASE)
    assert "utf-8" in output.err.lower()
    assert all(value not in output.err.lower()
               for value in (first, second, marker, r"\xff", r"\udcff", "traceback"))
    assert not re.search(r"Проверено:|Сухой прогон|Опубликовано\.", output.err, re.IGNORECASE)


@pytest.fixture(params=[False, True], ids=["plain", "among-comments"])
def clean_import_file(request, tmp_path):
    event = _upsert("first")
    path = tmp_path / "events.jsonl"
    text = json.dumps(event) + "\n"
    if request.param:
        text = "// heading\n\n" + text + " \t// trailing comment\n"
    path.write_text(text, encoding="utf-8")
    return event, str(path)


def test_ordinary_import_dry_run_accepts_clean_upsert(offline_cli, clean_import_file, capsys):
    run, trace, records = offline_cli
    event, path = clean_import_file

    assert run("inject.py", "--file", path, "--dry-run") == 0
    assert event["source"]["uri"] in capsys.readouterr().out
    assert trace == records == []


def test_ordinary_import_reports_its_batch_without_advising_verify_sh(offline_cli, clean_import_file, capsys):
    run, trace, records = offline_cli
    source, path = clean_import_file

    assert run("inject.py", "--file", path) == 0
    output = capsys.readouterr()
    ((topic, key, value),) = records
    event = json.loads(value)
    assert trace[0] == "Producer" and "flush" in trace
    assert topic == INGEST_TOPIC and key == event["source"]["source_id"].encode()
    assert event["op"] == "upsert" and event["source"]["uri"] == source["source"]["uri"]
    assert event["chunks"][0]["text"] == source["chunks"][0]["text"]
    assert "chunk_quality" not in event
    assert event["batch_id"] and f"batch_id={event['batch_id']}" in output.out
    assert re.search(r"не созда[её]т запись в (?:реестре|журнале) MCP", output.out, re.IGNORECASE)
    assert re.search(r"\bпроверьте\b[^.!?\n]*\bв\s+том\s+же\s+проекте\b", output.out, re.IGNORECASE)
    assert "verify.sh" not in (output.out + output.err).lower()


def test_quality_apply_still_emits_service_field(offline_cli, monkeypatch):
    run, _, records = offline_cli
    updates = []
    ch = SimpleNamespace(
        query=lambda _sql: SimpleNamespace(result_rows=[(QUALITY["chunk_id"], "ok", "tiny note")]),
        command=lambda _sql, *, parameters: updates.append(parameters),
    )
    monkeypatch.setitem(sys.modules, "db", SimpleNamespace(DB=lambda: SimpleNamespace(ch=ch)))

    old_level = logging.root.manager.disable  # quality_apply silences logging in its CLI.
    try:
        assert run("quality_apply.py", "--apply") == 0
    finally:
        logging.disable(old_level)

    ((topic, key, value),) = records
    event = json.loads(value)
    assert (topic, key, event["op"]) == (INGEST_TOPIC, b"quality-apply", "upsert")
    assert event["chunk_quality"] == [QUALITY]
    assert updates == [{"q": QUALITY["quality"], "ids": [QUALITY["chunk_id"]]}]


@pytest.fixture
def digest_probe(monkeypatch, tmp_path):
    requests = []

    def get(url, **_kwargs):
        requests.append(url)
        return SimpleNamespace(json=lambda: {"models": [{"name": f"{MODEL}:latest", "digest": DIGEST}]})

    monkeypatch.setitem(sys.modules, "httpx", SimpleNamespace(get=get))
    monkeypatch.chdir(tmp_path)
    # Use a fresh copy so other tests' imports cannot supply the actual httpx client.
    spec = importlib.util.spec_from_file_location("common.embeddings", ROOT / "common" / "embeddings.py")
    embeddings = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(embeddings)
    return embeddings.check_model_digest, requests


def _set_digest(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("EMBED_MODEL_DIGEST", raising=False)
    else:
        monkeypatch.setenv("EMBED_MODEL_DIGEST", value)


@pytest.mark.parametrize("value", [None, "", " \t "], ids=["missing", "empty", "blank"])
def test_isolated_digest_is_required_before_any_request(digest_probe, monkeypatch, value):
    check, requests = digest_probe
    monkeypatch.setenv("BL_PERSONAL_ISOLATED", "1")
    _set_digest(monkeypatch, value)

    with pytest.raises((RuntimeError, ValueError), match="EMBED_MODEL_DIGEST"):
        check(OLLAMA, MODEL)
    assert requests == []


@pytest.mark.parametrize("value", [None, "", " \t "], ids=["missing", "empty", "blank"])
def test_legacy_digest_is_optional_without_isolation(digest_probe, monkeypatch, caplog, value):
    check, requests = digest_probe
    monkeypatch.delenv("BL_PERSONAL_ISOLATED", raising=False)
    _set_digest(monkeypatch, value)

    with caplog.at_level(logging.WARNING):
        check(OLLAMA, MODEL)
    assert requests == []
    assert any("EMBED_MODEL_DIGEST" in record.message for record in caplog.records)


@pytest.mark.parametrize("matches", [True, False], ids=["match", "mismatch"])
def test_isolated_digest_is_compared_to_model_tags(digest_probe, monkeypatch, matches):
    check, requests = digest_probe
    monkeypatch.setenv("BL_PERSONAL_ISOLATED", "1")
    _set_digest(monkeypatch, DIGEST if matches else "b" * 64)

    if matches:
        check(OLLAMA, MODEL)
    else:
        with pytest.raises((RuntimeError, ValueError), match="EMBED_MODEL_DIGEST"):
            check(OLLAMA, MODEL)
    assert requests == [f"{OLLAMA}/api/tags"]
