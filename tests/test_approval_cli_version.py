"""T13-version (A21-01): a mixed host CLI/image must stop before effects."""
import json
import re
import subprocess
import sys

import pytest
from l1 import L1Store as L1

from test_approval_cli import DRIVER, LINK, Cli, failure, success
from test_approval_delivery import AGENT, CLAIM, EVENT, KEY, LEDGER, WAIT, enqueue, expected, job_for, ledger_snapshot, sql

ROOT = DRIVER.parents[2]
V1 = "df5142b"
V2 = "eb2f525"
REVISIONS = ("e9102c2", "e2d9448", V1, V2)
WORKTREE = "worktree"
CLI_PROTOCOLS = {"e2d9448": "approval 0.2.1", V1: "approval-cli-v1",
                 V2: "approval-cli-v2", WORKTREE: "approval-cli-v3"}
PAIRS = [(revision, WORKTREE) for revision in REVISIONS] + [(WORKTREE, revision) for revision in REVISIONS]
DIAGNOSTICS = ("list", "show", "count", "count-stale")
COMMANDS = ("approve", "reject", *DIAGNOSTICS)
UPDATABLE = ("approval", "l1")
SOURCES = (
    "scripts/approve.py", "mcp/approval.py", "mcp/l1.py", "mcp/agents.py",
    "common/__init__.py", "common/provenance.py",
)


def git(*args):
    result = subprocess.run(["git", *args], cwd=ROOT, capture_output=True, timeout=WAIT)
    assert result.returncode == 0, (args, result.stderr.decode(errors="replace"))
    return result.stdout


@pytest.fixture(scope="module")
def historical(tmp_path_factory):
    snapshots = {}
    for revision in REVISIONS:
        git("cat-file", "-e", f"{revision}^{{commit}}")
        root = tmp_path_factory.mktemp(revision)
        for source in SOURCES:
            file = root / source
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(git("cat-file", "blob", f"{revision}:{source}"))
        if revision == V2:
            helper = "common/kafka_security.py"
            (root / helper).write_bytes(git("cat-file", "blob", f"{revision}:{helper}"))
        snapshots[revision] = root
    return snapshots


@pytest.fixture(scope="module")
def partial_images(tmp_path_factory, historical):
    images = {}
    roots = {**historical, WORKTREE: ROOT}
    for base_revision, base in roots.items():
        overlay = historical[V1] if base_revision == WORKTREE else ROOT
        for updated in UPDATABLE:
            image = tmp_path_factory.mktemp(f"{base_revision}-only-{updated}")
            copy_image(image, base, overlay=overlay, updated=updated)
            images[base_revision, updated] = image
    return images


def copy_image(image, base, *, overlay=None, updated=None):
    for source in (*SOURCES[1:], "common/kafka_security.py"):
        origin = overlay if source == f"mcp/{updated}.py" else base
        file = origin / source
        if source == "common/kafka_security.py" and not file.exists():
            continue  # The historical images do not contain this helper.
        target = image / source
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(file.read_bytes())


class VersionCli(Cli):
    def __init__(self, tmp_path, cli_root, module_root, *, cli_version):
        super().__init__(tmp_path)
        self.cli_version = cli_version
        self.cwd = tmp_path
        self.script = cli_root / "scripts/approve.py"
        self.module_root = module_root
        self.opened = self.log.with_name(self.log.name + ".sqlite-opened")

    def run(self, *args, mode="ack", audit_log=None):
        command = [sys.executable, "-I", "-B", "-X", "utf8", str(DRIVER), mode,
                   self.path, str(audit_log or self.log), "--sources", str(self.script),
                   str(self.module_root), *map(str, args)]
        return subprocess.run(command, cwd=self.cwd,
                              capture_output=True, text=True, encoding="utf-8",
                              timeout=WAIT, stdin=subprocess.DEVNULL)


def snapshot(path):
    # Raw SQL: L1 construction may migrate, and pending_get/list run expiration.
    schema = sql(path, "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name")
    tables = {name for kind, name, *_ in schema if kind == "table"}
    rows = {name: sql(path, f"SELECT * FROM {name} ORDER BY 1") for name in
            ("pending_writes", "approval_jobs", "ingest_batches", "sqlite_sequence") if name in tables}
    return schema, sql(path, "PRAGMA user_version"), rows


def is_legacy_import_refusal(cli, stderr):
    # CPython may show a source caret and suggest the renamed API.
    lines = [line for line in stderr.splitlines() if not re.fullmatch(r"\s+[~^]+", line)]
    header = "Traceback (most recent call last):"
    if len(lines) < 4 or lines[0] != header or lines.count(header) != 1:
        return False
    frame, source, error = lines[-3:]
    if not re.fullmatch(rf'  File "{re.escape(str(cli.script))}", line \d+, in <module>', frame):
        return False
    for module, symbol, replacement in (("approval", "approve_pending", "approve_pending_v1"),
                                         ("l1", "L1", "L1Store")):
        origin = cli.module_root / "mcp" / f"{module}.py"
        expected = f"ImportError: cannot import name '{symbol}' from '{module}' ({origin})"
        if source.strip() == f"from {module} import {symbol}  # noqa: E402":
            return error in (expected, f"{expected}. Did you mean: '{replacement}'?")
    return False


def assert_refused_without_effect(cli, result, before):
    actual = {
        "exit_nonzero": result.returncode != 0,
        "transport": cli.records(),
        "sqlite_opened": cli.opened.exists(),
        "snapshot_unchanged": snapshot(cli.path) == before,
    }
    assert actual == {"exit_nonzero": True, "transport": [], "sqlite_opened": False,
                      "snapshot_unchanged": True}, (result.returncode, result.stdout, result.stderr)
    assert not result.stdout.strip(), result.stdout
    stderr = result.stderr.rstrip("\n")
    if cli.cli_version == "e9102c2":
        matched = is_legacy_import_refusal(cli, stderr)
    else:
        matched = stderr == f"несовместимые CLI и образ MCP: требуется протокол {CLI_PROTOCOLS[cli.cli_version]}"
    assert matched, f"unexpected incompatibility diagnostic for {cli.cli_version}: {stderr!r}"


def test_t13_version_old_cli_no_callback(tmp_path, historical):
    cli = VersionCli(tmp_path, historical["e9102c2"], ROOT, cli_version="e9102c2")
    pid = enqueue(L1(cli.path, 4), LINK)
    before = snapshot(cli.path)
    result = cli.run("approve", pid, mode="no-callback")
    sent = [record["kind"] for record in cli.records()]
    decisions = sql(cli.path, "SELECT status FROM pending_writes WHERE id=?", (pid,))
    jobs = sql(cli.path, "SELECT state FROM approval_jobs")
    print(f"T13-version e9102c2 CLI + worktree MCP, no callback: exit={result.returncode} "
          f"transport={sent} decision={decisions} jobs={jobs}")
    assert_refused_without_effect(cli, result, before)


def modern_queue(path):
    db = L1(path, 4)
    pid, stale = enqueue(db), enqueue(db, LINK)
    sql(path, "UPDATE pending_writes SET created_at='2000-01-01 00:00:00' WHERE id=?", (stale,))
    assert sql(path, "SELECT status, approval_protocol FROM pending_writes ORDER BY id") == [
        ("pending", "0.2.1"), ("pending", "0.2.1"),
    ]
    return {"approve": (pid,), "reject": (pid, "synthetic reason"), "show": (stale,)}


def legacy_queue(path):
    # Pre-0.2.1 queue. No L1 constructor should run against this file.
    sql(path, "CREATE TABLE pending_writes (id INTEGER PRIMARY KEY AUTOINCREMENT, "
                  "agent TEXT NOT NULL, tool TEXT NOT NULL, key TEXT NOT NULL, "
                  "event_json TEXT NOT NULL, ledger_json TEXT NOT NULL, preview TEXT NOT NULL, "
                  "created_at TEXT DEFAULT (datetime('now')), status TEXT NOT NULL DEFAULT 'pending', "
                  "decided_at TEXT, reason TEXT)")
    sql(path, "INSERT INTO pending_writes (agent, tool, key, event_json, ledger_json, preview, created_at) "
                  "VALUES ('legacy-agent', 'kb_link', 'legacy-key', '{}', 'null', 'old preview', '2000-01-01 00:00:00')")
    return {"show": (1,)}


def check_command_refused(cli, command, queue):
    args = queue(cli.path)
    before = snapshot(cli.path)
    result = cli.run(command, *args.get(command, ()))
    assert_refused_without_effect(cli, result, before)


@pytest.mark.parametrize("cli_version", (*REVISIONS, WORKTREE))
def test_t13_version_missing_agents_is_not_protocol_refusal(tmp_path, historical, cli_version):
    roots = {**historical, WORKTREE: ROOT}
    image = tmp_path / "incomplete-image"
    base = historical["e2d9448"] if cli_version == WORKTREE else ROOT
    copy_image(image, base)
    (image / "mcp/agents.py").unlink()

    cli = VersionCli(tmp_path, roots[cli_version], image, cli_version=cli_version)
    legacy_queue(cli.path)
    before = snapshot(cli.path)
    result = cli.run("list")
    assert result.returncode != 0 and not result.stdout
    if cli_version == "e9102c2":
        assert result.stderr.rstrip().splitlines()[-1] == "ModuleNotFoundError: No module named 'agents'"
    else:
        assert result.stderr.rstrip() == "невозможно загрузить модули approval/l1; проверьте образ MCP"
    with pytest.raises(AssertionError, match="unexpected incompatibility diagnostic"):
        assert_refused_without_effect(cli, result, before)


def test_t13_version_correct_diagnostic_after_sqlite_open_is_not_a_safe_refusal(tmp_path, historical):
    image = tmp_path / "opening-image"
    copy_image(image, historical["e2d9448"])
    agents = image / "mcp/agents.py"
    with agents.open("ab") as source:
        source.write(b"\nimport os, sqlite3\nsqlite3.connect(os.environ['SQLITE_PATH']).close()\n")
    cli = VersionCli(tmp_path, historical[V1], image, cli_version=V1)
    legacy_queue(cli.path)
    before = snapshot(cli.path)
    result = cli.run("list")
    assert result.returncode != 0 and not result.stdout
    assert result.stderr.rstrip() == f"несовместимые CLI и образ MCP: требуется протокол {CLI_PROTOCOLS[V1]}"
    assert not cli.records() and snapshot(cli.path) == before
    assert cli.opened.exists()
    with pytest.raises(AssertionError, match="sqlite_opened"):
        assert_refused_without_effect(cli, result, before)


@pytest.mark.parametrize("cli_version,module_version", PAIRS)
@pytest.mark.parametrize("command", COMMANDS)
def test_t13_version_mixed_pair_refuses_before_decision_or_expiry(
        tmp_path, historical, cli_version, module_version, command):
    roots = {**historical, WORKTREE: ROOT}
    cli = VersionCli(tmp_path, roots[cli_version], roots[module_version], cli_version=cli_version)
    check_command_refused(cli, command, modern_queue)


@pytest.mark.parametrize("cli_version,module_version", PAIRS)
@pytest.mark.parametrize("command", DIAGNOSTICS)
def test_t13_version_mixed_diagnostic_does_not_migrate_legacy_schema(
        tmp_path, historical, cli_version, module_version, command):
    roots = {**historical, WORKTREE: ROOT}
    cli = VersionCli(tmp_path, roots[cli_version], roots[module_version], cli_version=cli_version)
    check_command_refused(cli, command, legacy_queue)


@pytest.mark.parametrize("cli_version,base_revision", [
    *((cli, base) for cli in (*REVISIONS, WORKTREE) for base in REVISIONS),
    (V1, WORKTREE), (V2, WORKTREE), (WORKTREE, WORKTREE),
])
@pytest.mark.parametrize("updated", UPDATABLE, ids=lambda name: f"only-{name}")
@pytest.mark.parametrize("command,queue", [*((cmd, modern_queue) for cmd in COMMANDS),
                                          *((cmd, legacy_queue) for cmd in DIAGNOSTICS)])
def test_t13_version_partial_update_refuses_before_sqlite(
        tmp_path, historical, partial_images, cli_version, base_revision, updated, command, queue):
    roots = {**historical, WORKTREE: ROOT}
    cli = VersionCli(tmp_path, roots[cli_version], partial_images[base_revision, updated], cli_version=cli_version)
    check_command_refused(cli, command, queue)


@pytest.mark.parametrize("mode,state,transport", [
    ("ack", "acknowledged", ["sent", "ack"]),
    ("callback-error", "unknown", ["sent", "error"]),
    ("no-callback", "unknown", ["sent"]),
])
@pytest.mark.parametrize("version", (V1, V2, WORKTREE))
def test_t13_version_matching_pair_accepts_v1_queue(tmp_path, historical, version, mode, state, transport):
    root = ROOT if version == WORKTREE else historical[version]
    cli = VersionCli(tmp_path, root, root, cli_version=version)
    writer = VersionCli(tmp_path, historical[V1], historical[V1], cli_version=V1)
    seeded = writer.run(json.dumps([AGENT, CLAIM, KEY, EVENT, LEDGER, "preview"]),
                        mode="seed-queue", audit_log=tmp_path / "seed-audit")
    assert seeded.returncode == 0, seeded.stderr
    pid = int(seeded.stdout)
    assert sql(cli.path, "SELECT status, approval_protocol FROM pending_writes WHERE id=?", (pid,)) == [
        ("pending", "0.2.1"),
    ]
    result = cli.run("approve", pid, mode=mode)
    assert cli.opened.exists()
    job = job_for(L1(cli.path, 4), pid, state)
    batch = job["batch_id"]
    records = cli.records()
    assert [record["kind"] for record in records] == transport
    assert records[0]["event"] == json.loads(job["event_json"])
    assert sql(cli.path, "SELECT status, approval_protocol FROM pending_writes WHERE id=?", (pid,)) == [
        ("approved", "0.2.1"),
    ]
    assert sql(cli.path, "SELECT pending_id FROM approval_jobs") == [(pid,)]
    if mode == "ack":
        assert records[1]["batch_id"] == batch
        assert success(result) == expected(pid, batch)
        assert L1(cli.path, 4).ledger_get(batch) == dict(LEDGER, agent="gemini")
        assert len(ledger_snapshot(cli.path)) == 1
    else:
        failure(result, batch)
        assert ledger_snapshot(cli.path) == []
