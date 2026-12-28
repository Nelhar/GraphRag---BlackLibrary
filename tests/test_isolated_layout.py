"""I22-01/04: declarations only; no Compose merge, interpolation or file mounts.

OBS-04-Isolation, «Состав поставки». T01 still has to verify the resolved
sources, image contents, volume ownership, UID mapping and effective grants.
"""

import re
from collections import defaultdict

import pytest
import yaml

from test_role_layout import (
    COMPOSE_VAR, FILES, ROOT, _environment, _forbidden_grants,
    _layout_violations, _mounts,
)

CANDIDATE = "compose.personal-isolated.yaml"
NETWORKS = {
    "kafka": "bus", "neo4j": "graph", "clickhouse": "chunks", "ollama": "embed",
    "mcp": "bus embed", "worker-enrich": "bus", "bl-read": "graph chunks",
    "worker-neo4j": "bus embed graph", "worker-clickhouse": "bus embed chunks",
    "bl-approve": "bus", "bl-operator": "", "bl-maint-diagnose": "", "bl-inject": "bus",
    "kafka-admin": "bus", "kafka-operator": "bus", "kafka-monitor": "bus",
}
TOOLS_ROLES = {
    "bl-operator", "bl-maint-diagnose", "bl-inject", "kafka-admin", "kafka-operator", "kafka-monitor",
}
PYTHON = {
    "mcp": "server.py", "worker-enrich": "worker_enrich.py", "bl-read": "isolated_reader.py",
    "worker-neo4j": "worker_neo4j.py", "worker-clickhouse": "worker_clickhouse.py",
    "bl-approve": "isolated_approval_service.py", "bl-operator": "isolated_cli.py",
    "bl-maint-diagnose": "isolated_cli.py", "bl-inject": "scripts/inject.py",
}
UIDS = {"mcp": 12001, "worker-enrich": 12002, "bl-operator": 12003, "bl-maint-diagnose": 12004,
        "bl-read": 0, "bl-approve": 0}
CHANNELS = {
    "read-mcp": ("bl-read", "mcp"), "read-enrich": ("bl-read", "worker-enrich"),
    "state": ("bl-approve", "mcp"), "editor": ("bl-approve", "mcp"), "admin": ("bl-approve", "mcp"),
    "operator": ("bl-approve", "bl-operator"), "diagnostics": ("bl-approve", "bl-maint-diagnose"),
}
PKI = {
    "kafka": "broker", "mcp": "mcp", "worker-enrich": "enrich", "bl-approve": "approve",
    "worker-neo4j": "neo4j", "worker-clickhouse": "clickhouse", "bl-inject": "publisher",
    "kafka-admin": "admin", "kafka-operator": "operator", "kafka-monitor": "monitor",
}
PROJECTIONS = {"worker-neo4j", "worker-clickhouse"}
FENCE_ACCESS = PROJECTIONS | {"mcp", "bl-approve"}
ISOLATED = PROJECTIONS | {"mcp", "worker-enrich"}
MODEL_CLIENTS = PROJECTIONS | {"mcp"}
TLS = "/run/bl-kafka"
BOOTSTRAP = "kafka:29092"
FENCE = "/fence"
PUBLIC = "/run/bl-delete/public.pem"
PRIVATE = "/run/bl-delete/private.pem"
SCRIPT_BINDS = {"kafka-admin": "kafka_acl.sh", "kafka-operator": "create_topics.sh"}
IMPORT_TARGET = re.compile(r"/(?:import|input|data|run/bl-import)/[\w.-]+\.(?:jsonl|ndjson)")
POSITIVE_INT = re.compile(r"[1-9][0-9]*")
IMAGE = re.compile(r"[A-Za-z0-9_./:@-]+|\$\{I22_(?:[A-Z0-9]+_)*IMAGE(?:_[A-Z0-9]+)*:\?[^${}\r\n]*}")

# Exact raw Compose shell form: both KRaft format and exec use the mounted file.
# No Bash evaluation or Compose dollar expansion in this check.
_KAFKA_STARTUP = '''config=/etc/bl/server.properties
if [[ ! -f /var/lib/kafka/data/meta.properties ]]; then
  contents=$$(ls -A /var/lib/kafka/data && printf .) || exit 1
  test "$$contents" = . || exit 1
  cluster_id=$$(kafka-storage random-uuid)
  kafka-storage format -t "$$cluster_id" -c "$$config"
fi
exec kafka-server-start "$$config"
'''


def _required(var, *, prefix="", suffix=""):
    # Match the raw required expression, not a resolved value or a default.
    return re.compile(re.escape(prefix + "${" + var + ":?") + r"[^${}\r\n]*}" + re.escape(suffix))


def _matches(value, expected):
    if isinstance(expected, re.Pattern):
        if expected is POSITIVE_INT and type(value) is int:
            return value > 0
        return isinstance(value, str) and expected.fullmatch(value) is not None
    if isinstance(expected, tuple):
        return any(_matches(value, choice) for choice in expected)
    return type(value) is type(expected) and value == expected


def _env_contract(role):
    required, optional = {}, {}
    if role in ISOLATED:
        required["BL_PERSONAL_ISOLATED"] = ("1", 1)
    if role in PKI and role in PYTHON:
        required["KAFKA_BOOTSTRAP_SERVERS"] = BOOTSTRAP
        optional["BL_KAFKA_TLS_DIR"] = TLS  # Same path when omitted by the app.
    if role in FENCE_ACCESS:
        required["BL_DELETE_FENCE"] = FENCE + "/authority.db"
    if role in PROJECTIONS:
        required["BL_DELETE_PUBLIC_KEY_FILE"] = PUBLIC
    if role in {"mcp", "worker-enrich"}:
        optional["PACKS_DIR"] = "/packs"
    if role in MODEL_CLIENTS:
        required.update(OLLAMA_URL="http://ollama:11434", EMBED_MODEL="bge-m3",
                        EMBED_DIM=("1024", 1024), EMBED_MODEL_DIGEST=_required("I22_EMBED_MODEL_DIGEST"))
    if role in {"bl-approve", "bl-read"}:
        optional["EMBED_DIM"] = ("1024", 1024)
    if role in {"bl-read", "worker-neo4j"}:
        required.update(NEO4J_URI="bolt://neo4j:7687", NEO4J_USER="neo4j",
                        NEO4J_PASSWORD=_required("I22_NEO4J_PASSWORD"))
    if role in {"bl-read", "worker-clickhouse"}:
        reader = role == "bl-read"
        required.update(CLICKHOUSE_HOST="clickhouse", CLICKHOUSE_USER="bl_reader" if reader else "bl_writer",
                        CLICKHOUSE_PASSWORD=_required("I22_CH_READER_PASSWORD" if reader else "I22_CH_WRITER_PASSWORD"))
        optional.update(CLICKHOUSE_PORT=("8123", 8123), CLICKHOUSE_DB="graphrag")
    if role == "mcp":
        for profile in ("VIEWER", "EDITOR", "ADMIN"):
            key = f"I22_TOKEN_{profile}"
            required[key] = _required(key)
        optional.update(AGENTS_CONFIG="/config/agents.yaml", READ_MODE=("auto", "direct", "kafka"))
    if role == "worker-enrich":
        required["ENRICH_SPEC"] = "/spec/graph_v2.yaml"
    if role == "bl-approve":
        required.update(SQLITE_PATH="/data/l1.db", BL_DELETE_PRIVATE_KEY_FILE=PRIVATE)
    if role == "neo4j":
        required["NEO4J_AUTH"] = _required("I22_NEO4J_PASSWORD", prefix="neo4j/")
        optional["NEO4J_PLUGINS"] = "[]"  # APOC is a local file, not downloaded.
        for key in ("heap_initial__size", "heap_max__size", "pagecache_size"):
            optional[f"NEO4J_server_memory_{key}"] = re.compile(r"[1-9][0-9]*[kKmMgG]")
    if role == "clickhouse":
        for kind in ("READER", "WRITER"):
            key = f"I22_CH_{kind}_SHA256"
            required[key] = _required(key)
        optional["CLICKHOUSE_SKIP_USER_SETUP"] = ("1", 1)
    for key in {
        "mcp": "QUERY_TIMEOUT_MS SEARCH_MAX_RESULTS SEARCH_SNIPPET_CHARS SEARCH_TOTAL_CHARS FETCH_MAX_IDS",
        "worker-enrich": "MAX_RETRIES ENRICH_TARGET_TTL_S QUERY_TIMEOUT_MS",
        "worker-neo4j": "MAX_RETRIES QUERY_CONCURRENCY",
        "worker-clickhouse": "MAX_RETRIES QUERY_CONCURRENCY BATCH_SIZE",
        "kafka-operator": "KAFKA_RETENTION_MS KAFKA_RETENTION_BYTES KAFKA_DLQ_RETENTION_MS",
        "ollama": "OLLAMA_MAX_LOADED_MODELS",
    }.get(role, "").split():
        optional[key] = POSITIVE_INT
    if role in PYTHON:
        optional.update(PYTHONPATH="/app", PYTHONDONTWRITEBYTECODE=("1", 1), PYTHONUNBUFFERED=("1", 1))
    if role == "ollama":
        optional["OLLAMA_KEEP_ALIVE"] = re.compile(r"[0-9]+[smh]")
    if role == "kafka":
        optional["KAFKA_HEAP_OPTS"] = re.compile(r"-Xms[1-9][0-9]*[mg] -Xmx[1-9][0-9]*[mg]")
    return required, optional


# A mount row is (target, logical volume OR bind source, read_only).
# Logical names are labels for this test; the candidate can name its local volumes.
def _mount_contract(role):
    volumes = {
        "kafka": [("/var/lib/kafka/data", "broker-data", False)],
        "neo4j": [("/data", "graph-data", False)],
        "clickhouse": [("/var/lib/clickhouse", "chunk-data", False)],
        "ollama": [("/root/.ollama", "model-data", (False, True))],
        "bl-approve": [("/data", "l1", False)],
    }.get(role, [])
    for channel, (listener, client) in CHANNELS.items():
        if role in (listener, client):
            volumes.append((f"/run/bl/{channel}", f"ipc/{channel}", role == client))
    if role in FENCE_ACCESS:
        volumes.append((FENCE, "deletion-fence", role not in PROJECTIONS))
    binds = []
    if role in PKI:
        binds.append((TLS, _required("I22_PKI_DIR", suffix="/" + PKI[role]), True))
    if role in {"mcp", "worker-enrich"}:
        binds.append(("/packs/solution-architecture.yaml", "./packs/solution-architecture.yaml", True))
    if role in PROJECTIONS:
        binds.append((PUBLIC, _required("I22_DELETE_PUBLIC_KEY_FILE"), True))
    if role in SCRIPT_BINDS:
        script = SCRIPT_BINDS[role]
        binds.append(("/opt/bl/" + script, "./deploy/" + script, True))
    binds += {
        "kafka": [("/etc/bl/server.properties", "./kafka/server.properties", True)],
        "neo4j": [(re.compile(r"/plugins/[\w.-]+\.jar"), _required("I22_APOC_FILE"), True)],
        "clickhouse": [(re.compile(r"/etc/clickhouse-server/users\.d/[\w.-]+\.xml"),
                        "./deploy/clickhouse-users.xml", True)],
        "mcp": [("/config/agents.yaml", "./deploy/agents.yaml", True)],
        "worker-enrich": [("/spec/graph_v2.yaml", "./scripts/data/graph_v2.yaml", True)],
        "bl-approve": [(PRIVATE, _required("I22_DELETE_PRIVATE_KEY_FILE"), True)],
        "bl-inject": [(IMPORT_TARGET, _required("I22_IMPORT_FILE"), True)],
    }.get(role, [])
    return volumes, binds


def _read(name):
    try:
        document = yaml.safe_load((ROOT / name).read_text(encoding="utf-8"))
    except (OSError, UnicodeError, yaml.YAMLError):
        pytest.fail(f"{name}: YAML не читается", pytrace=False)
    if not isinstance(document, dict) or not isinstance(document.get("services"), dict):
        pytest.fail(f"{name}: ожидается отображение services", pytrace=False)
    return document


def _literal(node):
    """Outside the modeled input fields, do not pass host variables at all."""
    if isinstance(node, dict):
        return all(_literal(key) and _literal(value) for key, value in node.items())
    if isinstance(node, list):
        return all(_literal(item) for item in node)
    if isinstance(node, str):
        return all(match[0] == "$$" for match in COMPOSE_VAR.finditer(node))
    return True


def _mount_checks(role, mounts, sources, issue):
    volumes, binds = _mount_contract(role)
    rules = [("volume", *row) for row in volumes] + [("bind", *row) for row in binds]
    # Neo4j can put its logs on another own project volume, but not a shared mount.
    if role == "neo4j" and any(isinstance(m, dict) and m.get("target") == "/logs" for m in mounts):
        rules.append(("volume", "/logs", "graph-logs", False))
    targets = set()
    for mount in mounts:
        if not isinstance(mount, dict) or not isinstance(mount.get("target"), str):
            issue("mount-form")
            continue
        target = mount["target"]
        if target in targets:
            issue(f"duplicate-mount:{target}")
        targets.add(target)
        if not any(_matches(target, rule[1]) for rule in rules):
            issue(f"unexpected-mount:{target}")
    for kind, target, source, ro in rules:
        matched = [m for m in mounts if isinstance(m, dict) and _matches(m.get("target"), target)]
        label = target.pattern if isinstance(target, re.Pattern) else target
        if len(matched) != 1:
            issue(f"mount-count:{label}")
            continue
        mount = matched[0]
        if mount.get("type") != kind or mount.keys() - {"type", "target", "source", "read_only", kind}:
            issue(f"mount-type:{label}")
        if not _matches(mount.get("read_only", False), ro):
            issue(f"mount-mode:{label}")
        if kind == "bind":
            if not _matches(mount.get("source"), source):
                issue(f"bind-source:{label}")
            options = mount.get("bind")
            if (not isinstance(options, dict) or options.keys() != {"create_host_path"}
                    or options["create_host_path"] is not False):
                issue(f"bind-options:{label}")
        else:
            name = mount.get("source")
            if isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name):
                sources[source].add(name)
            else:
                issue(f"volume-source:{label}")
            options = mount.get("volume", {})
            if (not isinstance(options, dict) or options.keys() - {"nocopy"}
                    or type(options.get("nocopy", False)) is not bool
                    or (source == "deletion-fence" and options.get("nocopy") is not True)):
                issue(f"volume-options:{label}")
    return targets


def _check_entry(role, service, targets):
    entry, command = service.get("entrypoint"), service.get("command")
    argv = command if isinstance(command, list) and all(isinstance(arg, str) for arg in command) else None
    if role in PYTHON:
        script = PYTHON[role]
        valid_entry = entry == ["python", "/app/" + script] or (
            service.get("working_dir") == "/app" and entry == ["python", script]
        )
        if role == "bl-maint-diagnose":
            valid_cmd = argv == ["diagnostics", "summary"]
        elif role == "bl-operator":
            # The operator supplies a real decision and its ID explicitly at run time.
            valid_cmd = argv in (["operator"], ["--help"], ["operator", "--help"]) or (
                argv is not None and len(argv) == 3 and argv[:2] == ["operator", "show"]
                and re.fullmatch(r"[1-9][0-9]{0,18}", argv[2]) and int(argv[2]) < 2**63
            )
        elif role == "bl-inject":
            valid_cmd = (argv is not None and len(argv) >= 2 and argv[0] == "--file"
                         and argv[1] in targets and IMPORT_TARGET.fullmatch(argv[1])
                         and argv[2:] in ([], ["--dry-run"], ["--pack", "solution-architecture"],
                                          ["--pack", "solution-architecture", "--dry-run"]))
        else:
            valid_cmd = command is None or argv == []
        return valid_entry and valid_cmd
    if role in SCRIPT_BINDS:
        script = "/opt/bl/" + SCRIPT_BINDS[role]
        return ((entry in ([], None) and argv == [script])
                or (entry == [script] and command in (None, []))
                or any((entry == [shell] and argv == [script])
                       or (entry == [shell, script] and command in (None, []))
                       for shell in ("bash", "/bin/bash")))
    if role == "kafka-monitor":
        if entry not in (None, []) and entry not in (["kafka-consumer-groups"], ["kafka-topics"]):
            return False
        full = (entry or []) + (argv or [])
        return full in [
            [cli, "--bootstrap-server", BOOTSTRAP, "--command-config", f"{TLS}/client.properties", "--list"]
            for cli in ("kafka-consumer-groups", "kafka-topics")
        ]
    if role == "kafka":
        # A direct broker start skips KRaft preparation on a fresh project volume.
        return entry == ["/bin/bash", "-ec"] and argv == [_KAFKA_STARTUP]
    return entry is None and command is None  # Use native DB/model image defaults.


# Small declarative subset for these services. In particular no hidden grants
# via env_file, configs, secrets, volumes_from, extends, host modes or devices.
SERVICE_FIELDS = {
    "image", "pull_policy", "networks", "network_mode", "environment", "volumes", "profiles",
    "user", "cap_drop", "security_opt", "working_dir", "entrypoint", "command", "depends_on",
    "restart", "healthcheck", "ulimits", "init", "stop_grace_period", "cpus", "mem_limit", "pids_limit",
    "read_only", "privileged", "ports",
}


def _candidate_violations(document):
    issues, sources = [], defaultdict(set)
    if any(key not in {"name", "services", "networks", "volumes"}
           and not (isinstance(key, str) and key.startswith("x-")) for key in document):
        issues.append("standalone: top-level")
    if "name" in document and (not isinstance(document["name"], str)
                               or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", document["name"])
                               or document["name"] == "blacklibrary"):
        issues.append("project-name: top-level")
    services = document["services"]
    for role in sorted(set(NETWORKS) - services.keys()):
        issues.append(f"missing-service: {role}")
    for role in services.keys() - NETWORKS.keys():
        issues.append(f"extra-service: {role}")
    networks = document.get("networks")
    if not isinstance(networks, dict) or networks.keys() != {"bus", "graph", "chunks", "embed"}:
        issues.append("networks: top-level")
    for name, cfg in (networks.items() if isinstance(networks, dict) else ()):
        if (not isinstance(cfg, dict) or cfg.get("internal") is not True
                or cfg.keys() - {"internal", "driver"} or cfg.get("driver", "bridge") != "bridge"):
            issues.append(f"internal-network: {name}")

    for role in NETWORKS.keys() & services.keys():
        service = services[role]

        def issue(reason):
            issues.append(f"{role}: {reason}")

        if not isinstance(service, dict):
            issue("service-form")
            continue
        for field in sorted(set(service) - SERVICE_FIELDS, key=str):
            issue(f"unsupported-field:{field}")
        if any(not _literal(value) for field, value in service.items()
               if field not in {"environment", "image", "volumes"}):
            issue("unexpected-interpolation")
        if service.get("ports") not in (None, []):
            issue("published-ports")
        if service.get("privileged", False) is not False:
            issue("privileged")
        if not _matches(service.get("image"), IMAGE) or service.get("pull_policy") != "never":
            issue("local-image")
        nets = NETWORKS[role].split()
        attached = service.get("networks", [])
        if isinstance(attached, dict) and all(v is None or v == {} for v in attached.values()):
            attached = list(attached)
        if (not isinstance(attached, list) or not all(isinstance(n, str) for n in attached)
                or sorted(attached) != sorted(nets)
                or ("network_mode" in service if nets else
                    service.get("network_mode") != "none" or "networks" in service)):
            issue(f"network-membership:{','.join(nets) or 'none'}")
        if service.get("profiles", []) != (["tools"] if role in TOOLS_ROLES else []):
            issue("tools-profile")
        dependencies = service.get("depends_on", [])
        if (not isinstance(dependencies, (list, dict))
                or any(not isinstance(dep, str) or dep not in NETWORKS or dep in TOOLS_ROLES for dep in dependencies)):
            issue("tools-dependency")
        if role in TOOLS_ROLES and service.get("restart") not in (None, "no"):
            issue("one-shot-restart")
        if role in UIDS:
            uid = str(UIDS[role])
            if not re.fullmatch(uid + r"(?::[0-9]+)?", str(service.get("user"))):
                issue(f"uid:{uid}")
        if role in PYTHON:
            if service.get("cap_drop") != ["ALL"]:
                issue("drop-capabilities")
            if service.get("security_opt") not in (["no-new-privileges:true"], ["no-new-privileges=true"],
                                                   ["no-new-privileges"]):
                issue("no-new-privileges")
        env = service.get("environment", {})
        required, optional = _env_contract(role)
        if not isinstance(env, dict):
            issue("environment-form")
        else:
            for key, value in required.items():
                if not _matches(env.get(key), value):
                    issue(f"env-value:{key}")
            for key in env.keys() - required.keys():
                if key not in optional:
                    issue(f"env-unexpected:{key}")
                elif not _matches(env[key], optional[key]):
                    issue(f"env-value:{key}")
        mounts = service.get("volumes", [])
        if not isinstance(mounts, list):
            issue("mount-form")
            mounts = []
        targets = _mount_checks(role, mounts, sources, issue)
        if not _check_entry(role, service, targets):
            issue("entrypoint-command")

    declared = document.get("volumes")
    by_source = defaultdict(set)
    for logical, names in sources.items():
        if len(names) != 1:
            issues.append(f"volume-split: {logical}")
        for name in names:
            by_source[name].add(logical)
    for name, logical_names in by_source.items():
        if len(logical_names) != 1:
            issues.append(f"volume-alias: {name}: {', '.join(sorted(logical_names))}")
    if not isinstance(declared, dict) or declared.keys() != by_source.keys():
        issues.append("volumes: missing or unused project volume")
    for name, cfg in (declared.items() if isinstance(declared, dict) else ()):
        if cfg not in (None, {}, {"driver": "local"}):
            issues.append(f"project-volume: {name}")
    return sorted(issues)


def _legacy_observations(documents):
    """Concrete pre-I22 exposure, not missing future services/fields."""
    issues = _layout_violations(documents) + _forbidden_grants(documents)
    for file, document in documents.items():
        for role, service in document["services"].items():
            env = _environment(service)
            if role in {"mcp", "worker-enrich"}:
                if {"NEO4J_URI", "CLICKHOUSE_HOST"} & env.keys():
                    issues.append(f"reader-db-endpoint: {file}:{role}: прямой адрес БД")
                if any(target == "/data" and not ro for _, target, ro in _mounts(service)):
                    issues.append(f"reader-sqlite: {file}:{role}: том L1 на запись")
            if role in {"kafka", "neo4j", "clickhouse", "ollama"} and service.get("ports"):
                issues.append(f"published-ports: {file}:{role}")
            if role == "bl-maint" and any(target == TLS for _, target, _ in _mounts(service)):
                issues.append(f"combined-maintenance: {file}:{role}: удостоверение издателя у общей утилиты")
    return issues


def test_repository_personal_isolated_layout():
    if not (ROOT / CANDIDATE).exists():
        issues = _legacy_observations({name: _read(name) for name in FILES})
        pytest.fail("I22-01/04: исходные объявления (без Compose merge)\n"
                    + "\n".join(issues or [f"кандидат не поставлен: {CANDIDATE}"]), pytrace=False)
    document = _read(CANDIDATE)
    issues = _candidate_violations(document)
    if issues:
        pytest.fail(f"I22-01/04: {CANDIDATE}\n" + "\n".join(issues), pytrace=False)
    # The old detectors understand this narrower shape. No legacy YAML enters
    # this call, so the positive candidate cannot inherit from an old service.
    declarations = {CANDIDATE: document}
    issues = _layout_violations(declarations) + _forbidden_grants(declarations)
    if issues:
        pytest.fail(f"I22-01/04: {CANDIDATE}: старый детектор\n" + "\n".join(issues), pytrace=False)


def test_isolated_kafka_entrypoint_rejects_other_exec_file():
    document = _read(CANDIDATE)
    command = document["services"]["kafka"]["command"]
    original = 'exec kafka-server-start "$$config"'
    assert len(command) == 1 and command[0].count(original) == 1
    assert "config=/etc/bl/server.properties" in command[0]
    command[0] = command[0].replace(original, "exec kafka-server-start /etc/kafka/server.properties", 1)

    assert _candidate_violations(document) == ["kafka: entrypoint-command"]


@pytest.mark.parametrize("placement", [
    "entry-omitted-command", "entry-null-command", "entry-empty-command", "split",
    "command-omitted-entry", "command-null-entry", "command-empty-entry",
])
def test_isolated_kafka_entrypoint_requires_kraft_preparation(placement):
    document = _read(CANDIDATE)
    kafka = document["services"]["kafka"]
    assert _candidate_violations(document) == []
    starter = ["kafka-server-start", "/etc/bl/server.properties"]
    del kafka["entrypoint"], kafka["command"]
    if placement == "split":
        kafka.update(entrypoint=starter[:1], command=starter[1:])
    else:
        placed, form, other = placement.split("-")
        fields = {"entry": "entrypoint", "command": "command"}
        kafka[fields[placed]] = starter
        if form != "omitted":
            kafka[fields[other]] = None if form == "null" else []

    assert _candidate_violations(document) == ["kafka: entrypoint-command"]


def _bind(target, source):
    return {"type": "bind", "target": target, "source": source, "read_only": True,
            "bind": {"create_host_path": False}}


@pytest.fixture
def synthetic_candidate():
    """An in-memory positive control; no local images, environment or files."""
    services, volumes = {}, {}

    def ref(name):
        return "${" + name + ":?synthetic}"

    binds = {
        "kafka": {"/etc/bl/server.properties": "./kafka/server.properties"},
        "neo4j": {"/plugins/apoc.jar": ref("I22_APOC_FILE")},
        "clickhouse": {"/etc/clickhouse-server/users.d/bl.xml": "./deploy/clickhouse-users.xml"},
        "mcp": {"/config/agents.yaml": "./deploy/agents.yaml"},
        "worker-enrich": {"/spec/graph_v2.yaml": "./scripts/data/graph_v2.yaml"},
        "worker-neo4j": {PUBLIC: ref("I22_DELETE_PUBLIC_KEY_FILE")},
        "worker-clickhouse": {PUBLIC: ref("I22_DELETE_PUBLIC_KEY_FILE")},
        "bl-approve": {PRIVATE: ref("I22_DELETE_PRIVATE_KEY_FILE")},
        "bl-inject": {"/import/events.jsonl": ref("I22_IMPORT_FILE")},
    }
    env = {
        "neo4j": {"NEO4J_AUTH": "neo4j/" + ref("I22_NEO4J_PASSWORD")},
        "clickhouse": {k: ref(k) for k in ("I22_CH_READER_SHA256", "I22_CH_WRITER_SHA256")},
        "mcp": {k: ref(k) for k in ("I22_TOKEN_VIEWER", "I22_TOKEN_EDITOR", "I22_TOKEN_ADMIN")},
        "worker-enrich": {"ENRICH_SPEC": "/spec/graph_v2.yaml"},
        "bl-approve": {"SQLITE_PATH": "/data/l1.db", "BL_DELETE_PRIVATE_KEY_FILE": PRIVATE},
    }
    for role, networks in NETWORKS.items():
        service = services[role] = {"image": "synthetic/" + role + ":test", "pull_policy": "never"}
        service.update({"networks": networks.split()} if networks else {"network_mode": "none"})
        variables = service["environment"] = env.get(role, {})
        if role in TOOLS_ROLES:
            service["profiles"] = ["tools"]
        if role in PYTHON:
            service.update(entrypoint=["python", "/app/" + PYTHON[role]], cap_drop=["ALL"],
                           security_opt=["no-new-privileges:true"])
        if role in UIDS:
            service["user"] = str(UIDS[role])
        files = binds.get(role, {}).copy()
        if role in PKI:
            files[TLS] = ref("I22_PKI_DIR") + "/" + PKI[role]
            if role in PYTHON:
                variables["KAFKA_BOOTSTRAP_SERVERS"] = BOOTSTRAP
        if role in SCRIPT_BINDS:
            script = SCRIPT_BINDS[role]
            files[f"/opt/bl/{script}"] = f"./deploy/{script}"
            service.update(entrypoint=["/bin/bash"], command=[f"/opt/bl/{script}"])
        if role in ISOLATED:
            variables["BL_PERSONAL_ISOLATED"] = "1"
        if role in {"mcp", "worker-enrich"}:
            files["/packs/solution-architecture.yaml"] = "./packs/solution-architecture.yaml"
        if role in {"mcp", "worker-neo4j", "worker-clickhouse"}:
            variables.update(OLLAMA_URL="http://ollama:11434", EMBED_MODEL="bge-m3", EMBED_DIM="1024",
                             EMBED_MODEL_DIGEST=ref("I22_EMBED_MODEL_DIGEST"))
        if role in {"bl-read", "worker-neo4j"}:
            variables.update(NEO4J_URI="bolt://neo4j:7687", NEO4J_USER="neo4j",
                             NEO4J_PASSWORD=ref("I22_NEO4J_PASSWORD"))
        if role in {"bl-read", "worker-clickhouse"}:
            name, key = ("bl_reader", "I22_CH_READER_PASSWORD") if role == "bl-read" else (
                "bl_writer", "I22_CH_WRITER_PASSWORD")
            variables.update(CLICKHOUSE_HOST="clickhouse", CLICKHOUSE_USER=name, CLICKHOUSE_PASSWORD=ref(key))
        if role in FENCE_ACCESS:
            variables["BL_DELETE_FENCE"] = "/fence/authority.db"
        if role in PROJECTIONS:
            variables["BL_DELETE_PUBLIC_KEY_FILE"] = PUBLIC
        service["volumes"] = [_bind(target, src) for target, src in files.items()]
        for target, logical, ro in _mount_contract(role)[0]:
            src = "test-" + logical.replace("/", "-")
            volumes[src] = {}
            service["volumes"].append({"type": "volume", "target": target, "source": src,
                                       "read_only": ro is True, "volume": {"nocopy": True}})
    # Independent reference, not the detector's _KAFKA_STARTUP or the candidate file.
    services["kafka"].update(yaml.safe_load('''\
entrypoint: [/bin/bash, -ec]
command:
  - |
    config=/etc/bl/server.properties
    if [[ ! -f /var/lib/kafka/data/meta.properties ]]; then
      contents=$$(ls -A /var/lib/kafka/data && printf .) || exit 1
      test "$$contents" = . || exit 1
      cluster_id=$$(kafka-storage random-uuid)
      kafka-storage format -t "$$cluster_id" -c "$$config"
    fi
    exec kafka-server-start "$$config"
'''))
    services["kafka-monitor"]["command"] = ["kafka-consumer-groups", "--bootstrap-server", BOOTSTRAP,
                                           "--command-config", f"{TLS}/client.properties", "--list"]
    services["bl-maint-diagnose"]["command"] = ["diagnostics", "summary"]
    services["bl-operator"]["command"] = ["operator"]
    services["bl-inject"]["command"] = ["--file", "/import/events.jsonl"]
    return yaml.safe_load(yaml.safe_dump({
        "name": "synthetic-i22", "services": services, "volumes": volumes,
        "networks": {name: {"internal": True} for name in ("bus", "graph", "chunks", "embed")},
    }))


def test_synthetic_candidate_is_accepted_by_both_detectors(synthetic_candidate):
    assert _candidate_violations(synthetic_candidate) == []
    documents = {CANDIDATE: synthetic_candidate}
    assert _layout_violations(documents) == []
    assert _forbidden_grants(documents) == []


def test_isolated_kafka_entrypoint_rejects_lossy_empty_check(synthetic_candidate):
    kafka = synthetic_candidate["services"]["kafka"]
    lines = kafka["command"][0].splitlines(keepends=True)
    guard, = (i for i, line in enumerate(lines) if line.startswith("  contents="))
    lines[guard:guard + 2] = [
        '  contents=$$(ls -A /var/lib/kafka/data)\n',
        '  test -z "$$contents" || exit 1\n',
    ]
    kafka["command"] = ["".join(lines)]

    assert _candidate_violations(synthetic_candidate) == ["kafka: entrypoint-command"]


def _extra_mount(candidate, role, mount):
    candidate["services"][role]["volumes"].append(mount)


@pytest.mark.parametrize(("change", "reason"), [
    pytest.param(lambda c: c["services"].pop("worker-clickhouse"),
                 "missing-service: worker-clickhouse", id="missing-projection"),
    pytest.param(lambda c: c["services"].update(schema={}),
                 "extra-service: schema", id="extra-schema-role"),
    pytest.param(lambda c: c["networks"]["bus"].update(internal=False),
                 "internal-network: bus", id="external-egress"),
    pytest.param(lambda c: c["services"]["mcp"]["networks"].append("graph"),
                 "mcp: network-membership:bus,embed", id="reader-db-network"),
    pytest.param(lambda c: c["services"]["bl-maint-diagnose"].update(network_mode="host"),
                 "bl-maint-diagnose: network-membership:none", id="diagnostics-host-network"),
    pytest.param(lambda c: c["services"]["neo4j"].update(ports=["7687:7687"]),
                 "neo4j: published-ports", id="published-db"),
    pytest.param(lambda c: c["services"]["ollama"].update(pull_policy="always"),
                 "ollama: local-image", id="pull-policy"),
    pytest.param(lambda c: c["services"]["mcp"].update(user="12002"),
                 "mcp: uid:12001", id="wrong-peer-uid"),
    pytest.param(lambda c: c["services"]["mcp"].pop("security_opt"),
                 "mcp: no-new-privileges", id="privilege-escalation"),
    pytest.param(lambda c: c["services"]["worker-enrich"].update(cap_add=["SETUID"]),
                 "worker-enrich: unsupported-field:cap_add", id="add-setuid-capability"),
    pytest.param(lambda c: c["services"]["bl-inject"].pop("profiles"),
                 "bl-inject: tools-profile", id="publisher-default-start"),
    pytest.param(lambda c: c["services"]["mcp"]["environment"].update(DB_PASS="${I22_CH_WRITER_PASSWORD:?}"),
                 "mcp: env-unexpected:DB_PASS", id="reader-writer-secret"),
    pytest.param(lambda c: c["services"]["bl-read"]["environment"].update(
        CLICKHOUSE_PASSWORD="${I22_CH_WRITER_PASSWORD:?}"),
                 "bl-read: env-value:CLICKHOUSE_PASSWORD", id="swapped-ch-credentials"),
    pytest.param(lambda c: c["services"]["clickhouse"]["environment"].update(
        CLICKHOUSE_PASSWORD="${I22_CH_WRITER_PASSWORD:?}"),
                 "clickhouse: env-unexpected:CLICKHOUSE_PASSWORD", id="plaintext-server-input"),
    pytest.param(lambda c: c["services"]["worker-neo4j"]["environment"].update(
        NEO4J_URI="bolt://working.invalid:7687"),
                 "worker-neo4j: env-value:NEO4J_URI", id="working-endpoint"),
    pytest.param(lambda c: c["services"]["worker-enrich"]["environment"].pop("BL_PERSONAL_ISOLATED"),
                 "worker-enrich: env-value:BL_PERSONAL_ISOLATED", id="lost-isolation-flag"),
    pytest.param(lambda c: c["services"]["mcp"]["environment"].pop("I22_TOKEN_VIEWER"),
                 "mcp: env-value:I22_TOKEN_VIEWER", id="missing-viewer-token"),
    pytest.param(lambda c: _extra_mount(c, "worker-neo4j", {
        "type": "volume", "source": "test-chunk-data", "target": "/foreign", "read_only": True}),
                 "worker-neo4j: unexpected-mount:/foreign", id="foreign-db-volume"),
    pytest.param(lambda c: _extra_mount(c, "mcp", _bind(PRIVATE, "${I22_DELETE_PRIVATE_KEY_FILE:?}")),
                 f"mcp: unexpected-mount:{PRIVATE}", id="signature-key-leak"),
    pytest.param(lambda c: _extra_mount(c, "bl-approve", _bind(PRIVATE, "${I22_DELETE_PRIVATE_KEY_FILE:?}")),
                 f"bl-approve: duplicate-mount:{PRIVATE}", id="duplicate-key-target"),
    pytest.param(lambda c: _extra_mount(c, "bl-maint-diagnose", _bind(TLS, "${I22_PKI_DIR:?}/publisher")),
                 f"bl-maint-diagnose: unexpected-mount:{TLS}", id="publisher-identity-leak"),
    pytest.param(lambda c: _extra_mount(c, "mcp", {
        "type": "volume", "source": "test-l1", "target": "/data", "read_only": True}),
                 "mcp: unexpected-mount:/data", id="sqlite-even-readonly"),
    pytest.param(lambda c: c["volumes"]["test-l1"].update(name="working-l1"),
                 "project-volume: test-l1", id="shared-physical-volume"),
    pytest.param(lambda c: c["services"]["bl-maint-diagnose"].update(command=["operator", "approve", "1"]),
                 "bl-maint-diagnose: entrypoint-command", id="diagnostics-as-operator"),
])
def test_single_extra_or_missing_grant_is_rejected(synthetic_candidate, change, reason):
    change(synthetic_candidate)
    assert reason in _candidate_violations(synthetic_candidate)


@pytest.mark.parametrize(("role", "target", "field", "value", "expected"), [
    pytest.param("mcp", "/run/bl/read-mcp", "read_only", False,
                 "mcp: mount-mode:/run/bl/read-mcp", id="ipc-client-rw"),
    pytest.param("bl-read", "/run/bl/read-enrich", "read_only", True,
                 "bl-read: mount-mode:/run/bl/read-enrich", id="ipc-server-ro"),
    pytest.param("mcp", FENCE, "read_only", False, "mcp: mount-mode:/fence", id="mcp-fence-rw"),
    pytest.param("worker-clickhouse", FENCE, "read_only", True,
                 "worker-clickhouse: mount-mode:/fence", id="projection-fence-ro"),
    pytest.param("bl-approve", "/data", "read_only", True, "bl-approve: mount-mode:/data", id="owner-sqlite-ro"),
    pytest.param("bl-approve", FENCE, "volume", {}, "bl-approve: volume-options:/fence", id="implicit-fence-copy"),
    pytest.param("mcp", TLS, "source", "${I22_PKI_DIR:?}/admin", f"mcp: bind-source:{TLS}", id="swapped-pki-role"),
    pytest.param("mcp", TLS, "source", "${I22_PKI_DIR:-./pki}/mcp", f"mcp: bind-source:{TLS}", id="pki-fallback"),
    pytest.param("mcp", TLS, "bind", {"create_host_path": True}, f"mcp: bind-options:{TLS}", id="bind-mkdir"),
    pytest.param("bl-approve", "/data", "source", "test-graph-data",
                 "volume-alias: test-graph-data: graph-data, l1", id="sqlite-and-db-alias"),
    pytest.param("mcp", "/run/bl/read-mcp", "source", "test-ipc-read-enrich",
                 "volume-split: ipc/read-mcp", id="wrong-channel-source"),
])
def test_single_mount_change_is_rejected(synthetic_candidate, role, target, field, value, expected):
    mount, = [mount for mount in synthetic_candidate["services"][role]["volumes"] if mount["target"] == target]
    mount[field] = value
    assert expected in _candidate_violations(synthetic_candidate)
