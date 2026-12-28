"""P22-06: сравнение независимых YAML-объявлений, не Compose merge.

Сопоставляем явные ссылки и привязки внутри документов, источники монтирования —
по совпадению строки. Не подставляем окружение и не проверяем фактическую
связность, содержимое файлов или права на стороне БД.
"""

import re
from collections import defaultdict
from itertools import combinations
from pathlib import Path, PurePosixPath

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
BASE = "docker-compose.yml"
TOOLS = "compose.tools.yaml"
LAB = "compose.deletion-lab.yaml"
FILES = (BASE, TOOLS, LAB)
PRIVATE_KEY = "BL_DELETE_PRIVATE_KEY_FILE"
READERS = {"mcp", "worker-enrich"}
DATABASES = {"neo4j": "NEO4J", "clickhouse": "CLICKHOUSE"}
DB_GRANTS = {db: re.compile(rf"{db}_(?:user|password|auth|data)", re.I) for db in DATABASES}
DB_RESTRICTIONS = {
    "bl-inject": ("import-db", None),
    "bl-approve": ("approve-db", None),
    **{f"worker-{db}": ("projection-db", db) for db in DATABASES},
}
SIGNING = re.compile(r"bl_delete_private_key|(?:^|[/\\])private\.pem$", re.I)
COMPOSE_VAR = re.compile(r"\$\$|\$(?:\{([_a-zA-Z][_a-zA-Z0-9]*)(?=\}|:?[?+-])|([_a-zA-Z][_a-zA-Z0-9]*))")


@pytest.fixture(scope="module")
def repository_declarations():
    documents = {}
    for file in FILES:
        try:
            document = yaml.safe_load((ROOT / file).read_text(encoding="utf-8"))
        except (OSError, UnicodeError, yaml.YAMLError):
            pytest.fail(f"{file}: не удалось прочитать YAML", pytrace=False)
        if not isinstance(document, dict) or not isinstance(document.get("services"), dict):
            pytest.fail(f"{file}: ожидается отображение services", pytrace=False)
        documents[file] = document
    required = READERS | set(DATABASES) | {f"worker-{db}" for db in DATABASES}
    if not required <= documents[BASE]["services"].keys():
        pytest.fail(f"{BASE}: отсутствуют службы P22-06; уточните область проверки", pytrace=False)
    return documents


def _declarations(documents):
    # Каждая строка имеет собственный источник, в том числе в overlay.
    return [(f"{file}:{name}", name, service, document) for file, document in documents.items()
            for name, service in document["services"].items()]


def _environment(service):
    env = service.get("environment") or {}
    if isinstance(env, dict):
        return env
    return {entry.partition("=")[0]: entry.partition("=")[2] for entry in env}


def _mounts(service):
    for mount in service.get("volumes") or []:
        if isinstance(mount, dict):
            yield mount.get("source") or "", mount["target"], mount.get("read_only", False)
        else:
            # Короткие записи в этих файлах: не делить двоеточие в ${VAR:-...}.
            fields = re.split(r":(?![^{}]*\})", mount)
            if len(fields) == 1:  # Нет именованного источника.
                yield "", fields[0], False
            else:
                yield fields[0], fields[1], len(fields) == 3 and "ro" in fields[2].split(",")


def _volume_names(document, source):
    yield source
    volumes = document.get("volumes") or {}
    physical = (volumes.get(source) or {}).get("name")
    if isinstance(physical, str) and physical:
        yield physical
        # Разные ключи одного YAML могут явно указывать на один том.
        for key, binding in volumes.items():
            if key != source and binding and binding.get("name") == physical:
                yield key


def _resource_keys(where, document, section, key):
    yield "", key  # Сохраняем исходное сравнение буквальных ключей.
    binding = (document.get(section) or {}).get(key) or {}
    name = binding.get("name")
    if binding.get("external") is True and isinstance(name, str) and name:
        # Явное внешнее имя связывает ключи лишь внутри одного документа.
        yield where.rsplit(":", 1)[0], name


def _network_keys(where, service, document):
    return {identity for key in service.get("networks") or ()
            for identity in _resource_keys(where, document, "networks", key)}


def _grant_names(service, document):
    for key, value in _environment(service).items():
        yield key
        if isinstance(value, str):
            # Только имена ссылок, включая вложенные; $$ — литерал.
            for match in COMPOSE_VAR.finditer(value):
                variable = match[1] or match[2]
                if variable:
                    yield variable
    for source, target, _ in _mounts(service):
        yield from _volume_names(document, source)
        yield target
    secrets = document.get("secrets") or {}
    for secret in service.get("secrets") or []:
        source = secret if isinstance(secret, str) else secret["source"]
        yield source
        if isinstance(secret, dict):
            yield secret.get("target") or ""
        binding = secrets.get(source) or {}
        for field in ("name", "file", "environment"):
            value = binding.get(field)
            if isinstance(value, str):
                yield value


def _layout_violations(documents):
    violations = []
    declarations = _declarations(documents)
    for db, prefix in DATABASES.items():
        user, password = f"{prefix}_USER", f"{prefix}_PASSWORD"
        writers = [(where, _environment(service)) for where, name, service, _ in declarations
                   if name == f"worker-{db}"]
        db_networks = [(where, _network_keys(where, service, document))
                       for where, name, service, document in declarations if name == db]
        for where, name, service, document in declarations:
            reader = name in READERS
            if not (reader or name == "bl-maint" or name.startswith("bl-maint-")):
                continue
            env = _environment(service)
            shared = [(writer, writer_env) for writer, writer_env in writers
                      if env.get(password) and env[password] == writer_env.get(password)]
            for writer, writer_env in shared:
                detail = "имя пользователя и пароль" if env.get(user) and env[user] == writer_env.get(user) else "пароль"
                violations.append(f"shared-db-login: {where} и {writer}: совпадает объявление ({db}: {detail})")
            if reader:
                if not shared and any(DB_GRANTS[db].search(grant) for grant in _grant_names(service, document)):
                    violations.append(f"reader-db-grant: {where}: учётные данные или том {db}")
                reader_networks = _network_keys(where, service, document)
                for endpoint, networks in db_networks:
                    if networks & reader_networks:
                        violations.append(f"db-network: {where} и {endpoint}: общая явно объявленная сеть")

    sqlite_sources = set()
    writable = defaultdict(set)
    for where, name, service, document in declarations:
        db_path = _environment(service).get("SQLITE_PATH")
        for source, target, read_only in _mounts(service):
            if not source:
                continue
            sqlite = source == "sqlite_data" or (isinstance(db_path, str) and db_path.startswith(target.rstrip("/") + "/"))
            for key in _resource_keys(where, document, "volumes", source):
                if sqlite:
                    sqlite_sources.add(key)
                if not read_only:
                    writable[key].add((where, name))
    reported = set()
    for source in sorted(sqlite_sources):
        for (left, left_role), (right, right_role) in combinations(sorted(writable[source]), 2):
            if left_role != right_role and (left, right) not in reported:
                reported.add((left, right))
                violations.append(f"sqlite-rw: {left} и {right}: общий том SQLite на запись")
    return violations


def _forbidden_grants(documents):
    violations = []
    declarations = _declarations(documents)
    # Цель у издателя помечает PKI-монтирование, а не произвольные общие файлы.
    publisher_sources = set()
    for _, name, service, _ in declarations:
        if name in {"bl-inject", "bl-maint-publish"}:
            tls_dir = _environment(service).get("BL_KAFKA_TLS_DIR")
            if not isinstance(tls_dir, str) or not tls_dir.startswith("/"):
                tls_dir = "/run/bl-kafka"
            # Сравниваем цели лексически, не разрешая «..» и симлинки.
            tls_path = PurePosixPath(tls_dir)
            publisher_sources.update(
                source for source, target, _ in _mounts(service)
                if source and isinstance(target, str) and PurePosixPath(target) == tls_path
            )
    for where, name, service, document in declarations:
        grants = tuple(_grant_names(service, document))
        # У диагностики и обслуживания нет общего запрета на чтение БД.
        if name in DB_RESTRICTIONS:
            rule, own_db = DB_RESTRICTIONS[name]
            if any(pattern.search(grant) for db, pattern in DB_GRANTS.items() if db != own_db
                   for grant in grants):
                violations.append(f"{rule}: {where}")
        if name != "bl-approve" and any(SIGNING.search(grant) for grant in grants):
            violations.append(f"private-signing-key: {where}")
        if name == "bl-maint-diagnose" and any(source in publisher_sources for source, _, _ in _mounts(service)):
            violations.append(f"publisher-mount: {where}")
    return violations


def test_repository_role_layout(repository_declarations):
    # Открытые нарушения блокируют допуск, но не становятся ожидаемым списком.
    violations = _layout_violations(repository_declarations)
    if violations:
        pytest.fail("P22-06: изоляция не подтверждена (объявления, не Compose merge)\n"
                    + "\n".join(violations), pytrace=False)


def test_repository_forbidden_grants(repository_declarations):
    violations = _forbidden_grants(repository_declarations)
    if violations:
        pytest.fail("P22-06: запрещённые объявления прав\n" + "\n".join(violations), pytrace=False)


@pytest.fixture
def isolated_layout():
    # Независимая модель в памяти: нет образов, команд и настроек запуска.
    return {
        BASE: {"services": {
            "neo4j": {"networks": ["test-graph"]},
            "clickhouse": {"networks": ["test-vectors"]},
            "worker-neo4j": {
                "environment": {"NEO4J_USER": "synthetic-writer", "NEO4J_PASSWORD": "fake-graph"},
                "networks": ["test-graph"],
                "secrets": ["neo4j_password"],
                "volumes": ["neo4j_data:/own:ro"],
            },
            "worker-clickhouse": {
                "environment": {"CLICKHOUSE_USER": "synthetic-writer", "CLICKHOUSE_PASSWORD": "fake-vectors"},
                "networks": ["test-vectors"],
                "secrets": ["clickhouse_password"],
                "volumes": ["clickhouse_data:/own:ro"],
            },
            "mcp": {
                "networks": ["test-read-port"],
                "environment": {"SQLITE_PATH": "/state/l1.db"},
                "volumes": ["test-l1:/state"],
            },
            "worker-enrich": {"networks": ["test-read-port"]},
        }},
        TOOLS: {"services": {
            "bl-inject": {"networks": ["test-publish"]},
            "bl-approve": {
                "environment": {"SQLITE_PATH": "/state/queue.db"},
                "networks": ["test-publish"],
                "volumes": ["test-queue:/state"],
            },
            "bl-maint-diagnose": {
                "environment": {"CLICKHOUSE_USER": "synthetic-observer", "CLICKHOUSE_PASSWORD": "fake-observe"},
                "networks": ["test-vectors"],
                "volumes": ["test-l1:/observe:ro"],
            },
            "bl-maint-publish": {"networks": ["test-publish"]},
            "bl-maint-sqlite": {
                "environment": {"SQLITE_PATH": "/state/journal.db"},
                "volumes": ["test-journal:/state"],
            },
            "bl-maint-quality": {
                "environment": {"CLICKHOUSE_USER": "synthetic-quality", "CLICKHOUSE_PASSWORD": "fake-quality"},
                "networks": ["test-vectors"],
            },
        }},
        LAB: {"services": {
            "bl-approve": {
                "environment": {PRIVATE_KEY: "/run/bl-delete/private.pem"},
                "secrets": ["bl_delete_private_key"],
                "volumes": ["./private.pem:/run/bl-delete/private.pem:ro"],
            },
            "worker-neo4j": {"environment": {"BL_DELETE_PUBLIC_KEY_FILE": "/run/bl-delete/public.pem"}},
            "worker-clickhouse": {"environment": {"BL_DELETE_PUBLIC_KEY_FILE": "/run/bl-delete/public.pem"}},
        }},
    }


def test_isolated_layout(isolated_layout):
    assert _layout_violations(isolated_layout) == []
    assert _forbidden_grants(isolated_layout) == []


def test_repeated_declaration_is_not_a_second_role(isolated_layout):
    isolated_layout[LAB]["services"]["mcp"] = {"volumes": ["test-l1:/state"]}
    assert _layout_violations(isolated_layout) == []


@pytest.mark.parametrize(("resource", "expected"), [
    ("permission", "shared-db-login"), ("distinct-secret", "reader-db-grant"),
    ("mount", "sqlite-rw"), ("network", "db-network"),
])
def test_one_extra_resource_breaks_isolation(isolated_layout, resource, expected):
    base = isolated_layout[BASE]["services"]
    maintenance = isolated_layout[TOOLS]["services"]["bl-maint-diagnose"]
    if resource == "permission":
        base["mcp"]["environment"]["NEO4J_PASSWORD"] = base["worker-neo4j"]["environment"]["NEO4J_PASSWORD"]
    elif resource == "distinct-secret":
        base["mcp"]["secrets"] = ["neo4j_password"]
    elif resource == "mount":
        maintenance["volumes"].append({"source": "test-l1", "target": "/extra"})
    else:
        base["worker-enrich"]["networks"].append("test-graph")
    assert [issue.split(":", 1)[0] for issue in _layout_violations(isolated_layout)] == [expected]


@pytest.mark.parametrize(("file", "service", "field", "grant", "expected"), [
    (TOOLS, "bl-inject", "environment", {"NEO4J_PASSWORD": "synthetic"}, "import-db"),
    (TOOLS, "bl-inject", "secrets", ["clickhouse_password"], "import-db"),
    (TOOLS, "bl-inject", "volumes", ["./private.pem:/read-only:ro"], "private-signing-key"),
    (LAB, "worker-neo4j", "environment", {PRIVATE_KEY: "/fake"}, "private-signing-key"),
    (LAB, "worker-clickhouse", "volumes", [
        "${BL_DELETE_PRIVATE_KEY_HOST_FILE:?required}:/some/file:ro",
    ], "private-signing-key"),
    (LAB, "mcp", "secrets", [
        {"source": "bl_delete_private_key", "target": "opaque"},
    ], "private-signing-key"),
    (BASE, "worker-enrich", "volumes", [
        {"source": "./fake-file", "target": "/run/bl-delete/private.pem", "read_only": True},
    ], "private-signing-key"),
])
def test_forbidden_grant_is_detected(isolated_layout, file, service, field, grant, expected):
    declaration = isolated_layout[file]["services"].setdefault(service, {})
    if isinstance(grant, dict):
        declaration.setdefault(field, {}).update(grant)
    else:
        declaration.setdefault(field, []).extend(grant)
    assert _forbidden_grants(isolated_layout) == [f"{expected}: {file}:{service}"]


@pytest.mark.parametrize("field", ["environment", "secrets", "volumes"])
@pytest.mark.parametrize(("file", "role", "db", "rule"), [
    (BASE, "mcp", "neo4j", "reader-db-grant"),
    (LAB, "mcp", "clickhouse", "reader-db-grant"),
    (BASE, "worker-enrich", "neo4j", "reader-db-grant"),
    (BASE, "worker-enrich", "clickhouse", "reader-db-grant"),
    (TOOLS, "bl-inject", "neo4j", "import-db"),
    (TOOLS, "bl-inject", "clickhouse", "import-db"),
    (TOOLS, "bl-approve", "neo4j", "approve-db"),
    (LAB, "bl-approve", "clickhouse", "approve-db"),
    (BASE, "worker-neo4j", "clickhouse", "projection-db"),
    (LAB, "worker-clickhouse", "neo4j", "projection-db"),
])
def test_explicit_db_grant_matrix(isolated_layout, file, role, db, rule, field):
    service = isolated_layout[file]["services"].setdefault(role, {})
    if field == "environment":
        service.setdefault(field, {})[f"{db.upper()}_PASSWORD"] = "synthetic"
    elif field == "secrets":
        service.setdefault(field, []).append({"source": "opaque", "target": f"{db}_password"})
    else:
        service.setdefault(field, []).append(f"{db}_data:/foreign:ro")

    expected = f"{rule}: {file}:{role}"
    if rule == "reader-db-grant":
        expected += f": учётные данные или том {db}"
    assert _layout_violations(isolated_layout) + _forbidden_grants(isolated_layout) == [expected]


@pytest.mark.parametrize(("field", "grant"), [
    ("environment", {PRIVATE_KEY: "/fake"}),
    ("secrets", ["bl_delete_private_key"]),
    ("volumes", ["./private.pem:/read-only:ro"]),
], ids=["environment", "secrets", "volumes"])
@pytest.mark.parametrize(("file", "role"), [
    (BASE, "mcp"),
    (BASE, "worker-enrich"),
    (LAB, "worker-neo4j"),
    (LAB, "worker-clickhouse"),
    (TOOLS, "bl-inject"),
    (TOOLS, "bl-maint"),
    (TOOLS, "bl-maint-diagnose"),
    (TOOLS, "bl-maint-publish"),
    (TOOLS, "bl-maint-sqlite"),
    (TOOLS, "bl-maint-quality"),
    (BASE, "kafka-monitor"),
])
def test_private_signing_key_is_exclusive_to_approval(isolated_layout, file, role, field, grant):
    service = isolated_layout[file]["services"].setdefault(role, {})
    if field == "environment":
        service.setdefault(field, {}).update(grant)
    else:
        service.setdefault(field, []).extend(grant)
    assert _forbidden_grants(isolated_layout) == [f"private-signing-key: {file}:{role}"]


@pytest.mark.parametrize("environment", [
    {"DB_PASS": "${NEO4J_PASSWORD}"},
    ["DB_PASS=$NEO4J_PASSWORD"],
    {"DB_PASS": "${FALLBACK:-${NEO4J_PASSWORD:?required}}"},
], ids=["braced", "short-list", "nested"])
def test_approval_rejects_explicit_db_variable(isolated_layout, environment):
    isolated_layout[TOOLS]["services"]["bl-approve"]["environment"] = environment
    assert _forbidden_grants(isolated_layout) == [f"approve-db: {TOOLS}:bl-approve"]


@pytest.mark.parametrize("physical_name", ["neo4j_data", "test-shared"], ids=["known-name", "same-source"])
def test_projection_rejects_aliased_foreign_volume(isolated_layout, physical_name):
    base = isolated_layout[BASE]
    base["volumes"] = {"opaque": {"name": physical_name}}
    if physical_name != "neo4j_data":
        base["volumes"]["neo4j_data"] = {"name": physical_name}
    base["services"]["worker-clickhouse"]["volumes"].append("opaque:/foreign:ro")
    assert _forbidden_grants(isolated_layout) == [f"projection-db: {BASE}:worker-clickhouse"]


@pytest.mark.parametrize("secret", ["opaque", {"source": "opaque", "target": "neutral"}],
                         ids=["short", "long"])
def test_diagnostics_rejects_aliased_private_secret(isolated_layout, secret):
    tools = isolated_layout[TOOLS]
    tools["secrets"] = {"opaque": {"file": "./private.pem"}}
    tools["services"]["bl-maint-diagnose"]["secrets"] = [secret]
    assert _forbidden_grants(isolated_layout) == [f"private-signing-key: {TOOLS}:bl-maint-diagnose"]


@pytest.mark.parametrize("publisher", ["bl-inject", "bl-maint-publish"])
def test_diagnostics_rejects_shared_publisher_mount(isolated_layout, publisher):
    tools = isolated_layout[TOOLS]["services"]
    source = "${TEST_PKI_DIR:-./test-pki}/publisher"
    tools[publisher]["volumes"] = [{"type": "bind", "source": source, "target": "/run/bl-kafka"}]
    tools["bl-maint-diagnose"]["volumes"].append(f"{source}:/observe-pki:ro")
    assert _forbidden_grants(isolated_layout) == [f"publisher-mount: {TOOLS}:bl-maint-diagnose"]


@pytest.mark.parametrize(("tls_dir", "publisher_target", "observer_source", "shared"), [
    pytest.param("/custom/tls", "/custom/tls", "./test-pki/publisher", True, id="shared-source"),
    pytest.param("/custom/tls", "/custom/tls", "./test-pki/observer", False, id="different-source"),
    pytest.param("/custom/tls", "/custom/unrelated", "./test-pki/publisher", False, id="unrelated-target"),
    pytest.param("/custom/tls/", "/custom/tls", "./test-pki/publisher", True, id="tls-dir-trailing-slash"),
    pytest.param("/custom/tls", "/custom/tls/", "./test-pki/publisher", True, id="target-trailing-slash"),
    pytest.param("/custom/tls", "/custom/./tls", "./test-pki/publisher", True, id="target-dot-segment"),
    pytest.param("/custom/tls", "/custom/link/../tls", "./test-pki/publisher", False, id="keep-parent-segment"),
])
def test_diagnostics_checks_explicit_publisher_tls_dir(
    isolated_layout, tls_dir, publisher_target, observer_source, shared
):
    tools = isolated_layout[TOOLS]["services"]
    publisher = tools["bl-maint-publish"]
    publisher["environment"] = {"BL_KAFKA_TLS_DIR": tls_dir}
    publisher["volumes"] = [f"./test-pki/publisher:{publisher_target}:ro"]
    tools["bl-maint-diagnose"]["volumes"].append(f"{observer_source}:/observe-pki:ro")
    assert _forbidden_grants(isolated_layout) == ([f"publisher-mount: {TOOLS}:bl-maint-diagnose"] if shared else [])


@pytest.mark.parametrize(("file", "reader_network_name", "shared"), [
    (BASE, "test-graph-net", True),
    (BASE, "test-reader-net", False),
    (LAB, "test-graph-net", False),
], ids=["same-name", "different-name", "different-document"])
def test_external_db_network_name_is_local_to_document(isolated_layout, file, reader_network_name, shared):
    base, reader_document = isolated_layout[BASE], isolated_layout[file]
    base["networks"] = {"test-graph": {"external": True, "name": "test-graph-net"}}
    reader_document.setdefault("networks", {})["test-reader"] = {"external": True, "name": reader_network_name}
    reader_document["services"].setdefault("worker-enrich", {})["networks"] = {"test-reader": {}}
    expected = f"db-network: {file}:worker-enrich и {BASE}:neo4j: общая явно объявленная сеть"
    assert _layout_violations(isolated_layout) == ([expected] if shared else [])


@pytest.mark.parametrize(("file", "volume_name", "read_only", "shared"), [
    (BASE, "test-l1-volume", False, True),
    (BASE, "test-other-volume", False, False),
    (BASE, "test-l1-volume", True, False),
    (LAB, "test-l1-volume", False, False),
], ids=["same-name-rw", "different-name", "same-name-ro", "different-document"])
def test_external_sqlite_volume_name_is_local_to_document(isolated_layout, file, volume_name, read_only, shared):
    base, reader_document = isolated_layout[BASE], isolated_layout[file]
    base["volumes"] = {"test-l1": {"external": True, "name": "test-l1-volume"}}
    reader_document.setdefault("volumes", {})["test-alias"] = {"external": True, "name": volume_name}
    reader_document["services"].setdefault("worker-enrich", {})["volumes"] = [
        {"type": "volume", "source": "test-alias", "target": "/other", "read_only": read_only},
    ]
    expected = f"sqlite-rw: {BASE}:mcp и {file}:worker-enrich: общий том SQLite на запись"
    assert _layout_violations(isolated_layout) == ([expected] if shared else [])


def test_legal_explicit_bindings_remain_allowed(isolated_layout):
    base, tools, lab = (isolated_layout[file] for file in FILES)
    base["volumes"] = {"opaque": {"name": "clickhouse_data"}}
    base["services"]["worker-clickhouse"]["volumes"].append("opaque:/same-db:ro")
    # Одинаковый локальный ключ в другом документе не наследует чужое объявление.
    lab["volumes"] = {"opaque": {"name": "neo4j_data"}}
    approve = tools["services"]["bl-approve"]
    approve["environment"].update({"LITERAL": "$${NEO4J_PASSWORD}", "LABEL": "NEO4J_PASSWORD"})
    approve["secrets"] = ["signer"]
    tools["secrets"] = {"signer": {"file": "./private.pem"}, "observer": {"file": "./public.pem"}}
    tools["services"]["bl-inject"]["volumes"] = ["./test-pki/publisher:/run/bl-kafka:ro"]
    tools["services"]["bl-maint-publish"]["volumes"] = ["./test-pki/publisher:/run/bl-kafka:ro"]
    diagnose = tools["services"]["bl-maint-diagnose"]
    diagnose["volumes"].append("./test-pki/observer:/run/bl-kafka:ro")
    diagnose["secrets"] = ["observer"]
    assert _layout_violations(isolated_layout) == []
    assert _forbidden_grants(isolated_layout) == []
