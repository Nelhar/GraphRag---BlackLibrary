"""Offline I22-01/04: CLI arguments and declarations, not live permissions."""

import argparse
import ipaddress
import itertools
import os
import re
import shutil
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest


DEPLOY = Path(__file__).resolve().parents[1] / "deploy"

# OBS-04-Isolation, «Права на шине»: explicit grants, not Kafka's implied Describe.
TOPICS = (
    "graphrag.ingest.v1", "graphrag.query.neo4j.v1", "graphrag.query.clickhouse.v1",
    "graphrag.reply.v1", "graphrag.dlq.v1",
)
GROUPS = (
    "graphrag-mcp-dlq", "graphrag-neo4j", "graphrag-neo4j-query",
    "graphrag-clickhouse", "graphrag-clickhouse-query", "graphrag-enrich",
)
REPLY_GROUP = "graphrag-mcp-reply-"
# principal, operation, resource type, pattern, resource names
POLICY = (
    ("mcp", "Read", "topic", "literal", ("graphrag.reply.v1",)),
    ("mcp", "Write", "topic", "literal", ("graphrag.query.neo4j.v1", "graphrag.query.clickhouse.v1")),
    ("mcp", "Read", "group", "prefixed", (REPLY_GROUP,)),
    ("approve", "Read", "topic", "literal", ("graphrag.dlq.v1",)),
    ("approve", "Write", "topic", "literal", ("graphrag.ingest.v1",)),
    ("approve", "Read", "group", "literal", ("graphrag-mcp-dlq",)),
    ("neo4j", "Read", "topic", "literal", ("graphrag.ingest.v1", "graphrag.query.neo4j.v1")),
    ("neo4j", "Write", "topic", "literal", ("graphrag.reply.v1", "graphrag.dlq.v1")),
    ("neo4j", "Read", "group", "literal", ("graphrag-neo4j", "graphrag-neo4j-query")),
    ("clickhouse", "Read", "topic", "literal", ("graphrag.ingest.v1", "graphrag.query.clickhouse.v1")),
    ("clickhouse", "Write", "topic", "literal", ("graphrag.reply.v1", "graphrag.dlq.v1")),
    ("clickhouse", "Read", "group", "literal", ("graphrag-clickhouse", "graphrag-clickhouse-query")),
    ("enrich", "Read", "topic", "literal", ("graphrag.ingest.v1",)),
    ("enrich", "Write", "topic", "literal", ("graphrag.ingest.v1", "graphrag.dlq.v1")),
    ("enrich", "Read", "group", "literal", ("graphrag-enrich",)),
    ("publisher", "Write", "topic", "literal", ("graphrag.ingest.v1",)),
    ("operator", "Create", "topic", "literal", TOPICS),
    ("operator", "Describe", "topic", "literal", TOPICS),
    ("operator", "AlterConfigs", "topic", "literal", ("graphrag.dlq.v1",)),
    ("monitor", "Describe", "topic", "literal", (*TOPICS, "__consumer_offsets")),
    ("monitor", "Describe", "group", "literal", GROUPS),
    ("monitor", "Describe", "group", "prefixed", (REPLY_GROUP,)),
)
EXPECTED_ACLS = {
    (f"User:CN={principal}", operation, kind, pattern, name)
    for principal, operation, kind, pattern, names in POLICY
    for name in names
}

# Each entry is framed by argc so empty arguments cannot disappear from the trace.
_CLI_STUB = r'''#!/bin/bash
name=${0##*/}
printf '%s\0' "$#" "$name" "$@" >> "$I22_TEST_TRACE"
if [[ $name == docker ]]; then
    printf 'unexpected docker invocation\n' >&2
    exit 97
fi
if [[ $name == "$I22_TEST_FAIL_TOOL" ]]; then
    IFS= read -r n < "$I22_TEST_COUNT"
    printf '%s\n' "$((n+1))" > "$I22_TEST_COUNT"
    if (( n+1 == I22_TEST_FAIL_AT )); then
        printf 'synthetic %s failure\n' "$name" >&2
        exit 73
    fi
fi
'''
_STUBS = dict.fromkeys(("docker", "kafka-acls", "kafka-topics", "kafka-configs"), _CLI_STUB)


def _shell_source(script):
    assert script.is_file(), f"missing {script.name} in deploy/"
    source = script.read_bytes()
    assert source.endswith(b"\n") and b"\r" not in source, "shell script must use LF"
    # The in-container entry point must not wrap or feed a second shell.
    active = b"\n".join(line for line in source.splitlines() if not line.lstrip().startswith(b"#"))
    assert b"<<" not in active and not re.search(rb"\bbash\s+-[^\s]*s", active), "nested shell stdin"
    assert not re.search(rb"\bdocker(?:\.exe)?\b", active), "unexpected Docker dependency"
    return source


def _trace(path):
    fields = iter(path.read_bytes().decode("utf-8").split("\0")[:-1])
    return [(next(fields), tuple(next(fields) for _ in range(int(n)))) for n in fields]


def _run(script, *, overrides=None, fail=None):
    source = _shell_source(script)
    bash = shutil.which("bash")
    assert bash, "Bash is required for the offline CLI tests"
    with tempfile.TemporaryDirectory(prefix="i22-acl-") as temp:
        scratch = Path(temp)
        (scratch / script.name).write_bytes(source)
        (scratch / "bin").mkdir()
        for name, stub in _STUBS.items():
            target = scratch / "bin" / name
            target.write_bytes(stub.encode("utf-8"))
            target.chmod(0o700)
        (scratch / "trace").touch()
        (scratch / "count").write_bytes(b"0\n")
        tool, ordinal = fail or ("", 0)
        env = {k: os.environ[k] for k in ("SYSTEMROOT", "WINDIR", "TMP", "TEMP", "TMPDIR") if k in os.environ}
        env.update(
            PATH=str(scratch / "bin"), HOME=str(scratch), LC_ALL="C", MSYS2_ARG_CONV_EXCL="*",
            I22_TEST_TRACE="./trace", I22_TEST_COUNT="./count",
            I22_TEST_FAIL_TOOL=tool, I22_TEST_FAIL_AT=str(ordinal),
        )
        env.update(overrides or {})
        bootstrap = '''export HOME="$PWD" PATH="$PWD/bin"
for tool in docker kafka-acls kafka-topics kafka-configs; do
    [[ $(type -P "$tool") == "$PATH/$tool" ]] || exit 98
done
exec "$BASH" --noprofile --norc "./$1"
'''
        result = subprocess.run(
            [bash, "--noprofile", "--norc", "-c", bootstrap, "i22-offline", script.name],
            cwd=scratch, env=env, stdin=subprocess.DEVNULL, capture_output=True,
            encoding="utf-8", errors="replace", timeout=30, check=False,
        )
        return result, _trace(scratch / "trace")


def _args(argv, *, switches, options):
    """Only the argv forms used by the three expected Kafka commands."""
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False, exit_on_error=False)
    for flag in switches:
        parser.add_argument(f"--{flag}", action="count", default=0)
    for flag in ("bootstrap-server", "command-config", *options):
        parser.add_argument(f"--{flag}", action="append", default=[])
    try:
        args, unexpected = parser.parse_known_args(argv)
    except argparse.ArgumentError as error:
        pytest.fail(f"malformed Kafka CLI arguments: {error}")
    assert not unexpected, f"unexpected Kafka CLI arguments: {unexpected!r}"
    assert args.bootstrap_server == ["kafka:29092"]
    assert args.command_config == ["/run/bl-kafka/client.properties"]
    return args


def _acl_matrix(calls):
    matrix = set()
    for cli, argv in calls:
        assert cli == "kafka-acls", f"unexpected tool: {cli}"
        args = _args(argv, switches=("add",), options=(
            "allow-principal", "operation", "resource-pattern-type", "topic", "group",
        ))
        assert args.add == 1 and args.allow_principal and args.operation
        assert len(args.resource_pattern_type) <= 1
        pattern = (args.resource_pattern_type or ["literal"])[0]
        resources = [(kind, name) for kind in ("topic", "group") for name in getattr(args, kind)]
        assert resources, "ACL command has no topic or group"
        for principal, op, (kind, name) in itertools.product(args.allow_principal, args.operation, resources):
            matrix.add((principal, op, kind, pattern, name))
    return matrix


def test_isolated_kafka_acl_matches_documented_matrix():
    result, calls = _run(DEPLOY / "kafka_acl.sh")
    assert result.returncode == 0, result.stderr
    actual = _acl_matrix(calls)
    assert actual == EXPECTED_ACLS, (
        f"missing grants: {sorted(EXPECTED_ACLS - actual)}; extra grants: {sorted(actual - EXPECTED_ACLS)}"
    )


@pytest.mark.parametrize("overrides,ret_ms,ret_bytes,dlq_ms", [
    ({}, "604800000", "2147483648", "2592000000"),
    ({"KAFKA_RETENTION_MS": "10000", "KAFKA_RETENTION_BYTES": "4096", "KAFKA_DLQ_RETENTION_MS": "20000"},
     "10000", "4096", "20000"),
], ids=["defaults", "environment-overrides"])
def test_isolated_create_topics(overrides, ret_ms, ret_bytes, dlq_ms):
    result, calls = _run(DEPLOY / "create_topics.sh", overrides=overrides)
    assert result.returncode == 0, result.stderr
    assert [cli for cli, _ in calls] == ["kafka-topics"] * len(TOPICS) + ["kafka-configs"]
    seen = []
    for _, argv in calls[:-1]:
        args = _args(argv, switches=("create", "if-not-exists"),
                     options=("topic", "partitions", "replication-factor", "config"))
        assert args.create == args.if_not_exists == 1
        assert len(args.topic) == 1 and args.topic[0] in TOPICS
        topic = args.topic[0]
        seen.append(topic)
        assert args.partitions == (["3"] if topic == "graphrag.ingest.v1" else ["1"])
        assert args.replication_factor == ["1"]
        retention = dlq_ms if topic == "graphrag.dlq.v1" else ret_ms
        assert sorted(args.config) == sorted([
            f"retention.ms={retention}", f"retention.bytes={ret_bytes}", "compression.type=zstd",
        ])
    assert sorted(seen) == sorted(TOPICS)
    args = _args(calls[-1][1], switches=("alter",), options=("entity-type", "entity-name", "add-config"))
    assert args.alter == 1
    assert args.entity_type == ["topics"] and args.entity_name == ["graphrag.dlq.v1"]
    assert args.add_config == [f"retention.ms={dlq_ms}"]


@pytest.mark.parametrize("script,tool,ordinal", [
    ("kafka_acl.sh", "kafka-acls", 1),
    ("kafka_acl.sh", "kafka-acls", 2),
    ("kafka_acl.sh", "kafka-acls", -1),
    ("create_topics.sh", "kafka-topics", 1),
    ("create_topics.sh", "kafka-topics", 3),
    ("create_topics.sh", "kafka-configs", 1),
])
def test_isolated_script_stops_at_cli_failure(script, tool, ordinal):
    control, expected = _run(DEPLOY / script)
    assert control.returncode == 0, control.stderr
    positions = [i for i, (cli, _) in enumerate(expected) if cli == tool]
    if ordinal == -1:
        ordinal = len(positions)
    assert ordinal >= 1
    assert len(positions) >= ordinal, "positive control did not reach the tested command"
    failed, calls = _run(DEPLOY / script, fail=(tool, ordinal))
    assert f"synthetic {tool} failure" in failed.stderr, "the selected stub did not report failure"
    assert failed.returncode != 0, "CLI refusal was reported as success"
    assert calls == expected[:positions[ordinal - 1] + 1], "continued or retried after CLI refusal"
    assert not re.search(r"\b(?:готово|успешно|done|success(?:fully)?)\b",
                         failed.stdout + "\n" + failed.stderr, re.IGNORECASE), "success banner after CLI refusal"


_GRANT = re.compile(r"\s*(?i:GRANT)\s+([A-Za-z,\s]+?)\s+(?i:ON)\s+graphrag\.chunks\s*;?\s*")


def _only(parent, name):
    items = parent.findall(name)
    assert len(items) == 1, f"expected one <{name}> in <{parent.tag}>"
    return items[0]


def _grants(user):
    grants = _only(user, "grants")
    assert not grants.attrib
    operations = set()
    for query in grants:
        assert query.tag == "query" and not query.attrib and not len(query), f"invalid {user.tag} grant element"
        match = _GRANT.fullmatch(query.text or "")
        assert match, f"invalid {user.tag} grant: only privileges on graphrag.chunks, no grant options"
        operations.update(" ".join(part.upper().split()) for part in match[1].split(","))
    return operations


def test_isolated_clickhouse_users_have_only_table_scoped_permissions():
    path = DEPLOY / "clickhouse-users.xml"
    assert path.is_file(), "missing deploy/clickhouse-users.xml"
    root = ET.parse(path).getroot()
    assert root.tag == "clickhouse"
    users = _only(root, "users")
    profiles = _only(root, "profiles")
    assert sorted(user.tag for user in users) == ["bl_reader", "bl_writer", "default"]
    expected = {
        "bl_reader": ("I22_CH_READER_SHA256", {"SELECT"}),
        "bl_writer": ("I22_CH_WRITER_SHA256", {"SELECT", "INSERT", "ALTER DELETE"}),
    }
    for name, (env_name, wanted) in expected.items():
        user = _only(users, name)
        assert not user.attrib, f"unexpected attributes on {name}"
        assert {child.tag for child in user} <= {"password_sha256_hex", "grants", "profile", "networks", "quota"}, (
            f"{name} contains non-contract settings (e.g. alternate authentication or access management)"
        )
        password = _only(user, "password_sha256_hex")
        assert password.attrib == {"from_env": env_name}, f"wrong hash variable for {name}"
        assert not len(password) and not (password.text or "").strip(), f"inline password material for {name}"
        assert _grants(user) == wanted, f"wrong grant operations for {name}"
        profile_ref = _only(user, "profile")
        assert not profile_ref.attrib and not len(profile_ref)
        profile_name = (profile_ref.text or "").strip()
        assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", profile_name)
        entries = profiles.findall(profile_name)
        if name == "bl_reader":
            profile = _only(profiles, profile_name)
            assert not profile.attrib and not profile.findall("profile"), "reader profile cannot inherit settings"
            readonly = _only(profile, "readonly")
            assert not len(readonly) and not readonly.attrib and (readonly.text or "").strip() == "1"
        elif entries or profile_name != "default":
            profile = _only(profiles, profile_name)
            assert not profile.attrib and not profile.findall("profile"), "writer profile cannot inherit settings"
            assert len(profile.findall("readonly")) <= 1
            assert profile.findtext("readonly", "0").strip() == "0", "writer profile must allow writes"

    default = _only(users, "default")
    networks = _only(default, "networks")
    assert any(node.get("replace") in {"replace", "1"} for node in (users, default, networks)), (
        "default network restriction must replace inherited addresses in users.d"
    )
    assert len(networks), "default requires an explicit loopback allowlist"
    loopback = tuple(map(ipaddress.ip_network, ("127.0.0.0/8", "::1/128")))
    for entry in networks:
        assert entry.tag == "ip" and not entry.attrib and not len(entry), "default must use explicit loopback IPs"
        address = ipaddress.ip_network((entry.text or "").strip(), strict=False)
        assert any(address.version == net.version and address.subnet_of(net) for net in loopback), (
            "default user must not be reachable outside loopback"
        )
    for option in ("access_management", "named_collection_control", "show_named_collections_secrets"):
        assert all(not node.attrib and not len(node) and (node.text or "").strip() == "0"
                   for node in default.findall(option)), f"default explicitly enables {option}"


_KAFKA_PROPERTIES = DEPLOY.parent / "kafka" / "server.properties"
_KAFKA_REQUIRED_PROPERTIES = {
    # One KRaft node on the exact project volume used by the startup wrapper.
    "process.roles": "broker,controller",
    "node.id": "1",
    "controller.quorum.voters": "1@kafka:29093",
    "log.dirs": "/var/lib/kafka/data",
    "listeners": "BROKER://0.0.0.0:29092,CONTROLLER://0.0.0.0:29093",
    "advertised.listeners": "BROKER://kafka:29092",
    "listener.security.protocol.map": "BROKER:SSL,CONTROLLER:SSL",
    "inter.broker.listener.name": "BROKER",
    "controller.listener.names": "CONTROLLER",
    "ssl.client.auth": "required",
    "ssl.endpoint.identification.algorithm": "https",
    # Check only the supplied provider and symbolic TLS references; never resolve them.
    "config.providers": "file",
    "config.providers.file.class": "org.apache.kafka.common.config.provider.FileConfigProvider",
    "config.providers.file.param.allowed.paths": "/run/bl-kafka",
    "ssl.keystore.type": "PKCS12",
    "ssl.keystore.location": "/run/bl-kafka/broker.p12",
    "ssl.keystore.password": "${file:/run/bl-kafka/passwords.properties:store}",
    "ssl.key.password": "${file:/run/bl-kafka/passwords.properties:key}",
    "ssl.truststore.type": "PKCS12",
    "ssl.truststore.location": "/run/bl-kafka/trust.p12",
    "ssl.truststore.password": "${file:/run/bl-kafka/passwords.properties:store}",
    "authorizer.class.name": "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
    "allow.everyone.if.no.acl.found": "false",
    "super.users": "User:CN=broker;User:CN=admin",
    "auto.create.topics.enable": "false",
}


def _assert_kafka_properties(path):
    """Check only the shipped single-line key=value form, not Java Properties."""
    settings = {}
    for number, raw in enumerate(path.read_text(encoding="ascii").split("\n"), 1):
        line = raw.lstrip(" \t")
        if not line or line.startswith(("#", "!")):
            continue
        match = re.fullmatch(r"([a-z0-9_.-]+)=([!-~]*)", line)
        if not match or "\\" in line:
            raise AssertionError(f"unsupported Kafka property form on line {number}")
        key, value = match.groups()
        # Leave KRaft metadata on the sole log.dirs volume via Kafka's default.
        if key == "metadata.log.dir":
            raise AssertionError(f"explicit Kafka property not allowed: {key}")
        if key in settings:
            raise AssertionError(f"duplicate Kafka property: {key}")
        if key.startswith("listener.name."):
            raise AssertionError(f"unexpected listener override: {key}")
        settings[key] = value

    for key, expected in _KAFKA_REQUIRED_PROPERTIES.items():
        if settings.get(key) != expected:
            raise AssertionError(f"missing or incorrect Kafka property: {key}")


def test_isolated_kafka_server_properties_require_mtls_and_deny_default():
    _assert_kafka_properties(_KAFKA_PROPERTIES)


@pytest.mark.parametrize(("key", "value"), [
    pytest.param("node.id", "2", id="wrong-node"),
    pytest.param("node.id", None, id="missing-node"),
    pytest.param("controller.quorum.voters", "1@other.invalid:29093", id="wrong-quorum-address"),
    pytest.param("controller.quorum.voters", None, id="missing-quorum"),
    pytest.param("log.dirs", "/outside-kraft", id="wrong-log-directory"),
    pytest.param("log.dirs", None, id="missing-log-directory"),
    pytest.param("log.dirs", "/var/lib/kafka/data,/outside-kraft", id="extra-outside-log-directory"),
])
def test_isolated_kafka_server_properties_require_single_node_on_project_volume(tmp_path, key, value):
    _assert_kafka_properties(_KAFKA_PROPERTIES)
    lines = _KAFKA_PROPERTIES.read_text(encoding="ascii").splitlines()
    original, = (i for i, line in enumerate(lines) if line.startswith(f"{key}="))
    if value is None:
        del lines[original]
    else:
        changed = f"{key}={value}"
        assert lines[original] != changed
        lines[original] = changed
    mutant = tmp_path / "server.properties"
    mutant.write_text("\n".join(lines) + "\n", encoding="ascii")

    with pytest.raises(AssertionError, match=rf"missing or incorrect Kafka property: {re.escape(key)}$"):
        _assert_kafka_properties(mutant)


@pytest.mark.parametrize("value", [
    pytest.param("/outside-kraft", id="outside-volume"),
    pytest.param("/var/lib/kafka/data", id="same-volume"),
    pytest.param("", id="empty"),
])
def test_isolated_kafka_server_properties_reject_explicit_metadata_log_dir(tmp_path, value):
    source = _KAFKA_PROPERTIES.read_text(encoding="ascii")
    assert source.splitlines().count("log.dirs=/var/lib/kafka/data") == 1
    _assert_kafka_properties(_KAFKA_PROPERTIES)
    mutant = tmp_path / "server.properties"
    mutant.write_text(source.removesuffix("\n") + f"\nmetadata.log.dir={value}\n", encoding="ascii")

    with pytest.raises(AssertionError, match=r"^explicit Kafka property not allowed: metadata\.log\.dir$"):
        _assert_kafka_properties(mutant)


@pytest.mark.parametrize("key", [
    "config.providers",
    "config.providers.file.class",
    "config.providers.file.param.allowed.paths",
    "ssl.keystore.password",
    "ssl.key.password",
    "ssl.truststore.password",
])
def test_isolated_kafka_server_properties_require_file_provider_for_tls(tmp_path, key):
    lines = _KAFKA_PROPERTIES.read_text(encoding="ascii").splitlines(keepends=True)
    missing, = (line for line in lines if line.startswith(f"{key}="))
    lines.remove(missing)
    mutant = tmp_path / "server.properties"
    mutant.write_text("".join(lines), encoding="ascii")

    with pytest.raises(AssertionError, match=rf"missing or incorrect Kafka property: {re.escape(key)}$"):
        _assert_kafka_properties(mutant)


@pytest.mark.parametrize(("key", "value"), [
    pytest.param("listener.security.protocol.map", "BROKER:PLAINTEXT,CONTROLLER:SSL", id="broker-plaintext"),
    pytest.param("listener.security.protocol.map", "BROKER:SSL,CONTROLLER:PLAINTEXT", id="controller-plaintext"),
    pytest.param("ssl.client.auth", "requested", id="optional-client-cert"),
    pytest.param("ssl.endpoint.identification.algorithm", "", id="no-hostname-check"),
    pytest.param("authorizer.class.name", "", id="no-authorizer"),
    pytest.param("allow.everyone.if.no.acl.found", "true", id="allow-default"),
    pytest.param("super.users", "User:CN=broker;User:CN=admin;User:CN=publisher", id="extra-super-user"),
    pytest.param("auto.create.topics.enable", "true", id="auto-create-topics"),
])
def test_isolated_kafka_server_properties_detect_one_weakened_setting(tmp_path, key, value):
    source = _KAFKA_PROPERTIES.read_text(encoding="ascii")
    old = f"{key}={_KAFKA_REQUIRED_PROPERTIES[key]}"
    assert source.splitlines().count(old) == 1 and value != _KAFKA_REQUIRED_PROPERTIES[key]
    mutant = tmp_path / "server.properties"
    mutant.write_text(source.replace(old, f"{key}={value}", 1), encoding="ascii")

    with pytest.raises(AssertionError, match=rf"missing or incorrect Kafka property: {re.escape(key)}$"):
        _assert_kafka_properties(mutant)


@pytest.mark.parametrize(("line", "reason"), [
    pytest.param("ssl.client.auth=required", "duplicate Kafka property", id="identical-duplicate"),
    pytest.param("ssl.client.auth=none", "duplicate Kafka property", id="shadowed-duplicate"),
    pytest.param("listener.name.broker.ssl.client.auth=none", "unexpected listener override", id="broker-client-cert"),
    pytest.param("listener.name.controller.ssl.client.auth=none", "unexpected listener override", id="controller-client-cert"),
    pytest.param("listener.name.broker.ssl.endpoint.identification.algorithm=", "unexpected listener override", id="broker-hostname"),
    pytest.param("listener.name.controller.ssl.endpoint.identification.algorithm=", "unexpected listener override", id="controller-hostname"),
    pytest.param(r"ssl\.client.auth=none", "unsupported Kafka property form", id="escaped-key"),
    pytest.param("ssl.client.auth: none", "unsupported Kafka property form", id="alternate-separator"),
])
def test_isolated_kafka_server_properties_detect_one_shadowing_entry(tmp_path, line, reason):
    mutant = tmp_path / "server.properties"
    # Insert before the original so naive last-value parsing would miss the duplicates.
    mutant.write_text(line + "\n" + _KAFKA_PROPERTIES.read_text(encoding="ascii"), encoding="ascii")

    with pytest.raises(AssertionError, match=reason):
        _assert_kafka_properties(mutant)
