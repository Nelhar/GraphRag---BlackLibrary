"""Static deployment checks: no Compose interpolation, Docker, or PKI access."""

import re
from pathlib import Path, PurePosixPath

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
PROPERTIES = Path("kafka/server.properties")
PKI_ROOT = "${BL_KAFKA_PKI_DIR:-./.kafka-pki}"
CLIENT_TLS_DIR = "/run/bl-kafka"


@pytest.fixture(scope="module")
def services():
    return yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"]


def _environment(service):
    environment = service.get("environment", {})
    if isinstance(environment, list):
        return dict(entry.split("=", 1) if "=" in entry else (entry, None) for entry in environment)
    return environment


def _volumes(service):
    for volume in service.get("volumes", []):
        if isinstance(volume, dict):
            yield volume.get("source", ""), volume["target"], volume.get("read_only", False)
        else:
            # Keep Compose defaults like ${DIR:-./pki} in the source field.
            mount = re.fullmatch(r"(.+):(/[^:]+)(?::([^:]+))?", volume)
            if mount:
                source, target, modes = mount.groups()
                yield source, target, "ro" in (modes or "").split(",")
            else:
                yield "", volume, False


def _is_pki(source):
    return "BL_KAFKA_PKI_DIR" in source or ".kafka-pki" in PurePosixPath(source).parts


@pytest.fixture(scope="module")
def broker_properties(services):
    path = ROOT / PROPERTIES
    if not path.is_file():
        # Pre-0.2.2 ran from Confluent env settings; inspect those for a
        # behavioral RED, not just for the absence of the new file.
        return {key.removeprefix("KAFKA_").lower().replace("_", "."): str(value)
                for key, value in _environment(services["kafka"]).items() if key.startswith("KAFKA_")}
    properties = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith(("#", "!")):
            key, *value = re.split(r"\s*[:=]\s*|\s+", line, maxsplit=1)
            properties[key] = value[0] if value else ""
    return properties


def _csv(value):
    return [entry.strip() for entry in value.split(",") if entry.strip()]


def _pairs(value, separator):
    return dict(tuple(part.strip() for part in entry.split(separator, 1)) for entry in _csv(value))


def test_kafka_broker_uses_repo_config_and_generated_pki(services):
    broker = services["kafka"]
    mounts = list(_volumes(broker))
    assert (ROOT / PROPERTIES).is_file(), "Missing repository kafka/server.properties"
    config = [target for source, target, _ in mounts if PurePosixPath(source) == PurePosixPath(PROPERTIES)]
    assert len(config) == 1, "Broker must mount the repository server.properties"
    launch = [broker.get("command"), broker.get("entrypoint"), *_environment(broker).values()]
    assert any(config[0] in str(part) for part in launch), "Broker launcher must use the mounted server.properties"
    assert any(_is_pki(source) for source, _, _ in mounts), "Broker must mount generated PKI"


def test_kafka_broker_uses_kraft_standard_authorizer(broker_properties):
    assert broker_properties.get("authorizer.class.name") == "org.apache.kafka.metadata.authorizer.StandardAuthorizer"


def test_kafka_broker_denies_access_without_matching_acl(broker_properties):
    assert broker_properties.get("allow.everyone.if.no.acl.found", "false").lower() == "false"


def test_kafka_broker_does_not_publish_a_host_port(services):
    broker = services["kafka"]
    assert not broker.get("ports"), "Broker must not publish host ports, even on loopback"
    assert broker.get("network_mode") != "host"


def test_broker_requires_mtls_on_broker_and_controller_listeners(broker_properties):
    props = broker_properties
    listeners = _pairs(props.get("listeners", ""), "://")
    controller_names = _csv(props.get("controller.listener.names", ""))
    broker_name = props.get("inter.broker.listener.name")
    assert len(controller_names) == 1 and broker_name not in controller_names
    protocols = _pairs(props.get("listener.security.protocol.map", ""), ":")
    expected_names = {broker_name, *controller_names}
    for name in sorted(expected_names, key=str):
        assert protocols.get(name) == "SSL", f"{name} listener is not SSL"
        client_auth = props.get(f"listener.name.{name.lower()}.ssl.client.auth", props.get("ssl.client.auth"))
        assert client_auth == "required", f"{name} listener must require client certificates"
    assert set(listeners) == expected_names, "Only the internal broker and controller listeners are expected"
    assert listeners[broker_name].endswith(":29092")
    assert _pairs(props.get("advertised.listeners", ""), "://") == {broker_name: "kafka:29092"}


@pytest.mark.parametrize(("service", "role"), [
    ("mcp", "mcp"), ("worker-neo4j", "neo4j"),
    ("worker-clickhouse", "clickhouse"), ("worker-enrich", "enrich"),
])
def test_compose_clients_mount_only_their_own_keys_read_only(services, service, role):
    app = services[service]
    environment = _environment(app)
    assert environment.get("KAFKA_BOOTSTRAP_SERVERS") == "kafka:29092"
    assert environment.get("BL_KAFKA_TLS_DIR", CLIENT_TLS_DIR) == CLIENT_TLS_DIR
    tls_dir = PurePosixPath(CLIENT_TLS_DIR)
    pki_mounts = []
    for source, target, read_only in _volumes(app):
        destination = PurePosixPath(target)
        if _is_pki(source) or destination.is_relative_to(tls_dir) or tls_dir.is_relative_to(destination):
            pki_mounts.append((PurePosixPath(source), destination, read_only))
    assert pki_mounts == [(PurePosixPath(f"{PKI_ROOT}/{role}"), tls_dir, True)]
