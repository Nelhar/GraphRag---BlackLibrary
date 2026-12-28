"""Kafka transport contract, without importing workers or opening connections."""

import ast
import builtins
import importlib
import io
import os
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TLS_FILES = {
    "ssl.ca.location": "ca.pem",
    "ssl.certificate.location": "client.pem",
    "ssl.key.location": "client.key",
}
TLS_SETTINGS = {
    "security.protocol": "SSL",
    "ssl.endpoint.identification.algorithm": "https",
    "enable.ssl.certificate.verification": True,
}


def _client_calls():
    # CLI modules can do real work on import. Inspect the literal passed to
    # librdkafka instead of executing the enclosing module or its dependencies.
    for directory in ("common", "mcp", "workers", "scripts"):
        for path in sorted((ROOT / directory).rglob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8-sig"), filename=str(path))
            constructors = {}
            kafka_modules = set()
            for node in ast.walk(tree):
                if isinstance(node, ast.ImportFrom) and node.module == "confluent_kafka":
                    constructors.update({a.asname or a.name: a.name for a in node.names
                                         if a.name in {"Producer", "Consumer"}})
                if isinstance(node, ast.Import):
                    kafka_modules.update(a.asname or a.name for a in node.names
                                         if a.name == "confluent_kafka")
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                func = node.func
                if isinstance(func, ast.Name) and func.id in constructors:
                    name = constructors[func.id]
                elif (isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name)
                      and func.value.id in kafka_modules and func.attr in {"Producer", "Consumer"}):
                    name = func.attr
                else:
                    continue
                yield pytest.param(tree, node, id=f"{path.relative_to(ROOT).as_posix()}:{node.lineno}:{name}")


def _is_tls_call(node, functions, modules):
    if not isinstance(node, ast.Call) or node.args or node.keywords:
        return False
    func = node.func
    if isinstance(func, ast.Name):
        return func.id in functions
    return (isinstance(func, ast.Attribute) and func.attr == "kafka_tls"
            and ast.unparse(func.value) in modules)


CLIENT_CALLS = list(_client_calls())


def test_production_kafka_inventory_is_not_empty():
    assert CLIENT_CALLS, "Kafka client inventory found no production constructors"


@pytest.mark.parametrize("tree, call", CLIENT_CALLS)
def test_kafka_client_config_cannot_omit_or_override_mtls(tree, call):
    functions = set()
    modules = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "common.kafka_security":
            functions.update(a.asname or a.name for a in node.names if a.name == "kafka_tls")
        if isinstance(node, ast.ImportFrom) and node.module == "common":
            modules.update(a.asname or a.name for a in node.names if a.name == "kafka_security")
        if isinstance(node, ast.Import):
            modules.update(a.asname or a.name for a in node.names if a.name == "common.kafka_security")

    config = call.args[0] if call.args else next(
        (part.value for part in call.keywords if part.arg == "conf"), None
    )
    assert isinstance(config, ast.Dict), "Expected a Kafka config dict with **kafka_tls()"
    tls_entries = [i for i, (key, value) in enumerate(zip(config.keys, config.values))
                   if key is None and _is_tls_call(value, functions, modules)]
    assert tls_entries, "Kafka config does not merge **common.kafka_security.kafka_tls()"
    for key in config.keys[tls_entries[-1] + 1:]:
        assert (isinstance(key, ast.Constant) and isinstance(key.value, str)
                and key.value not in TLS_SETTINGS and not key.value.startswith("ssl.")), (
            "Kafka config can override mTLS after merging kafka_tls()"
        )
    assert not any(part.arg is None or part.arg in TLS_SETTINGS or part.arg.startswith("ssl.")
                   for part in call.keywords), "Kafka constructor kwargs can override mTLS"


@pytest.mark.parametrize("tls_dir", [None, "custom pki"], ids=["default-directory", "override-directory"])
def test_kafka_tls_enforces_ssl_without_reading_certificate_files(monkeypatch, tls_dir):
    assert importlib.util.find_spec("common.kafka_security") is not None, (
        "common.kafka_security.kafka_tls() is missing"
    )
    module = importlib.import_module("common.kafka_security")
    if tls_dir is None:
        monkeypatch.delenv("BL_KAFKA_TLS_DIR", raising=False)
        expected_dir = Path("/run/bl-kafka")
    else:
        expected_dir = ROOT / "tests" / tls_dir
        monkeypatch.setenv("BL_KAFKA_TLS_DIR", str(expected_dir))
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    monkeypatch.setenv("KAFKA_SSL_ENDPOINT_IDENTIFICATION_ALGORITHM", "none")
    monkeypatch.setenv("KAFKA_ENABLE_SSL_CERTIFICATE_VERIFICATION", "false")

    def no_file_access(*args, **kwargs):
        pytest.fail("kafka_tls() must leave TLS file access and validation to librdkafka")

    with monkeypatch.context() as patch:
        for owner, name in ((builtins, "open"), (io, "open"), (os, "open"), (os, "stat")):
            patch.setattr(owner, name, no_file_access)
        config = module.kafka_tls()

    assert isinstance(config, dict)
    assert config["enable.ssl.certificate.verification"] is True
    assert {key: config[key] for key in TLS_SETTINGS} == TLS_SETTINGS
    for key, filename in TLS_FILES.items():
        assert Path(config[key]) == expected_dir / filename
