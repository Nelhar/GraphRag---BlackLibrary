"""Mandatory TLS settings for librdkafka clients."""

import os
from pathlib import Path


def kafka_tls() -> dict[str, str | bool]:
    """Require mTLS and leave certificate loading to librdkafka."""
    tls_dir = Path(os.environ.get("BL_KAFKA_TLS_DIR") or "/run/bl-kafka")
    return {
        "security.protocol": "SSL",
        "enable.ssl.certificate.verification": True,
        "ssl.endpoint.identification.algorithm": "https",
        "ssl.ca.location": str(tls_dir / "ca.pem"),
        "ssl.certificate.location": str(tls_dir / "client.pem"),
        "ssl.key.location": str(tls_dir / "client.key"),
    }


def kafka_bootstrap_servers(override: str | None = None) -> str:
    """Resolve an explicit address or use the container-network broker."""
    if override is not None:
        return override
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
