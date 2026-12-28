#!/usr/bin/env python3
"""Generate one throwaway Kafka mTLS PKI: python scripts/kafka_pki.py OUTPUT.

Requires cryptography (tested with 51.0.1). OUTPUT must not exist; its parent
must already exist and be under the operator's control. Use a private local
filesystem, outside version control. Every run creates a new, unsaved CA key.
The output contains unencrypted client PEM keys and plaintext store passwords.

Bind-mount only the consuming role's directory read-only at /run/bl-kafka.
On Linux the directories/files are owner-only (0700/0600). In the current
images, plan for broker/healthcheck appuser UID:GID 1000:1000 (cp-kafka 7.7.1)
and UID:GID 0:0 for the MCP and the neo4j, clickhouse and enrich Python
workers (their Dockerfiles do not set USER; these are not the DB processes).
For admin, operator, monitor, publisher, reader and client use the actual UID
and GID of the launcher. Verify these IDs and map them to the host if using
user namespaces. Set the owner of the exported role directory and its files
accordingly before mounting; do not make a role readable by other consumers.
On Windows, the new root receives a protected ACL for the invoking user;
its descendants inherit that ACL. Use a private Linux filesystem with matching
numeric ownership if Windows bind mounts cannot preserve Linux permissions.

Broker FileConfigProvider (alias file) references:
${file:/run/bl-kafka/passwords.properties:store} for both stores and
${file:/run/bl-kafka/passwords.properties:key} for the private key.
Use broker/client.properties for the healthcheck. Other roles have Java CLI
client.properties and PEM ca.pem, client.pem, client.key for librdkafka.
"""

import argparse
import ipaddress
import os
import secrets
import shutil
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID

ROLES = (
    "broker", "admin", "operator", "monitor", "mcp", "neo4j", "clickhouse",
    "enrich", "publisher", "reader", "client",
)
MOUNT = "/run/bl-kafka"


def _mkdir_private(path):
    if os.name == "posix":
        path.mkdir(mode=0o700)
        return
    if os.name != "nt":
        raise OSError("unsupported platform")

    # Windows chmod is not access control. Create the directory atomically
    # with a protected DACL; children inherit access for the current user only.
    import ctypes
    import re
    import subprocess
    from ctypes import wintypes

    whoami = Path(os.environ["SystemRoot"]) / "System32" / "whoami.exe"
    identity = subprocess.check_output(
        [str(whoami), "/user", "/fo", "csv", "/nh"], stderr=subprocess.DEVNULL,
    )
    match = re.search(rb',\s*"(S-1-\d+(?:-\d+)+)"\s*$', identity)
    if not match:
        raise OSError("cannot obtain Windows user SID")
    sid = match.group(1).decode("ascii")

    class SecurityAttributes(ctypes.Structure):
        _fields_ = [
            ("length", wintypes.DWORD),
            ("descriptor", ctypes.c_void_p),
            ("inherit_handle", wintypes.BOOL),
        ]

    advapi = ctypes.WinDLL("advapi32", use_last_error=True)
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    volume_path = kernel.GetVolumePathNameW
    volume_path.argtypes = [wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD]
    volume_path.restype = wintypes.BOOL
    volume_info = kernel.GetVolumeInformationW
    volume_info.argtypes = [
        wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD), ctypes.POINTER(wintypes.DWORD),
        ctypes.POINTER(wintypes.DWORD), wintypes.LPWSTR, wintypes.DWORD,
    ]
    volume_info.restype = wintypes.BOOL
    volume = ctypes.create_unicode_buffer(32768)
    flags = wintypes.DWORD()
    if not volume_path(str(path.parent.resolve(strict=True)), volume, len(volume)):
        raise ctypes.WinError(ctypes.get_last_error())
    if not volume_info(volume.value, None, 0, None, None, ctypes.byref(flags), None, 0):
        raise ctypes.WinError(ctypes.get_last_error())
    if not flags.value & 0x8:  # FILE_PERSISTENT_ACLS
        raise OSError("OUTPUT filesystem does not support persistent ACLs")

    convert = advapi.ConvertStringSecurityDescriptorToSecurityDescriptorW
    convert.argtypes = [
        wintypes.LPCWSTR, wintypes.DWORD, ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(wintypes.DWORD),
    ]
    convert.restype = wintypes.BOOL
    create = kernel.CreateDirectoryW
    create.argtypes = [wintypes.LPCWSTR, ctypes.POINTER(SecurityAttributes)]
    create.restype = wintypes.BOOL
    free = kernel.LocalFree
    free.argtypes = [ctypes.c_void_p]
    free.restype = ctypes.c_void_p

    descriptor = ctypes.c_void_p()
    if not convert(f"D:P(A;OICI;FA;;;{sid})", 1, ctypes.byref(descriptor), None):
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        attributes = SecurityAttributes(ctypes.sizeof(SecurityAttributes), descriptor, False)
        if not create(str(path), ctypes.byref(attributes)):
            error = ctypes.get_last_error()
            if error in (80, 183):  # ERROR_FILE_EXISTS, ERROR_ALREADY_EXISTS
                raise FileExistsError
            raise ctypes.WinError(error)
    finally:
        free(descriptor)


def _write(path, data):
    # Exclusive even within the newly created private directory.
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0), 0o600)
    with os.fdopen(fd, "wb") as handle:
        handle.write(data)


def _name(cn):
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, cn)])


def _certificate(cn, key, issuer, issuer_key, start, end):
    is_ca = issuer is None
    subject = _name(cn)
    public_key = key.public_key()
    builder = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject if is_ca else issuer.subject)
        .public_key(public_key)
        .serial_number(x509.random_serial_number())
        .not_valid_before(start)
        .not_valid_after(end)
        .add_extension(x509.BasicConstraints(ca=is_ca, path_length=0 if is_ca else None), critical=True)
        .add_extension(x509.KeyUsage(
            digital_signature=not is_ca, content_commitment=False,
            key_encipherment=not is_ca, data_encipherment=False, key_agreement=False,
            key_cert_sign=is_ca, crl_sign=is_ca, encipher_only=False, decipher_only=False,
        ), critical=True)
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(public_key), critical=False)
        .add_extension(x509.AuthorityKeyIdentifier.from_issuer_public_key(issuer_key.public_key()), critical=False)
    )
    if not is_ca:
        usage = [ExtendedKeyUsageOID.CLIENT_AUTH]
        if cn == "broker":
            usage.append(ExtendedKeyUsageOID.SERVER_AUTH)
            builder = builder.add_extension(x509.SubjectAlternativeName([
                x509.DNSName("kafka"), x509.DNSName("localhost"),
                x509.IPAddress(ipaddress.IPv4Address("127.0.0.1")),
            ]), critical=False)
        builder = builder.add_extension(x509.ExtendedKeyUsage(usage), critical=False)
    return builder.sign(issuer_key, hashes.SHA256())


def _properties(path, settings):
    _write(path, "".join(f"{name}={value}\n" for name, value in settings.items()).encode("ascii"))


def _generate(output):
    now = datetime.now(timezone.utc)
    start = now - timedelta(minutes=5)
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    ca = _certificate("Black Library Kafka temporary CA", ca_key, None, ca_key, start, now + timedelta(days=31))
    ca_pem = ca.public_bytes(serialization.Encoding.PEM)
    ca_entry = pkcs12.PKCS12Certificate(ca, b"ca")

    for role in ROLES:
        directory = output / role
        directory.mkdir(mode=0o700 if os.name == "posix" else 0o777)
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        cert = _certificate(role, key, ca, ca_key, start, now + timedelta(days=30))
        password = secrets.token_hex(32)
        encryption = serialization.BestAvailableEncryption(password.encode("ascii"))
        store = "broker.p12" if role == "broker" else "client.p12"
        _write(directory / store, pkcs12.serialize_key_and_certificates(
            role.encode("ascii"), key, cert, [ca], encryption,
        ))
        # Java needs a trustedCertEntry, not just a certificate bag.
        _write(directory / "trust.p12", pkcs12.serialize_java_truststore([ca_entry], encryption))
        _properties(directory / "client.properties", {
            "security.protocol": "SSL",
            "ssl.endpoint.identification.algorithm": "https",
            "ssl.keystore.type": "PKCS12",
            "ssl.keystore.location": f"{MOUNT}/{store}",
            "ssl.keystore.password": password,
            "ssl.key.password": password,
            "ssl.truststore.type": "PKCS12",
            "ssl.truststore.location": f"{MOUNT}/trust.p12",
            "ssl.truststore.password": password,
        })
        if role == "broker":
            _properties(directory / "passwords.properties", {"store": password, "key": password})
        else:
            _write(directory / "ca.pem", ca_pem)
            _write(directory / "client.pem", cert.public_bytes(serialization.Encoding.PEM))
            _write(directory / "client.key", key.private_bytes(
                serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption(),
            ))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("output", metavar="OUTPUT", type=Path, help="new directory under an existing private parent")
    output = parser.parse_args().output
    try:
        _mkdir_private(output)
    except FileExistsError:
        print("kafka_pki: OUTPUT already exists; nothing changed", file=sys.stderr)
        return 1
    except Exception:
        print("kafka_pki: could not create private OUTPUT", file=sys.stderr)
        return 1

    try:
        _generate(output)
    except (Exception, KeyboardInterrupt):
        try:
            shutil.rmtree(output)
        except OSError:
            print("kafka_pki: generation failed; remove partial OUTPUT securely", file=sys.stderr)
        else:
            print("kafka_pki: generation failed; partial OUTPUT removed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
