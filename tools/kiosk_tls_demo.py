"""Disposable loopback identities only. Never provision or store real grants here."""

from __future__ import annotations

import hashlib
import ssl
import subprocess
import tempfile
from pathlib import Path


def _certificate(directory: Path, name: str, usage: str) -> tuple[Path, Path, str]:
    certificate, key = directory / name, directory / f"{name}.key"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:P-256",
            "-nodes",
            "-days",
            "1",
            "-subj",
            f"/CN={name}",
            "-addext",
            f"subjectAltName=DNS:{name}",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-addext",
            "keyUsage=critical,digitalSignature",
            "-addext",
            f"extendedKeyUsage={usage}",
            "-keyout",
            str(key),
            "-out",
            str(certificate),
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=True,
        timeout=5,
    )
    pin = hashlib.sha256(ssl.PEM_cert_to_DER_cert(certificate.read_text())).hexdigest()
    return certificate, key, pin


def synthetic_contexts() -> tuple[ssl.SSLContext, str, ssl.SSLContext, str]:
    """Generate unrelated per-run leaf certificates, trusting no other identities."""
    with tempfile.TemporaryDirectory(prefix="offline-room-") as directory:
        host_cert, host_key, host_pin = _certificate(
            Path(directory), "kiosk-host.invalid", "serverAuth"
        )
        relay_cert, relay_key, relay_pin = _certificate(
            Path(directory), "kiosk-relay.invalid", "clientAuth"
        )
        host = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        host.num_tickets = 0
        client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        for context, certificate, key, peer in (
            (host, host_cert, host_key, relay_cert),
            (client, relay_cert, relay_key, host_cert),
        ):
            context.minimum_version = ssl.TLSVersion.TLSv1_3
            context.verify_mode = ssl.CERT_REQUIRED
            context.load_cert_chain(certificate, key)
            context.load_verify_locations(cafile=str(peer))
        return host, relay_pin, client, host_pin
