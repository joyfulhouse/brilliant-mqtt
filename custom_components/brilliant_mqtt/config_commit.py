"""Commit a complete bridge configuration from one private SSH input stream."""

from __future__ import annotations

import hashlib
import shlex

from .const import PANEL_ENV_FILE, PANEL_STAGED_DIR, PANEL_UNIT_FILE, SERVICE_NAME

_LIMIT = 256 * 1024
_PATHS = (
    PANEL_UNIT_FILE,
    PANEL_ENV_FILE,
    f"{PANEL_STAGED_DIR}/{SERVICE_NAME}.service",
    f"{PANEL_STAGED_DIR}/{SERVICE_NAME}.env",
)

# No data from the environment file or its fingerprint belongs in an exec log.
# The SSH transport authenticates the stream. A trailer detects truncation
# before any files are prepared, even when a disconnect is delivered as EOF.
_COMMIT = r"""
import hashlib, os, signal, stat, sys, tempfile

def commit():
    signal.alarm(90)
    size, split = map(int, sys.argv[1:3])
    paths = sys.argv[3:]
    packet = sys.stdin.buffer.read(size + 33)
    body = packet[:-32]
    if len(body) != size or hashlib.sha256(body).digest() != packet[-32:]:
        raise ValueError
    os.umask(0o077)
    prepared = {}
    try:
        for index, path in enumerate(paths):
            folder = os.path.dirname(path)
            if os.path.realpath(folder) != folder:
                raise ValueError
            if index == 2:
                os.makedirs(folder, mode=0o755, exist_ok=True)
            if os.path.lexists(path):
                info = os.lstat(path)
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                    raise ValueError
            fd, tmp = tempfile.mkstemp(prefix=".brilliant-config-", dir=folder)
            prepared[path] = tmp
            with os.fdopen(fd, "wb") as stream:
                stream.write(body[split:] if index % 2 else body[:split])
                stream.flush()
                os.fchmod(fd, 0o600 if index % 2 else 0o644)
                os.fsync(fd)
        for path in paths:
            os.replace(prepared[path], path)
            del prepared[path]
        for folder in sorted(set(map(os.path.dirname, paths))):
            fd = os.open(folder, os.O_DIRECTORY | os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        for tmp in prepared.values():
            os.unlink(tmp)

try:
    commit()
    print("CONFIG_COMMITTED")
except Exception:
    sys.exit(1)
"""


def config_packet(unit: bytes, env: bytes) -> tuple[str, bytes]:
    """Return a fixed command and a separate, bounded stdin packet."""
    if not unit or not env or len(unit) + len(env) > _LIMIT:
        raise ValueError("invalid_config_size")
    body = unit + env
    command = shlex.join(
        [
            "/data/switch-embedded/env/bin/python3",
            "-ISB",
            "-c",
            _COMMIT,
            str(len(body)),
            str(len(unit)),
            *_PATHS,
        ]
    )
    return "exec " + command, body + hashlib.sha256(body).digest()
