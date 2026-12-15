"""Optional Linux tmpfs veto shared by the independently deployed phase readers."""

from __future__ import annotations

import hashlib
import os
import stat
import sys
from collections.abc import Iterator
from contextlib import contextmanager

from .phase_record import PhaseRecord

_DEV = "/dev"
_ROOT = 0
_PRIVATE = "brilliant-mqtt-bus-veto"
_CURRENT = "revoked-v1"
LIMIT = 16
_SIZE = 32


def _independent_tmpfs(fd: int, marker_device: int) -> bool:
    """Match the open directory's filesystem, not just a mount name or ID."""
    device = os.fstat(fd).st_dev
    if device == marker_device:
        return False
    number = f"{os.major(device)}:{os.minor(device)}".encode()
    with open("/proc/self/mountinfo", "rb") as mounts:
        for line in mounts.read(262144).split(b"\n")[:-1]:
            mount, _, filesystem = line.partition(b" - ")
            if mount.split(maxsplit=3)[2:3] == [number] and filesystem.startswith(b"tmpfs "):
                return True
    return False


@contextmanager
def _directory(name: str, parent: int | None = None) -> Iterator[int]:
    fd = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        if os.fstat(fd).st_uid != _ROOT:
            raise PermissionError("untrusted directory owner")
        yield fd
    finally:
        os.close(fd)


@contextmanager
def _store(marker_device: int) -> Iterator[int]:
    if not sys.platform.startswith("linux") or os.geteuid() != _ROOT:
        raise PermissionError("requires Linux and root")
    with _directory(_DEV) as dev, _directory("shm", dev) as shared:
        info = os.fstat(shared)
        if os.fstat(dev).st_mode & 0o022 or stat.S_IMODE(info.st_mode) != 0o1777:
            raise PermissionError("untrusted shared memory directory")
        with _directory(_PRIVATE, shared) as private:
            metadata = os.fstat(private)
            if metadata.st_dev != info.st_dev or stat.S_IMODE(metadata.st_mode) != 0o700:
                raise PermissionError("untrusted veto directory")
            if not _independent_tmpfs(private, marker_device):
                raise PermissionError("not independent tmpfs")
            yield private


def _entries(directory: int) -> list[bytes]:
    try:
        fd = os.open(_CURRENT, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
    except FileNotFoundError:
        return []
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != _ROOT
            or info.st_dev != os.fstat(directory).st_dev
            or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) != 0o600
            or not 0 < info.st_size <= LIMIT * _SIZE
            or info.st_size % _SIZE
        ):
            raise PermissionError("invalid veto file")
        data = os.read(fd, info.st_size + 1)
        if len(data) != info.st_size:
            raise OSError("incomplete veto read")
        return [data[offset : offset + _SIZE] for offset in range(0, len(data), _SIZE)]
    finally:
        os.close(fd)


def token(path: str, record: PhaseRecord) -> bytes:
    """Bind the exact v2 attempt, including boot, PID, start tick and both clocks."""
    marker = (
        f"v2 bus {record.pid} {record.process_generation} {record.boot_id} "
        f"{record.failure_started_at} {record.bus_updated_at} attempt"
    )
    return hashlib.sha256(os.fsencode(path) + b"\0" + marker.encode()).digest()


def revoked(marker_device: int, attempt: bytes) -> bool:
    """Only a positive match can change the original attribution decision."""
    try:
        with _store(marker_device) as directory:
            return attempt in _entries(directory)
    except OSError:
        return False
