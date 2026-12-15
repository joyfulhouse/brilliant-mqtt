"""Read-only rollback slot proof, sent to the panel's Python 3.10 over pinned SSH."""

from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any


class AmbiguousInventory(Exception):
    """The inventory cannot establish exclusive ownership."""


def _require(condition: bool) -> None:
    if not condition:
        raise AmbiguousInventory


def _stable(before: os.stat_result, after: os.stat_result) -> bool:
    return os.path.samestat(before, after) and before.st_ctime_ns == after.st_ctime_ns


@contextmanager
def _directory(name: str, parent: int | None = None, *, private: bool = False) -> Iterator[int]:
    descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY, dir_fd=parent)
    try:
        opened = os.fstat(descriptor)
        if private:
            _require(opened.st_uid == os.geteuid() and stat.S_IMODE(opened.st_mode) == 0o700)
        yield descriptor
        _require(_stable(opened, os.stat(name, dir_fd=parent, follow_symlinks=False)))
    finally:
        os.close(descriptor)


def _present(parent: int, name: str) -> bool:
    try:
        os.stat(name, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return False
    return True


def _names(parent: int, limit: int) -> set[str]:
    names: set[str] = set()
    with os.scandir(parent) as entries:
        for entry in entries:
            _require(len(names) < limit)
            names.add(entry.name)
    return names


def _read(parent: int, name: str, limit: int, *, digest_only: bool = False) -> bytes:
    before = os.stat(name, dir_fd=parent, follow_symlinks=False)
    _require(
        stat.S_ISREG(before.st_mode)
        and before.st_nlink == 1
        and before.st_uid == os.geteuid()
        and stat.S_IMODE(before.st_mode) == 0o600
        and 0 < before.st_size <= limit
    )
    descriptor = os.open(name, os.O_NOFOLLOW | os.O_RDONLY | os.O_NONBLOCK, dir_fd=parent)
    try:
        _require(_stable(before, os.fstat(descriptor)))
        digest = hashlib.sha256()
        contents = bytearray()
        remaining = before.st_size
        while remaining:
            chunk = os.read(descriptor, min(remaining, 262144))
            _require(bool(chunk))
            remaining -= len(chunk)
            if digest_only:
                digest.update(chunk)
            else:
                contents.extend(chunk)
        _require(_stable(before, os.stat(name, dir_fd=parent, follow_symlinks=False)))
        return digest.digest() if digest_only else bytes(contents)
    finally:
        os.close(descriptor)


def _capture(parent: int, expected: dict[str, Any]) -> str | None:
    identifier = expected["identifier"]
    with _directory(identifier, parent, private=True) as capture:
        _require(_names(capture, 2) == {"complete.json", "baseline.tar"})
        encoded = _read(capture, "complete.json", 8 * 1024 * 1024)
        _require(hashlib.sha256(encoded).hexdigest() == expected["digest"])
        manifest = json.loads(encoded)
        _require(manifest["identifier"] == identifier)
        identities = {key: item for key, item in manifest["identities"].items() if item is not None}
        _require(identities == expected["identities"])
        archive = _read(capture, "baseline.tar", 64 * 1024 * 1024, digest_only=True)
        _require(archive.hex() == manifest["archive_digest"])
        target = manifest["release_target"]
        if any(item["layout"] == "release_link" for item in identities.values()):
            _require(isinstance(target, str))
            return str(target)
        _require(target is None)
        return None


def _inventory(
    root: str, expected: dict[str, Any] | None, replacement: dict[str, Any] | None = None
) -> str:
    _require(replacement is None or expected is not None)
    try:
        os.lstat(root)
    except FileNotFoundError:
        _require(expected is None)
        return "ready"
    with _directory(root) as panel:
        pins: dict[str, str] = {}
        if _present(panel, ".rollback"):
            with _directory(".rollback", panel, private=True) as parent:
                names = _names(parent, 1 if replacement is None else 2)
                if expected is not None:
                    references = [expected] if replacement is None else [expected, replacement]
                    _require(len(names) == len(references))
                    _require(names == {ref["identifier"] for ref in references})
                    for ref in references:
                        target = _capture(parent, ref)
                        if target is not None:
                            _require(target not in pins)
                            pins[target] = ref["identifier"]
                elif names:
                    name = names.pop()
                    _require(re.fullmatch("[0-9a-f]{32}", name) is not None)
                    with _directory(name, parent, private=True) as capture:
                        _require(_names(capture, 2) == {"complete.json", "baseline.tar"})
                        _require(stat.S_ISREG(os.lstat("complete.json", dir_fd=capture).st_mode))
                    return "occupied"
        else:
            _require(expected is None)
        if _present(panel, "releases"):
            with _directory("releases", panel) as releases:
                for name in _names(releases, 512):
                    # A stray file, link or device is unexpected, not a read failure.
                    entry = os.stat(name, dir_fd=releases, follow_symlinks=False)
                    _require(stat.S_ISDIR(entry.st_mode))
                    with _directory(name, releases) as release:
                        if not _present(release, ".rollback-retained"):
                            continue
                        path = root + "/releases/" + name
                        _require(path in pins)
                        pin = _read(release, ".rollback-retained", 32)
                        _require(pin == pins.pop(path).encode("ascii"))
        _require(not pins)
    return "ready"


def inventory(
    root: str, expected: dict[str, Any] | None, replacement: dict[str, Any] | None = None
) -> str:
    """Return a fixed code only. Never expose identifiers, paths or capture contents."""
    try:
        return _inventory(root, expected, replacement)
    except AmbiguousInventory:
        return "ambiguous"
