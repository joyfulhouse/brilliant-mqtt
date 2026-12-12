"""Offline inspection of a reviewed plugin bundle in disposable private storage."""

from __future__ import annotations

import gzip
import hashlib
import io
import re
import tarfile
import tempfile
import zlib
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from .plugin_catalog import verify_artifact_bytes
from .plugin_manifest import (
    PluginManifest,
    PluginValidationError,
    digest,
    integer,
    object_fields,
    parse_document,
    text,
)

_MAX_DEPTH = 8
_MAX_PATH_BYTES = 100  # Single USTAR name field, no extensions.
_CHUNK = 64 * 1024


@dataclass(frozen=True)
class ReviewedFile:
    path: str
    size_bytes: int
    sha256: str
    mode: int


def _validate_inventory(manifest: PluginManifest, files: tuple[ReviewedFile, ...]) -> None:
    limits = manifest.artifact
    integer(len(files), 1, limits.files_max)
    runtime = object_fields(parse_document(manifest.raw)["runtime"], None)
    entrypoint = text(runtime["entrypoint"])
    remaining = limits.unpacked_bytes_max
    names: set[str] = set()
    directories: set[str] = set()
    for item in files:
        name = text(item.path)
        parts = name.split("/")
        if (
            len(name) > _MAX_PATH_BYTES
            or len(parts) > _MAX_DEPTH
            or any(
                part in {".", ".."} or not re.fullmatch(r"[a-zA-Z0-9_.-]+", part) for part in parts
            )
        ):
            raise PluginValidationError("invalid_plugin_member_path")
        parents = {str(path) for path in PurePosixPath(name).parents}
        if name in names or name in directories or parents & names:
            raise PluginValidationError("conflicting_plugin_members")
        names.add(name)
        directories.update(parents)
        remaining -= integer(item.size_bytes, 0, remaining)
        digest(item.sha256)
        if type(item.mode) is not int or item.mode != (0o755 if name == entrypoint else 0o644):
            raise PluginValidationError("invalid_plugin_member_mode")
    if entrypoint not in names:
        raise PluginValidationError("missing_plugin_entrypoint")


def _unpack(source: gzip.GzipFile, files: tuple[ReviewedFile, ...], root: Path) -> None:
    position = 0
    for item in files:
        # Compare to the one permitted encoding. Never resolve archive-controlled
        # names, follow links or let extension headers allocate parser buffers.
        member = tarfile.TarInfo(item.path)
        member.size = item.size_bytes
        member.mode = item.mode
        if source.read(tarfile.BLOCKSIZE) != member.tobuf(format=tarfile.USTAR_FORMAT):
            raise PluginValidationError("unexpected_plugin_member")

        target = root / item.path
        target.parent.mkdir(parents=True, exist_ok=True)
        checksum = hashlib.sha256()
        remaining = item.size_bytes
        with target.open("xb") as output:
            while remaining:
                chunk = source.read(min(remaining, _CHUNK))
                if not chunk:
                    raise PluginValidationError("truncated_plugin_member")
                checksum.update(chunk)
                output.write(chunk)
                remaining -= len(chunk)
        if checksum.hexdigest() != item.sha256:
            raise PluginValidationError("plugin_member_digest_mismatch")
        target.chmod(0o400)
        padding = -item.size_bytes % tarfile.BLOCKSIZE
        if source.read(padding) != bytes(padding):
            raise PluginValidationError("invalid_plugin_member_padding")
        position += tarfile.BLOCKSIZE + item.size_bytes + padding

    # Two zero end blocks and only the padding to the next tar record.
    end = 2 * tarfile.BLOCKSIZE
    end += -(position + end) % tarfile.RECORDSIZE
    if source.read(end + 1) != bytes(end):
        raise PluginValidationError("invalid_plugin_archive_end")


@contextmanager
def stage_plugin(
    manifest: PluginManifest,
    bundle_manifest: bytes,
    artifact: bytes,
    files: tuple[ReviewedFile, ...],
    *,
    parent: Path,
) -> Iterator[Path]:
    """Inspect bounded bytes using a catalog manifest and integration-reviewed inventory.

    The caller owns the trusted scratch parent. Bundle inputs, including any
    cached bytes, are untrusted. Never fetch, activate or persist this tree.
    """
    if type(bundle_manifest) is not bytes or bundle_manifest != manifest.raw:
        raise PluginValidationError("plugin_bundle_manifest_mismatch")
    verify_artifact_bytes(manifest, artifact)
    _validate_inventory(manifest, files)
    with tempfile.TemporaryDirectory(dir=parent, prefix="plugin-") as directory:
        root = Path(directory)
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(artifact), mode="rb") as source:
                _unpack(source, files, root)
        except (gzip.BadGzipFile, EOFError, zlib.error):
            raise PluginValidationError("invalid_plugin_compression") from None
        yield root
