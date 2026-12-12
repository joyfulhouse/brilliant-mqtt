"""Offline #239 evidence check. Never extract, execute, or authorize a kiosk release."""

from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import tarfile
import zlib
from pathlib import Path

# Reproduce the reviewed bytes, even if a cached bundle and its sidecars all change.
# This pin is for inspection only. There are no qualified kiosk firmware profiles.
VERSION = "v1.7.2"
ROOT = f"brilliant-ha-kiosk-{VERSION}"
SIZE = 838732
SHA256 = "b5798c46ac7892264b6e440293212aa01b4a3df749d9b59c305a2b278fe11f4a"
MAX_TAR_BYTES = 4 * 1024 * 1024
MAX_MEMBERS = 128


def _inventory(bundle: bytes) -> dict[str, bytes]:
    with gzip.GzipFile(fileobj=io.BytesIO(bundle)) as stream:
        data = stream.read(MAX_TAR_BYTES + 1)
    if len(data) > MAX_TAR_BYTES:
        raise ValueError("expanded archive too large")

    files: dict[str, bytes] = {}
    seen: set[str] = set()
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:") as archive:
        for entry in archive:
            parts = entry.name.split("/")
            if (
                len(seen) >= MAX_MEMBERS
                or entry.name in seen
                or len(entry.name) > 256
                or len(parts) > 8
                or parts[0] != ROOT
                or any(part in ("", ".", "..") for part in parts)
                or "\\" in entry.name
                or not entry.name.isprintable()
            ):
                raise ValueError("invalid archive inventory")
            seen.add(entry.name)
            if entry.isdir() and entry.mode == 0o755 and entry.size == 0:
                continue
            if (
                len(parts) < 2
                or entry.type != tarfile.REGTYPE
                or entry.mode not in (0o644, 0o755)
                or not 0 <= entry.size <= MAX_TAR_BYTES
                or entry.issparse()
            ):
                raise ValueError("unexpected member type, size or mode")
            member = archive.extractfile(entry)
            if member is None:
                raise ValueError("missing file content")
            files["/".join(parts[1:])] = member.read()
    return files


def check_bundle(path: Path) -> int:
    """Recheck the exact local file before any archive parser sees its contents."""
    with path.open("rb") as stream:
        bundle = stream.read(SIZE + 1)
    if len(bundle) != SIZE or hashlib.sha256(bundle).hexdigest() != SHA256:
        raise ValueError("bundle differs from pinned size or SHA-256")

    files = _inventory(bundle)
    manifest = files.pop("MANIFEST.sha256", None)
    expected = "".join(
        f"{hashlib.sha256(files[name]).hexdigest()}  {name}\n" for name in sorted(files)
    )
    if manifest != expected.encode():
        raise ValueError("incomplete or inconsistent MANIFEST.sha256")
    if files.get("VERSION") != f"{VERSION}\n".encode():
        raise ValueError("unexpected VERSION")
    if not files.get("ha-kiosk-setup") or files["ha-kiosk-setup"] != files.get(
        "ha-kiosk/ha-kiosk-setup"
    ):
        raise ValueError("missing or inconsistent setup copies")
    return len(files)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path, help=f"local {ROOT}.tar.gz")
    args = parser.parse_args()
    try:
        count = check_bundle(args.bundle)
    except (OSError, EOFError, ValueError, tarfile.TarError, zlib.error):
        parser.error("cannot verify pinned kiosk bundle and inventory")
    print(f"{VERSION} matches pin and manifest ({count} files). Panel activation remains blocked.")


if __name__ == "__main__":
    main()
