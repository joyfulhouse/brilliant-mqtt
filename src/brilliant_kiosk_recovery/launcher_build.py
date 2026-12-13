"""Reproducibly assemble two standalone zipapps. No installation or service changes."""

from __future__ import annotations

import hashlib
import io
import os
import stat
import sys
import zipfile
from pathlib import Path

from .helper import require

_BASE = "/var/lib/brilliant-plugin-recovery"
_COMMON = ("__init__.py", "helper.py", "launcher.py", "launcher_supervision.py", "rescue_proof.py")


def build(role: str) -> bytes:
    """Role and complete source inventory are fixed, not supplied by a package."""
    require(role in {"helper", "rescue"})
    members = _COMMON + (("service.py", "office_display.py") if role == "helper" else ())
    buffer = io.BytesIO()
    buffer.write(f"#!{_BASE}/{role}-runtime/bin/python3 -IS\n".encode())
    entry = (
        f"from brilliant_kiosk_recovery.launcher import main\nraise SystemExit(main({role!r}))\n"
    )
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_STORED) as archive:
        archive.writestr(zipfile.ZipInfo("__main__.py"), entry)
        for member in members:
            source = Path(__file__).with_name(member)
            require(stat.S_ISREG(source.lstat().st_mode))
            archive.writestr(
                zipfile.ZipInfo(f"brilliant_kiosk_recovery/{member}"), source.read_bytes()
            )
        if role == "helper":
            for member in ("__init__.py", "touch.py"):
                source = Path(__file__).parent.parent / "brilliant_kiosk_client" / member
                require(stat.S_ISREG(source.lstat().st_mode))
                archive.writestr(
                    zipfile.ZipInfo(f"brilliant_kiosk_client/{member}"), source.read_bytes()
                )
    return buffer.getvalue()


def verify(path: Path, reviewed_digest: str) -> None:
    """Compare against an independent review pin, never a sibling checksum."""
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        require(stat.S_ISREG(info.st_mode) and stat.S_IMODE(info.st_mode) == 0o500)
        require(info.st_uid == os.geteuid() and info.st_nlink == 1)
        require(0 < info.st_size <= 512 * 1024)
        require(hashlib.sha256(stream.read(512 * 1024 + 1)).hexdigest() == reviewed_digest)


def assemble(destination: Path) -> dict[str, str]:
    """Create only a new private build directory; never overwrite either executable."""
    require(not destination.resolve().is_relative_to(_BASE))
    artifacts = {"kiosk": build("helper"), "kiosk-rescue": build("rescue")}
    destination.mkdir(mode=0o700)
    pins: dict[str, str] = {}
    for name, data in artifacts.items():
        path = destination / name
        with path.open("xb") as stream:
            stream.write(data)
            stream.flush()
            os.fchmod(stream.fileno(), 0o500)
            os.fsync(stream.fileno())
        pins[name] = hashlib.sha256(data).hexdigest()
        verify(path, pins[name])
    return pins


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: python -m brilliant_kiosk_recovery.launcher_build NEW_DIRECTORY")
    for filename, checksum in assemble(Path(sys.argv[1])).items():
        print(checksum, filename)
