"""Offline release checks use synthetic archives and no upstream or panel code."""

from __future__ import annotations

import hashlib
import io
import tarfile
from pathlib import Path

import pytest

from tools import check_kiosk_release as kiosk


def _fixture(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    version: str = kiosk.VERSION,
    second_setup: bytes = b"setup",
    extra: str | None = None,
    kind: bytes = tarfile.REGTYPE,
) -> Path:
    files = {
        "VERSION": f"{version}\n".encode(),
        "ha-kiosk-setup": b"setup",
        "ha-kiosk/ha-kiosk-setup": second_setup,
    }
    files["MANIFEST.sha256"] = "".join(
        f"{hashlib.sha256(content).hexdigest()}  {name}\n" for name, content in files.items()
    ).encode()
    path = tmp_path / "cached.tar.gz"
    with tarfile.open(path, "w:gz") as archive:
        for name, content in files.items():
            member = tarfile.TarInfo(f"{kiosk.ROOT}/{name}")
            member.size = len(content)
            archive.addfile(member, io.BytesIO(content))
        if extra:
            member = tarfile.TarInfo(f"{kiosk.ROOT}/{extra}")
            member.type = kind
            archive.addfile(member)
    monkeypatch.setattr(kiosk, "SIZE", path.stat().st_size)
    monkeypatch.setattr(kiosk, "SHA256", hashlib.sha256(path.read_bytes()).hexdigest())
    return path


@pytest.mark.parametrize("size_change", [-1, 0, 1])
def test_recheck_cache_before_parsing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, size_change: int
) -> None:
    path = _fixture(tmp_path, monkeypatch)
    assert kiosk.check_bundle(path) == 3
    path.write_bytes(b"x" * (kiosk.SIZE + size_change))
    monkeypatch.setattr(kiosk, "_inventory", lambda _: pytest.fail("parsed unverified bytes"))
    with pytest.raises(ValueError, match="pinned"):
        kiosk.check_bundle(path)


@pytest.mark.parametrize(
    ("extra", "kind", "error"),
    [
        ("unlisted", tarfile.REGTYPE, "MANIFEST"),
        ("VERSION", tarfile.REGTYPE, "inventory"),
        ("../outside", tarfile.REGTYPE, "inventory"),
        ("alias", tarfile.SYMTYPE, "member type"),
        ("device", tarfile.CHRTYPE, "member type"),
    ],
)
def test_reject_unexpected_members(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extra: str, kind: bytes, error: str
) -> None:
    path = _fixture(tmp_path, monkeypatch, extra=extra, kind=kind)
    with pytest.raises(ValueError, match=error):
        kiosk.check_bundle(path)


def test_release_identity_and_setup_copies(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ValueError, match="VERSION"):
        kiosk.check_bundle(_fixture(tmp_path, monkeypatch, version="nightly"))
    with pytest.raises(ValueError, match="setup copies"):
        kiosk.check_bundle(_fixture(tmp_path, monkeypatch, second_setup=b"different"))


def test_expansion_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _fixture(tmp_path, monkeypatch)
    monkeypatch.setattr(kiosk, "MAX_TAR_BYTES", 1024)
    with pytest.raises(ValueError, match="too large"):
        kiosk.check_bundle(path)
