"""Pinned synthetic bundles only. No plugins, network or panel operations."""

import gzip
import hashlib
import io
import tarfile
from dataclasses import replace
from pathlib import Path
from stat import S_IMODE
from unittest.mock import patch

import pytest

from custom_components.brilliant_mqtt.plugin_catalog import parse_catalog
from custom_components.brilliant_mqtt.plugin_manifest import PluginManifest, PluginValidationError
from custom_components.brilliant_mqtt.plugin_staging import ReviewedFile, stage_plugin
from tests.test_plugin_catalog import catalog_document
from tests.test_plugin_manifest import encoded, manifest_document, policy

_PAYLOAD = b"x" * 65537
_MAIN = ReviewedFile("bin/demo", len(_PAYLOAD), hashlib.sha256(_PAYLOAD).hexdigest(), 0o755)
_DATA = ReviewedFile("share/data", 1, hashlib.sha256(b"d").hexdigest(), 0o644)
_FILES = (_MAIN, _DATA)


@pytest.fixture
def scratch(tmp_path: Path) -> Path:
    parent = tmp_path / "scratch"
    parent.mkdir()
    return parent


def _bundle(
    *,
    name: str = "bin/demo",
    kind: bytes = tarfile.REGTYPE,
    mode: int = 0o755,
    extra: str | None = None,
) -> bytes:
    stream = io.BytesIO()
    with tarfile.open(fileobj=stream, mode="w:gz", format=tarfile.USTAR_FORMAT) as archive:
        member = tarfile.TarInfo(name)
        member.size = len(_PAYLOAD)
        member.mode = mode
        member.type = kind
        archive.addfile(member, io.BytesIO(_PAYLOAD))
        data = tarfile.TarInfo("share/data")
        data.size = 1
        archive.addfile(data, io.BytesIO(b"d"))
        if extra:
            archive.addfile(tarfile.TarInfo(extra))
    return stream.getvalue()


def _reviewed(artifact: bytes, **limits: int) -> PluginManifest:
    document = manifest_document()
    sha = hashlib.sha256(artifact).hexdigest()
    document["artifact"].update(
        sha256=sha, size_bytes=len(artifact), unpacked_bytes_max=len(_PAYLOAD) + 1, files_max=2
    )
    document["artifact"].update(limits)
    raw = encoded(document)
    catalog = catalog_document(raw)
    catalog["entries"][0].update(artifact_sha256=sha, artifact_size_bytes=len(artifact))
    return parse_catalog(
        encoded(catalog), {hashlib.sha256(raw).hexdigest(): raw}, policy()
    ).manifests[0]


def test_private_read_only_stage_and_cleanup(scratch: Path) -> None:
    artifact = _bundle()
    release = _reviewed(artifact)
    with stage_plugin(release, release.raw, artifact, _FILES, parent=scratch) as root:
        assert root.parent == scratch
        assert S_IMODE(root.stat().st_mode) == 0o700
        assert (root / _MAIN.path).read_bytes() == _PAYLOAD
        assert (root / _DATA.path).read_bytes() == b"d"
        for item in _FILES:
            assert S_IMODE((root / item.path).stat().st_mode) == 0o400
    assert not root.exists()


def test_interrupted_inspection_keeps_previous_release(scratch: Path) -> None:
    artifact = _bundle()
    release = _reviewed(artifact)
    previous = scratch / "previous"
    previous.write_bytes(b"keep")
    with pytest.raises(RuntimeError, match="interrupted"):
        with stage_plugin(release, release.raw, artifact, _FILES, parent=scratch):
            raise RuntimeError("interrupted")
    assert list(scratch.iterdir()) == [previous]
    assert previous.read_bytes() == b"keep"


@pytest.mark.parametrize("case", ["manifest", "tampered", "oversized"])
def test_cache_and_detached_manifest_verified_before_open(scratch: Path, case: str) -> None:
    artifact = _bundle()
    release = _reviewed(artifact)
    raw = release.raw
    if case == "manifest":
        raw += b" "
    elif case == "tampered":
        artifact = b"!" + artifact[1:]
    else:
        artifact += b"!"
    with patch("gzip.GzipFile", side_effect=AssertionError("opened unverified artifact")):
        with pytest.raises(PluginValidationError):
            with stage_plugin(release, raw, artifact, _FILES, parent=scratch):
                pytest.fail("unverified bytes reached caller")
    assert not list(scratch.iterdir())


@pytest.mark.parametrize(
    "artifact",
    [
        _bundle(name="/bin/demo"),
        _bundle(name="../demo"),
        _bundle(kind=tarfile.SYMTYPE),
        _bundle(kind=tarfile.LNKTYPE),
        _bundle(kind=tarfile.CHRTYPE),
        _bundle(kind=tarfile.FIFOTYPE),
        _bundle(kind=tarfile.DIRTYPE),
        _bundle(kind=tarfile.XHDTYPE),
        _bundle(mode=0o4755),
        _bundle(extra="bin/demo"),
        _bundle(extra="unexpected"),
        _bundle()[:-1],
        b"broken",
        gzip.compress(gzip.decompress(_bundle())[:600]),
        gzip.compress(gzip.decompress(_bundle()) + bytes(1024 * 1024)),
    ],
    ids=[
        "absolute",
        "parent",
        "symlink",
        "hardlink",
        "device",
        "fifo",
        "directory",
        "pax",
        "setuid",
        "duplicate",
        "unexpected",
        "truncated-gzip",
        "invalid-gzip",
        "truncated-member",
        "excess-expansion",
    ],
)
def test_pinned_malformed_archive_rejected_and_cleaned(scratch: Path, artifact: bytes) -> None:
    release = _reviewed(artifact)
    with pytest.raises(PluginValidationError):
        with stage_plugin(release, release.raw, artifact, _FILES, parent=scratch):
            pytest.fail("malformed archive reached caller")
    assert not list(scratch.iterdir())


@pytest.mark.parametrize(
    "files",
    [
        (_MAIN, replace(_DATA, sha256="0" * 64)),
        (_MAIN, replace(_DATA, mode=0o755)),
        (_DATA,),
        (_MAIN, _MAIN),
        (_MAIN, replace(_DATA, path="bin")),
        (_MAIN, replace(_DATA, path="bin/demo/data")),
        (_MAIN, replace(_DATA, path="x/" * 8 + "y")),
        (_MAIN, replace(_DATA, path="x" * 101)),
        (_MAIN, replace(_DATA, path="../data")),
        (_MAIN, replace(_DATA, path="/data")),
        (_MAIN, replace(_DATA, path="share//data")),
    ],
)
def test_incomplete_or_invalid_inventory_rejected(
    scratch: Path, files: tuple[ReviewedFile, ...]
) -> None:
    artifact = _bundle()
    release = _reviewed(artifact)
    with pytest.raises(PluginValidationError):
        with stage_plugin(release, release.raw, artifact, files, parent=scratch):
            pytest.fail("invalid inventory reached caller")
    assert not list(scratch.iterdir())


@pytest.mark.parametrize("limits", [{"files_max": 1}, {"unpacked_bytes_max": len(_PAYLOAD)}])
def test_inventory_bounds_before_decompression(scratch: Path, limits: dict[str, int]) -> None:
    artifact = _bundle()
    release = _reviewed(artifact, **limits)
    with patch("gzip.GzipFile", side_effect=AssertionError("opened oversized archive")):
        with pytest.raises(PluginValidationError):
            with stage_plugin(release, release.raw, artifact, _FILES, parent=scratch):
                pytest.fail("oversized inventory reached caller")
