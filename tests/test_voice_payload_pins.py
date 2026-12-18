"""Contract tests for the release-time voice payload build's pinned downloads.

The release workflow runs ``scripts/build_voice_payload.sh`` from the tagged
commit, so a pinned URL that later disappears makes that tag permanently
unbuildable. v0.18.2 lost its assets this way: Ubuntu's rolling ``ports``
pool dropped a superseded ``libstdc++6`` SRU build. Debian's live pool drops
a release's packages once it moves to archive.debian.org, so Debian packages
come from snapshot.debian.org. Every download is checked against a SHA-256
pin before it is used.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "build_voice_payload.sh"

_ASSIGNMENT = re.compile(r'^(DEB_[A-Z0-9_]+)="([^"]*)"$', re.MULTILINE)
# Pools that remove superseded package versions after an update.
_ROLLING_UBUNTU_POOLS = (
    "ports.ubuntu.com/ubuntu-ports/pool/",
    "archive.ubuntu.com/ubuntu/pool/",
    "security.ubuntu.com/ubuntu/pool/",
)
_PERSISTENT_UBUNTU = "https://launchpad.net/ubuntu/+archive/primary/+files/"
_LIVE_DEBIAN_POOLS = (
    "deb.debian.org/debian/pool/",
    "ftp.debian.org/debian/pool/",
    "security.debian.org/",
)
_PERSISTENT_DEBIAN = re.compile(r"^https://snapshot\.debian\.org/archive/debian/\d{8}T\d{6}Z/pool/")


def _deb_pins() -> dict[str, str]:
    return dict(_ASSIGNMENT.findall(SCRIPT.read_text()))


def test_every_pinned_deb_has_a_sha256() -> None:
    pins = _deb_pins()
    urls = {name: value for name, value in pins.items() if not name.endswith("_SHA256")}

    assert urls
    for name, url in urls.items():
        assert url.startswith("https://"), name
        assert url.endswith(".deb"), name
        digest = pins.get(f"{name}_SHA256", "")
        assert re.fullmatch(r"[0-9a-f]{64}", digest), name


def test_ubuntu_debs_come_from_the_persistent_launchpad_archive() -> None:
    urls = [value for name, value in _deb_pins().items() if not name.endswith("_SHA256")]

    for url in urls:
        assert not any(pool in url for pool in _ROLLING_UBUNTU_POOLS), url
        if "ubuntu" in url:
            assert url.startswith(_PERSISTENT_UBUNTU), url


def test_debian_debs_come_from_a_dated_snapshot() -> None:
    urls = [value for name, value in _deb_pins().items() if not name.endswith("_SHA256")]

    for url in urls:
        assert not any(pool in url for pool in _LIVE_DEBIAN_POOLS), url
        if "debian" in url:
            assert _PERSISTENT_DEBIAN.match(url), url


def test_python_interpreter_download_is_pinned_and_verified_before_extraction() -> None:
    text = SCRIPT.read_text()
    digest = re.search(r'^PY_SHA256="([0-9a-f]{64})"$', text, re.MULTILINE)

    assert digest is not None
    # Never stream the download straight into tar: verify the file first.
    assert not re.search(r"curl[^\n|]*PY_URL[^\n]*\|\s*tar", text)
    fetch = text.index('"${PY_URL}"')
    verify = text.index('"${PY_SHA256}"', fetch)
    extract = text.index("tar -x", verify)
    assert fetch < verify < extract
