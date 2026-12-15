"""Host-side wire contract, without a browser, network or display."""

import socket
import struct
import threading
import time
import zlib
from pathlib import Path
from typing import Any

import pytest

from tools.build_kiosk_client import NAME, bundle
from tools.kiosk_renderer import INPUT, Assignment, Renderer, bounded, frame


def assignment() -> dict[str, Any]:
    return dict(
        panel="hall", path="/dashboard-wall/0", css_width=360, css_height=640, device_scale_factor=2
    )


@pytest.mark.parametrize(
    "path",
    [
        "/",
        "/admin",
        "/lovelace",
        "/room-panel",
        "/config/0",
        "//other/a",
        "/lovelace/x/y",
        "/developer-tools/action",
        "/developer-tools/yaml",
        "/media-browser/browser",
        "/shopping-list",
        "/lovelace/x?key=1",
        "/lovelace/%2f",
        "/lovelace/../",
        "https://elsewhere",
    ],
)
def test_refuse_non_dashboard_paths(path: str) -> None:
    with pytest.raises(ValueError):
        Assignment.parse({**assignment(), "path": path})


def test_room_and_origin_must_be_pinned() -> None:
    room = Assignment.parse(assignment())
    assert room.url("https://ha.example:8123") == "https://ha.example:8123/dashboard-wall/0"
    for origin in (
        "http://ha.example",
        "https://user@ha.example",
        "https://ha.example/other",
        "https://ha.example?query=1",
        "https://ha.example#other",
    ):
        with pytest.raises(ValueError):
            room.url(origin)
    with pytest.raises(ValueError):
        Assignment.parse({**assignment(), "css_width": 360.0})


def test_frame_is_full_resolution_and_bounded() -> None:
    pixels = bytes((17, 48, 96, 255)) * (720 * 1280)
    packet = frame(9, pixels)
    assert struct.unpack("!4sQI", packet[:16]) == (b"BFR1", 9, len(packet) - 16)
    assert zlib.decompress(packet[16:]) == pixels
    with pytest.raises(ValueError):
        frame(1, pixels[:-1])


def test_touch_requires_current_ack_and_ordered_down_up() -> None:
    left, right = socket.socketpair()
    events: list[tuple[int, int, int]] = []
    with left, right:
        renderer = Renderer(left, lambda kind, x, y: events.append((kind, x, y)))
        renderer.sequence = 4
        renderer.pending = True
        for sequence, kind, x, y in [
            (4, 1, 10, 20),
            (4, 0, 0, 0),
            (3, 1, 10, 20),
            (4, 2, 10, 20),
            (4, 1, 360, 20),
        ]:
            if (sequence, kind) == (4, 0):
                renderer.receive(INPUT.pack(b"BIN1", sequence, kind, x, y))
            else:
                with pytest.raises(ValueError):
                    renderer.receive(INPUT.pack(b"BIN1", sequence, kind, x, y))
        assert not events
        for kind in (1, 2, 3):
            assert renderer.receive(INPUT.pack(b"BIN1", 4, kind, 140, 215))
        assert not renderer.receive(INPUT.pack(b"BIN1", 4, 5, 0, 0))
        assert events == [(kind, 140, 215) for kind in (1, 2, 3)]


def test_bundle_reproducible_without_cache_or_unreviewed_files(tmp_path: Path) -> None:
    client = tmp_path / "brilliant_kiosk_client"
    client.mkdir()
    for filename in ("__init__.py", "__main__.py"):
        (client / filename).write_bytes(b"")
    (client / "temp.log").write_text("not distributed")
    first, inventory = bundle(client)
    assert first == bundle(client)[0]
    assert inventory["size_bytes"] == len(first)
    assert [item["mode"] for item in inventory["files"]] == [0o755, 0o644, 0o644]


def test_release_preview_is_separate_from_hacs_and_agent() -> None:
    root = Path(__file__).resolve().parents[1]
    workflow = (root / ".github/workflows/release.yml").read_text()
    assert "uv run --frozen python -m tools.build_kiosk_client kiosk-preview" in workflow
    assert "fail_on_unmatched_files: true" in workflow
    assert NAME == "brilliant-ha-kiosk-client-0.1.1"
    for suffix in ("tar.gz", "json"):
        assert f"kiosk-preview/brilliant-ha-kiosk-client-*.{suffix}" in workflow
    component = root / "custom_components/brilliant_mqtt"
    assert not list(component.rglob("brilliant_kiosk_client"))
    assert not list(component.rglob("brilliant-ha-kiosk-client-*"))


def test_blocked_browser_call_closes_stream_and_abandons() -> None:
    left, right = socket.socketpair()
    abandoned = threading.Event()
    release = threading.Event()
    with left, right:
        started = time.monotonic()
        result = threading.Thread(
            target=bounded, args=(0.05, left, release.wait, abandoned.set), daemon=True
        )
        result.start()
        assert abandoned.wait(2)
        assert time.monotonic() - started < 1
        right.settimeout(1)
        assert right.recv(1) == b""
        release.set()
        result.join(2)


def test_prompt_browser_call_keeps_stream() -> None:
    left, right = socket.socketpair()
    abandoned = threading.Event()
    with left, right:
        assert bounded(1, left, lambda: 7, abandoned.set) == 7
        time.sleep(0.05)
        assert not abandoned.is_set()
        left.sendall(b"x")
        assert right.recv(1) == b"x"
