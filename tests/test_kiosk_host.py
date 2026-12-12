"""Offline renderer supervision with a real, disposable child process."""

from __future__ import annotations

import asyncio
import socket
import sys
from collections.abc import Callable
from dataclasses import dataclass, replace

import pytest

from tools import kiosk_host
from tools.kiosk_host import RoomHost


@dataclass(frozen=True)
class Binding:
    panel: str = "office"
    fingerprint: str = "fixture"
    path: str = "/room-panel/office"
    generation: int = 5
    transaction_id: str = "first"
    boot_id: str = "boot"
    manifest_sha256: str = "a" * 64

    def renderer_config(self) -> dict[str, object]:
        return dict(
            panel=self.panel, path=self.path, css_width=360, css_height=640, device_scale_factor=2
        )


@dataclass
class Stream:
    binding: Binding
    channel: socket.socket
    valid: Callable[[], bool]
    start: Callable[[], None]


@pytest.fixture
def worker(monkeypatch: pytest.MonkeyPatch) -> None:
    script = r"""
import socket, sys
control, video = (socket.socket(fileno=int(fd)) for fd in sys.argv[1:])
assert control.recv(512).endswith(b'\x00')
control.sendall(b'R')
if control.recv(1) == b'S':
    video.sendall(b'frame')
    video.recv(1)
"""
    monkeypatch.setattr(
        kiosk_host,
        "_worker_command",
        lambda control, video, *_: (sys.executable, "-c", script, str(control), str(video)),
    )


async def test_open_waits_for_client_commit_and_consumes_grant(worker: None) -> None:
    expected = Binding()
    host = RoomHost(expected, Stream, lambda: True, demo=True)
    stream = await host.open(expected)
    try:
        assert stream.valid()
        with pytest.raises(BlockingIOError):
            stream.channel.recv(10)
        stream.start()
        assert (
            await asyncio.wait_for(asyncio.get_running_loop().sock_recv(stream.channel, 10), 2)
            == b"frame"
        )
        with pytest.raises(ValueError):
            stream.start()
        with pytest.raises(ValueError):
            await host.open(expected)
    finally:
        stream.channel.close()
        await asyncio.wait_for(host.wait_closed(), 3)
    assert not stream.valid()


@pytest.mark.parametrize(
    "other",
    [
        replace(Binding(), panel="other"),
        replace(Binding(), fingerprint="other"),
        replace(Binding(), path="/room-panel/other"),
        replace(Binding(), generation=6),
        replace(Binding(), transaction_id="other"),
        replace(Binding(), boot_id="other"),
        replace(Binding(), manifest_sha256="b" * 64),
    ],
)
async def test_binding_never_follows_another_generation(other: Binding) -> None:
    expected = Binding()
    host = RoomHost(expected, Stream, lambda: True, demo=True)
    with pytest.raises(ValueError):
        await host.open(other)
    await host.wait_closed()


@pytest.mark.parametrize("started", [True, False])
async def test_revocation_stops_even_a_waiting_worker(worker: None, started: bool) -> None:
    live = True
    host = RoomHost(Binding(), Stream, lambda: live, demo=True)
    stream = await host.open(Binding())
    with stream.channel:
        if started:
            stream.start()
            assert (
                await asyncio.wait_for(asyncio.get_running_loop().sock_recv(stream.channel, 10), 2)
                == b"frame"
            )
        live = False
        assert not stream.valid()
        with pytest.raises(ValueError):
            stream.start()
        await asyncio.wait_for(host.wait_closed(), 3)
        assert await asyncio.get_running_loop().sock_recv(stream.channel, 10) == b""


async def test_stalled_renderer_startup_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(kiosk_host, "READY_SECONDS", 0.1)
    monkeypatch.setattr(
        kiosk_host,
        "_worker_command",
        lambda *_: (sys.executable, "-c", "import time; time.sleep(60)"),
    )
    host = RoomHost(Binding(), Stream, lambda: True, demo=True)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(host.open(Binding()), 2)
    await asyncio.wait_for(host.wait_closed(), 2)
    assert not host.valid()


async def test_closing_transferred_endpoint_before_start_reaps_browser(worker: None) -> None:
    host = RoomHost(Binding(), Stream, lambda: True, demo=True)
    stream = await host.open(Binding())
    stream.channel.close()
    await asyncio.wait_for(host.wait_closed(), 3)
    assert not host.valid()


async def test_prepare_then_revoke_never_displays(worker: None) -> None:
    live = True
    host = RoomHost(Binding(), Stream, lambda: live, origin="https://home.example")
    await host.prepare()
    assert host.valid()
    live = False
    with pytest.raises(ValueError):
        await host.open(Binding())
    await asyncio.wait_for(host.wait_closed(), 3)
    assert not host.valid()


async def test_wrong_room_after_prepare_cannot_take_stream(worker: None) -> None:
    host = RoomHost(Binding(), Stream, lambda: True, demo=True)
    await host.prepare()
    with pytest.raises(ValueError):
        await host.open(replace(Binding(), generation=9))
    await asyncio.wait_for(host.wait_closed(), 3)
    assert not host.valid()


async def test_prepare_then_open_is_one_shot(worker: None) -> None:
    host = RoomHost(Binding(), Stream, lambda: True, demo=True)
    await host.prepare()
    with pytest.raises(ValueError):
        host.start()
    stream = await host.open(Binding())
    with stream.channel:
        stream.start()
        assert (
            await asyncio.wait_for(asyncio.get_running_loop().sock_recv(stream.channel, 10), 2)
            == b"frame"
        )
        host.close()
        await host.wait_closed()
    with pytest.raises(ValueError):
        await host.open(Binding())


class _Dashboard:
    def __init__(self, calls: list[tuple[str, int]]) -> None:
        self.calls = calls

    def wait_for(self, *, state: str, timeout: int) -> None:
        self.calls.append((state, timeout))

    def is_visible(self) -> bool:
        raise AssertionError("an unbounded probe can wait forever on page script")


class _Page:
    def __init__(self, url: str) -> None:
        self.url = url
        self.context = self
        self.pages = [self]
        self.calls: list[tuple[str, int]] = []

    def locator(self, selector: str) -> _Dashboard:
        assert selector == kiosk_host.DASHBOARD
        return _Dashboard(self.calls)


def test_dashboard_probe_is_bounded_by_the_driver() -> None:
    target = "https://home.example/room-panel/office"
    page = _Page(target)
    kiosk_host._view_check(page, target, demo=False)()
    assert page.calls == [("visible", kiosk_host.VIEW_TIMEOUT_MS)]
    assert kiosk_host.VIEW_TIMEOUT_MS <= 1000


def test_view_check_refuses_another_view_before_probing() -> None:
    page = _Page("https://home.example/auth/authorize")
    with pytest.raises(ValueError):
        kiosk_host._view_check(page, "https://home.example/room-panel/office", demo=False)()
    assert not page.calls
    page.pages.append(page)
    with pytest.raises(ValueError):
        kiosk_host._view_check(page, page.url, demo=True)()
