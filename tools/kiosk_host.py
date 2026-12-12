"""One preauthorized browser worker per room, owned by the off-panel supervisor."""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import socket
import sys
from collections.abc import Callable, Mapping
from importlib import import_module
from pathlib import Path
from typing import Any, Generic, Protocol, TypeVar

from tools.kiosk_renderer import Assignment, render

READY_SECONDS = 25.0
ATTENDED_SECONDS = 120.0
ARM_SECONDS = 125.0
STOP_SECONDS = 1.0
# A visibility probe evaluates in the page; only a driver-side timeout bounds a busy page.
VIEW_TIMEOUT_MS = 1000
DASHBOARD = "home-assistant ha-panel-lovelace"


class Binding(Protocol):
    def renderer_config(self) -> Mapping[str, object]: ...


Bound = TypeVar("Bound", bound=Binding)
Stream = TypeVar("Stream")


def _worker_command(control: int, video: int) -> tuple[str, ...]:
    return sys.executable, "-m", "tools.kiosk_host", str(control), str(video)


class RoomHost(Generic[Bound, Stream]):
    """The trusted owner supplies an independent frozen binding and live consent."""

    def __init__(
        self,
        expected: Bound,
        stream: Callable[[Bound, socket.socket, Callable[[], bool], Callable[[], None]], Stream],
        authorized: Callable[[], bool],
        *,
        origin: str | None = None,
        demo: bool = False,
    ) -> None:
        if type(demo) is not bool or demo != (origin is None):
            raise ValueError("choose an isolated demo or an explicit trusted origin")
        self._room = Assignment.parse(dict(expected.renderer_config()))
        self._target = "about:blank" if origin is None else self._room.url(origin)
        self._expected = expected
        self._stream = stream
        self._authorized = authorized
        self._used = self._ready = self._transferred = self._started = False
        self._stop = asyncio.Event()
        self._channel: socket.socket | None = None
        self._control: socket.socket | None = None
        self._worker: asyncio.subprocess.Process | None = None
        self._watcher: asyncio.Task[None] | None = None

    def _current(self) -> bool:
        try:
            return (
                not self._stop.is_set()
                and self._authorized() is True
                and (Assignment.parse(dict(self._expected.renderer_config())) == self._room)
            )
        except Exception:
            return False

    def _alive(self) -> bool:
        return (
            self._worker is not None
            and self._worker.returncode is None
            and self._channel is not None
            and self._channel.fileno() >= 0
            and self._current()
        )

    def valid(self) -> bool:
        return self._ready and self._alive()

    def start(self) -> None:
        if not self._transferred or self._started or not self.valid() or self._control is None:
            raise ValueError("renderer start refused")
        self._started = True
        try:
            if self._control.send(b"S") != 1:
                raise OSError
        except OSError:
            self.close()
            raise ValueError("renderer start failed") from None

    def close(self) -> None:
        self._stop.set()
        for endpoint in (self._control, self._channel):
            if endpoint is not None:
                with contextlib.suppress(OSError):
                    endpoint.shutdown(socket.SHUT_RDWR)
        if not self._transferred and self._channel is not None:
            self._channel.close()

    async def wait_closed(self) -> None:
        if self._watcher is not None:
            await asyncio.shield(self._watcher)

    async def _watch(self, worker: asyncio.subprocess.Process) -> None:
        loop = asyncio.get_running_loop()
        expiry = None
        try:
            while self._alive():
                if self._ready and not self._started:
                    if expiry is None:
                        expiry = loop.time() + ARM_SECONDS
                    if loop.time() >= expiry:
                        break
                with contextlib.suppress(asyncio.TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), 0.05)
        finally:
            self.close()
            try:
                await asyncio.wait_for(worker.wait(), STOP_SECONDS)
            except asyncio.TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(worker.pid, signal.SIGKILL)
                await asyncio.wait_for(worker.wait(), STOP_SECONDS)
            finally:
                if self._control is not None:
                    self._control.close()

    async def open(self, binding: Bound) -> Stream:
        if self._transferred or (self._used and not self._ready):
            raise ValueError("renderer already claimed")
        if type(binding) is not type(self._expected) or binding != self._expected:
            self.close()
            raise ValueError("unexpected room binding")
        if not self._ready:
            await self._prepare(READY_SECONDS)
        if not self.valid() or self._channel is None:
            self.close()
            raise ValueError("room unavailable")
        try:
            stream = self._stream(binding, self._channel, self.valid, self.start)
        except BaseException:
            self.close()
            raise
        self._transferred = True
        return stream

    async def prepare(self) -> None:
        """Allow attended local setup before the relay's shorter open deadline."""
        await self._prepare(ATTENDED_SECONDS)

    async def _prepare(self, seconds: float) -> None:
        if self._used:
            raise ValueError("renderer already prepared")
        self._used = True
        if not self._current():
            raise ValueError("room unavailable")
        control, remote = socket.socketpair()
        channel, video = socket.socketpair()
        self._control, self._channel = control, channel
        control.setblocking(False)
        channel.setblocking(False)
        try:
            with remote, video:
                worker = await asyncio.create_subprocess_exec(
                    *_worker_command(remote.fileno(), video.fileno()),
                    pass_fds=(remote.fileno(), video.fileno()),
                    start_new_session=True,
                    stdin=asyncio.subprocess.DEVNULL,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
            self._worker = worker
            self._watcher = asyncio.create_task(self._watch(worker))
            loop = asyncio.get_running_loop()
            target = self._target.encode("ascii")
            if len(target) > 510:
                raise ValueError("target too long")
            await asyncio.wait_for(loop.sock_sendall(control, target + b"\x00"), STOP_SECONDS)
            ready = await asyncio.wait_for(loop.sock_recv(control, 1), seconds)
            if ready != b"R" or not self._alive():
                raise ValueError("renderer not ready")
            self._ready = True
        except BaseException:
            self.close()
            channel.close()
            control.close()
            await self.wait_closed()
            raise


def _view_check(page: Any, target: str, *, demo: bool) -> Callable[[], None]:
    """Fail within the view bound, never wait on page script that never yields."""

    def check_view() -> None:
        if page.url != target or len(page.context.pages) != 1:
            raise ValueError("room changed")
        if not demo:
            page.locator(DASHBOARD).wait_for(state="visible", timeout=VIEW_TIMEOUT_MS)

    return check_view


def _worker(control: socket.socket, video: socket.socket) -> None:
    control.settimeout(STOP_SECONDS)
    request = bytearray()
    while len(request) <= 510:
        part = control.recv(1)
        if not part:
            return
        if part == b"\x00":
            break
        request.extend(part)
    else:
        raise ValueError("invalid target")
    target = request.decode("ascii")
    demo = target == "about:blank"
    with import_module("playwright.sync_api").sync_playwright() as runtime:
        browser = runtime.chromium.launch(headless=demo, chromium_sandbox=not demo)
        context = browser.new_context(
            viewport={"width": 360, "height": 640},
            device_scale_factor=2,
            has_touch=True,
            is_mobile=True,
            accept_downloads=False,
            service_workers="block",
        )
        try:
            page = context.new_page()
            if demo:
                context.set_offline(True)
                page.set_content(Path(__file__).with_name("kiosk_demo.html").read_text())
            else:
                page.goto(target, wait_until="domcontentloaded", timeout=15000)

            check_view = _view_check(page, target, demo=demo)
            if not demo:
                page.locator(DASHBOARD).wait_for(timeout=110000)
            check_view()
            page.screenshot(type="png", scale="device", timeout=2200)
            check_view()
            control.settimeout(ARM_SECONDS)
            control.sendall(b"R")
            if control.recv(1) != b"S":
                return
            check_view()
            render(page, video, target, check_view=check_view)
        finally:
            context.close()
            browser.close()


if __name__ == "__main__":
    try:
        with (
            socket.socket(fileno=int(sys.argv[1])) as control_fd,
            socket.socket(fileno=int(sys.argv[2])) as video_fd,
        ):
            _worker(control_fd, video_fd)
    except Exception:
        raise SystemExit("renderer unavailable") from None
