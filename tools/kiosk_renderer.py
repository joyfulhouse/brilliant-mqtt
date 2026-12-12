"""Single-room, host-only Chromium renderer. Never launch a browser on the panel."""

from __future__ import annotations

import argparse
import io
import json
import os
import re
import select
import socket
import struct
import threading
import time
import zlib
from collections.abc import Callable
from dataclasses import dataclass
from importlib import import_module
from pathlib import Path
from typing import Any, TypeVar
from urllib.parse import urlsplit

INPUT = struct.Struct("!4sQBHH")
SIZE = (720, 1280)
PATH = re.compile(
    r"/(?:lovelace|[a-z0-9][a-z0-9_]*(?:-[a-z0-9_]+)+)/[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}"
)
# Built-in Home Assistant panels whose names also satisfy the dashboard pattern.
RESERVED = frozenset({"developer-tools", "media-browser", "shopping-list"})
# The sync CDP call has no timeout and waits for a page that may never yield.
DISPATCH_LIMIT = 2.0
T = TypeVar("T")


def _abandon() -> None:
    os._exit(70)


def bounded(
    seconds: float, channel: socket.socket, call: Callable[[], T], abandon: Callable[[], None]
) -> T:
    """Close the stream, then abandon the process, if a browser call outlives its bound."""

    def expired() -> None:
        try:
            channel.shutdown(socket.SHUT_RDWR)
        finally:
            abandon()

    timer = threading.Timer(seconds, expired)
    timer.daemon = True
    timer.start()
    try:
        return call()
    finally:
        timer.cancel()


@dataclass(frozen=True)
class Assignment:
    panel: str
    path: str

    @classmethod
    def parse(cls, data: dict[str, object]) -> Assignment:
        fixed = {"css_width": 360, "css_height": 640, "device_scale_factor": 2}
        if set(data) != set(fixed) | {"panel", "path"} or any(
            type(data[key]) is not int or data[key] != value for key, value in fixed.items()
        ):
            raise ValueError("unsupported assignment")
        panel, path = data["panel"], data["path"]
        if not isinstance(panel, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", panel):
            raise ValueError("invalid panel")
        if (
            not isinstance(path, str)
            or len(path) > 130
            or not PATH.fullmatch(path)
            or len(path.split("/")[1]) > 64
            or path.split("/")[1] in RESERVED
        ):
            raise ValueError("invalid view")
        return cls(panel, path)

    def url(self, origin: str) -> str:
        if not re.fullmatch(r"https://[a-zA-Z0-9.-]+(?::[0-9]{1,5})?", origin):
            raise ValueError("expected HTTPS origin only")
        if not urlsplit(origin).hostname or urlsplit(origin).port == 0:
            raise ValueError("invalid host")
        return origin + self.path


def frame(sequence: int, pixels: bytes) -> bytes:
    if len(pixels) != SIZE[0] * SIZE[1] * 4 or sequence <= 0:
        raise ValueError("invalid frame")
    payload = zlib.compress(pixels, level=1)
    return struct.pack("!4sQI", b"BFR1", sequence, len(payload)) + payload


class Renderer:
    """One outstanding frame, one touch contact and one pre-bound private stream."""

    def __init__(self, channel: socket.socket, dispatch: Callable[[int, int, int], None]) -> None:
        self.channel = channel
        self.dispatch = dispatch
        self.sequence = 0
        self.displayed = 0
        self.pending = False
        self.contact = False

    def receive(self, record: bytes) -> bool:
        magic, sequence, kind, x, y = INPUT.unpack(record)
        if magic != b"BIN1" or not sequence or kind > 5 or x >= 360 or y >= 640:
            raise ValueError("invalid input")
        if kind in (0, 4, 5) and (x or y):
            raise ValueError("unexpected coordinates")
        if kind == 0:
            if not self.pending or sequence != self.sequence:
                raise ValueError("unexpected acknowledgement")
            self.pending = False
            self.displayed = sequence
            return True
        if sequence != self.displayed:
            raise ValueError("input from another frame")
        if kind == 5:
            return False
        if (kind == 1) == self.contact:
            raise ValueError("invalid contact transition")
        self.contact = kind in (1, 2)
        self.dispatch(kind, x, y)
        return True

    def serve(self, capture: Callable[[], bytes]) -> None:
        self.channel.settimeout(2)
        due = time.monotonic()
        expires = due + 4
        buffer = bytearray()
        while True:
            now = time.monotonic()
            if now >= expires:
                raise TimeoutError("no display acknowledgement")
            if not self.pending and now >= due:
                self.sequence += 1
                packet = frame(self.sequence, capture())
                if time.monotonic() >= expires:
                    raise TimeoutError("late image")
                self.channel.sendall(packet)
                self.pending = True
                due = now + 0.5
            wake = expires if self.pending else min(expires, due)
            ready, _, _ = select.select([self.channel], [], [], max(0, wake - time.monotonic()))
            if not ready:
                continue
            data = self.channel.recv(INPUT.size - len(buffer))
            if not data:
                if buffer or self.pending:
                    raise EOFError("incomplete response")
                return
            buffer.extend(data)
            if len(buffer) == INPUT.size:
                pending = self.pending
                if time.monotonic() >= expires:
                    raise TimeoutError("stale input")
                if not self.receive(bytes(buffer)):
                    return
                if pending and not self.pending:
                    expires = time.monotonic() + 4
                buffer.clear()


def render(
    page: Any,
    channel: socket.socket,
    target: str,
    abandon: Callable[[], None] = _abandon,
    *,
    check_view: Callable[[], None] | None = None,
) -> None:
    image = import_module("PIL.Image")
    session = page.context.new_cdp_session(page)
    page.set_default_timeout(2500)
    changed = False

    def navigated(frame: Any) -> None:
        nonlocal changed
        if frame == page.main_frame and frame.url != target:
            changed = True

    page.on("framenavigated", navigated)

    def check() -> None:
        if changed or page.url != target or len(page.context.pages) != 1:
            raise ValueError("dashboard navigation stopped")
        if check_view is not None:
            check_view()

    def capture() -> bytes:
        check()
        png = page.screenshot(type="png", scale="device", timeout=2200)
        check()
        with image.open(io.BytesIO(png)) as pixels:
            if pixels.size != SIZE:
                raise ValueError("unexpected geometry")
            return bytes(pixels.convert("RGBA").tobytes("raw", "BGRA"))

    def dispatch(kind: int, x: int, y: int) -> None:
        check()
        event = {1: "touchStart", 2: "touchMove", 3: "touchEnd", 4: "touchCancel"}[kind]
        points = [{"x": x, "y": y, "id": 1}] if kind in (1, 2) else []
        bounded(
            DISPATCH_LIMIT,
            channel,
            lambda: session.send(
                "Input.dispatchTouchEvent", {"type": event, "touchPoints": points}
            ),
            abandon,
        )

    Renderer(channel, dispatch).serve(capture)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--assignment", type=Path, required=True)
    parser.add_argument("--panel", required=True)
    parser.add_argument("--fd", type=int, required=True)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--demo", action="store_true")
    source.add_argument("--origin")
    args = parser.parse_args()
    room = Assignment.parse(json.loads(args.assignment.read_bytes()))
    if room.panel != args.panel:
        raise SystemExit("wrong room")
    with socket.socket(fileno=args.fd) as channel:
        if channel.family != socket.AF_UNIX or channel.type != socket.SOCK_STREAM:
            raise SystemExit("expected private stream")
        channel.getpeername()
        with import_module("playwright.sync_api").sync_playwright() as runtime:
            browser = runtime.chromium.launch(headless=args.demo, chromium_sandbox=not args.demo)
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
                if args.demo:
                    context.set_offline(True)
                    page.set_content(Path(__file__).with_name("kiosk_demo.html").read_text())
                    target = "about:blank"
                else:
                    target = room.url(args.origin)
                    page.goto(target, wait_until="domcontentloaded")
                    input("Verify the assigned view locally. Press Enter to share it: ")
                    if (
                        page.url != target
                        or not page.locator("home-assistant ha-panel-lovelace").count()
                    ):
                        raise ValueError("assigned view not ready")
                render(page, channel, target)
            finally:
                context.close()
                browser.close()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        raise SystemExit("renderer stopped; return to the local interface") from None
