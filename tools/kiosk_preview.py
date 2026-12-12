"""Run a fully offline browser / ARM32 input / in-memory display round trip."""

import hashlib
import os
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
from pathlib import Path

from brilliant_kiosk_client.client import run
from brilliant_kiosk_client.touch import EVENT
from tools.kiosk_renderer import render


class DemoDisplay:
    def __init__(self, events: int) -> None:
        self.events = events
        self.frames = 0
        self.changed = False
        self.cleared = False
        self.deadline = time.monotonic() + 15

    def contact(self, horizontal: int, vertical: int, *, release: bool) -> None:
        records = [(3, 57, 1), (3, 53, horizontal), (3, 54, vertical), (0, 0, 0)]
        if release:
            records.extend([(3, 57, -1), (0, 0, 0)])
        os.write(self.events, b"".join(EVENT.pack(0, 0, *record) for record in records))

    def draw(self, pixels: bytes) -> None:
        if time.monotonic() >= self.deadline:
            raise TimeoutError("preview deadline")
        self.frames += 1
        offset = (844 * 720 + 360) * 4
        if self.frames == 1:
            self.initial = pixels[offset : offset + 4]
            self.contact(360, 844, release=True)
        elif not self.changed and pixels[offset : offset + 4] != self.initial:
            self.changed = True
            self.contact(12, 12, release=False)
        if self.frames <= 2:
            digest = hashlib.sha256(pixels).hexdigest()
            print(f"frame={self.frames} bytes={len(pixels)} sha256={digest}")

    def clear(self) -> None:
        self.cleared = True


def main() -> None:
    with import_module("playwright.sync_api").sync_playwright() as runtime:
        browser = runtime.chromium.launch()
        context = browser.new_context(
            viewport={"width": 360, "height": 640},
            device_scale_factor=2,
            has_touch=True,
            is_mobile=True,
            accept_downloads=False,
            service_workers="block",
        )
        context.set_offline(True)
        page = context.new_page()
        page.set_content(Path(__file__).with_name("kiosk_demo.html").read_text())
        host, screen = socket.socketpair()
        source, events = os.pipe()
        try:
            display = DemoDisplay(events)
            with ThreadPoolExecutor(max_workers=1) as executor, host, screen:
                client = executor.submit(run, screen, display, events_fd=source)
                render(page, host, "about:blank")
                result = client.result(timeout=5)
            if (
                result != "local_return"
                or not display.cleared
                or not display.changed
                or page.locator("button").get_attribute("aria-pressed") != "true"
            ):
                raise RuntimeError("preview incomplete")
            print(f"frames={display.frames} tap=verified local_return=verified cleared=verified")
        finally:
            os.close(source)
            os.close(events)
            browser.close()


if __name__ == "__main__":
    main()
