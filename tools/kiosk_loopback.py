"""Offline full-stream smoke test: Chromium, HA's relay, and the sealed display adapter."""

from __future__ import annotations

import argparse
import asyncio
import fcntl
import os
import runpy
import socket
import threading
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import Any
from uuid import uuid4

from brilliant_kiosk_client import FRAME_BYTES
from brilliant_kiosk_client.touch import EVENT
from brilliant_kiosk_recovery.helper import (
    UNIT,
    Identity,
    KioskError,
    Record,
    Release,
    StockImage,
    require,
)
from brilliant_kiosk_recovery.office_display import Binding, Handles, Office, OfficeDisplay
from tools.kiosk_host import RoomHost
from tools.kiosk_tls_demo import synthetic_contexts

ROOT = Path(__file__).resolve().parents[1]
RELAY = runpy.run_path(str(ROOT / "custom_components/brilliant_mqtt/room_relay.py"))
ABI = (ROOT / "deploy/kiosk/office-abi.example.json").read_bytes()
_ADD_SEALS = 1033


class SyntheticPanel:
    """The only IO is private socketpairs, a synthetic pipe and anonymous memory."""

    def __init__(self, expected: Any) -> None:
        self.expected = expected
        self.surface = os.memfd_create("room-test", os.MFD_ALLOW_SEALING)
        os.ftruncate(self.surface, FRAME_BYTES * 3)
        fcntl.fcntl(self.surface, _ADD_SEALS, 7)
        self.touch, self.events = os.pipe()
        self.screen, self.peer = socket.socketpair()
        self.live = threading.Event()
        self.live.set()
        self.released = False

    def ready(self, binding: Binding) -> bool:
        return binding.matches(self.expected) and self.live.is_set()

    def acquire(self, binding: Binding) -> Handles:
        require(self.ready(binding))
        stream = RELAY["RoomStream"](self.expected, self.screen, self.live.is_set)
        return Handles(os.dup(self.surface), os.dup(self.touch), stream)

    def exclusive(self, binding: Binding) -> AbstractContextManager[bool]:
        return nullcontext(self.ready(binding))

    def release(self, binding: Binding) -> None:
        require(binding.matches(self.expected) and self.screen.fileno() < 0)
        self.released = True

    async def open(self, binding: Any) -> Any:
        require(binding == self.expected)
        return RELAY["RoomStream"](binding, self.peer, self.live.is_set)

    def contact(self, horizontal: int, vertical: int, *, lift: bool) -> None:
        records = [(3, 57, 1), (3, 53, horizontal), (3, 54, vertical), (0, 0, 0)]
        if lift:
            records.extend([(3, 57, -1), (0, 0, 0)])
        os.write(self.events, b"".join(EVENT.pack(0, 0, *event) for event in records))

    def exercise(self) -> int:
        binding = self.expected
        office = Office(binding.fingerprint, binding.path, ABI, self)
        identity = Identity(binding.panel, "synthetic", binding.boot_id)
        record = Record(
            identity,
            "starting",
            binding.generation,
            binding.transaction_id,
            StockImage(UNIT, "fixture", "runtime", "routes", True, True, 1, 2),
        )
        release = Release(binding.manifest_sha256, "b" * 64, "0.1.0", {})
        display = OfficeDisplay(office, lambda live: require(live == identity))
        offset = (844 * 720 + 360) * 4
        try:
            display.preflight(record, release)
            display.start(record, release)
            first = os.pread(self.surface, 4, offset)
            self.contact(360, 844, lift=True)
            display.pump(1.1, committed=False)
            require(os.pread(self.surface, 4, offset) == first)
            self.contact(360, 844, lift=True)
            display.pump(1.6, committed=True)
            require(os.pread(self.surface, 4, offset) != first)
            self.contact(12, 12, lift=False)
            try:
                display.pump(3, committed=True)
            except KioskError as error:
                require(str(error) == "kiosk_local_return")
                return display.sequence
            raise RuntimeError("local return missing")
        finally:
            display.close()

    def close(self) -> None:
        self.live.clear()
        self.peer.close()
        self.screen.close()
        for descriptor in (self.surface, self.touch, self.events):
            os.close(descriptor)


async def main(*, authenticated: bool = False) -> None:
    binding = RELAY["RoomBinding"](
        "office",
        "SHA256:" + "a" * 43,
        "/room-panel/office",
        "a" * 64,
        1,
        str(uuid4()),
        str(uuid4()),
    )
    panel = SyntheticPanel(binding)
    host = RoomHost(binding, RELAY["RoomStream"], panel.live.is_set, demo=True)
    relay = RELAY["RoomRelay"](binding, panel.live.is_set)
    service = None
    client = None
    try:
        await host.prepare()
        if authenticated:
            transport = runpy.run_path(
                str(ROOT / "custom_components/brilliant_mqtt/room_transport.py")
            )
            server_tls, relay_pin, client_tls, host_pin = await asyncio.to_thread(
                synthetic_contexts
            )
            left, right = socket.socketpair()
            server = transport["RoomTransport"](
                binding, left, server_tls, relay_pin, panel.live.is_set
            )
            client = transport["RoomTransport"](
                binding, right, client_tls, host_pin, panel.live.is_set
            )
            service = asyncio.create_task(server.serve(host.open))
            await relay.prepare(lambda grant: client.open(grant, RELAY["RoomStream"]))
        else:
            await relay.prepare(host.open)
        await relay.connect(panel.open)
        frames, _ = await asyncio.gather(asyncio.to_thread(panel.exercise), relay.wait_ready())
        await asyncio.wait_for(relay.wait_closed(), 3)
        require(panel.released and not relay.valid())
        if service is not None:
            await asyncio.wait_for(service, 3)
            print("transport=mutual-tls-1.3 binding=verified")
        print(
            f"frames={frames} probation=blocked tap=verified "
            "local_return=verified released=verified"
        )
    finally:
        relay.close()
        if client is not None:
            client.close()
            await client.wait_closed()
        if service is not None:
            service.cancel()
            await asyncio.gather(service, return_exceptions=True)
        host.close()
        await host.wait_closed()
        panel.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--authenticated", action="store_true")
    asyncio.run(main(authenticated=parser.parse_args().authenticated))
