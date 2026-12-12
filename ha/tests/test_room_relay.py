"""No endpoints: both trust boundaries supply already connected private streams."""

import asyncio
import socket
from collections.abc import Callable
from dataclasses import replace
from uuid import uuid4

import pytest

from custom_components.brilliant_mqtt.room_relay import (
    RoomBinding,
    RoomError,
    RoomRelay,
    RoomStream,
)
from tests.test_config_flow import _FINGERPRINT
from tools.kiosk_renderer import INPUT, frame


def binding() -> RoomBinding:
    return RoomBinding("hall", _FINGERPRINT, "/lovelace/0", "a" * 64, 3, str(uuid4()), str(uuid4()))


class Peer:
    def __init__(self) -> None:
        self.live = True
        self.started = False
        self.ready = asyncio.Event()
        self.peer, self.channel = socket.socketpair()
        self.peer.setblocking(False)
        self.expected: RoomBinding | None = None

    def start(self) -> None:
        self.started = True
        self.ready.set()

    async def open(self, grant: RoomBinding) -> RoomStream:
        self.expected = grant
        return RoomStream(grant, self.channel, lambda: self.live, self.start)

    def close(self) -> None:
        self.peer.close()
        self.channel.close()


async def receive(peer: Peer, size: int) -> bytes:
    data = bytearray()
    async with asyncio.timeout(1):
        while len(data) < size:
            chunk = await asyncio.get_running_loop().sock_recv(peer.peer, size - len(data))
            if not chunk:
                break
            data.extend(chunk)
    return bytes(data)


async def test_frame_input_and_local_return() -> None:
    host, panel = Peer(), Peer()
    grant = binding()
    relay = await RoomRelay.open(grant, host.open, panel.open, lambda: True)
    try:
        assert host.started and panel.started and host.expected == panel.expected == grant
        packet = frame(1, bytes(720 * 1280 * 4))
        host.peer.sendall(packet[:3])
        await asyncio.sleep(0)
        host.peer.sendall(packet[3:])
        assert await receive(panel, len(packet)) == packet
        for kind in [0, 1, 2, 3, 5]:
            record = INPUT.pack(b"BIN1", 1, kind, 0, 0)
            panel.peer.sendall(record)
            assert await receive(host, len(record)) == record
        await asyncio.wait_for(relay.wait_closed(), 1)
        assert not relay.valid()
        assert await receive(panel, 1) == b""
    finally:
        relay.close()
        host.close()
        panel.close()


@pytest.mark.parametrize(
    "field",
    ["panel", "fingerprint", "path", "manifest_sha256", "generation", "transaction_id", "boot_id"],
)
async def test_no_start_or_forwarding_on_wrong_binding(field: str) -> None:
    host, panel = Peer(), Peer()
    grant = binding()
    other = RoomBinding(
        "kitchen", "SHA256:" + "c" * 43, "/lovelace/1", "b" * 64, 4, str(uuid4()), str(uuid4())
    )

    async def wrong(expected: RoomBinding) -> RoomStream:
        return await panel.open(replace(expected, **{field: getattr(other, field)}))

    try:
        with pytest.raises(RoomError):
            await RoomRelay.open(grant, host.open, wrong, lambda: True)
        assert not host.started and not panel.started
        assert host.channel.fileno() == panel.channel.fileno() == -1
    finally:
        host.close()
        panel.close()


@pytest.mark.parametrize("event", ["host", "panel", "consent", "eof", "garbage", "stale", "close"])
async def test_revoke_both_directions_without_reconnect(event: str) -> None:
    host, panel = Peer(), Peer()
    consent = True
    relay = await RoomRelay.open(binding(), host.open, panel.open, lambda: consent)
    try:
        if event == "host":
            host.live = False
        elif event == "panel":
            panel.live = False
        elif event == "consent":
            consent = False
            host.peer.sendall(frame(1, bytes(720 * 1280 * 4)))
        elif event == "eof":
            panel.peer.close()
        elif event == "garbage":
            host.peer.sendall(b"x" * 16)
        elif event == "stale":
            panel.peer.sendall(INPUT.pack(b"BIN1", 7, 1, 0, 0))
        else:
            relay.close()
        await asyncio.wait_for(relay.wait_closed(), 1)
        assert not relay.valid()
        assert host.channel.fileno() == panel.channel.fileno() == -1
        if event != "eof":
            assert await receive(panel, 1) == b""
    finally:
        relay.close()
        host.close()
        panel.close()


async def test_cancel_pending_pair_closes_prepared_host() -> None:
    host = Peer()
    pending = asyncio.Event()

    async def wait(_binding: RoomBinding) -> RoomStream:
        pending.set()
        await asyncio.Future[None]()
        raise AssertionError

    try:
        task = asyncio.create_task(RoomRelay.open(binding(), host.open, wait, lambda: True))
        await asyncio.wait_for(pending.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert not host.started and host.channel.fileno() == -1
    finally:
        host.close()


@pytest.mark.parametrize("defect", ["duplicate", "datagram", "unconnected", "start", "invalid"])
async def test_reject_invalid_channels_and_start_failures(defect: str) -> None:
    host, panel = Peer(), Peer()

    def fail() -> None:
        raise RuntimeError("provider detail")

    async def opener(expected: RoomBinding) -> RoomStream:
        if defect == "unconnected":
            panel.channel.close()
            panel.channel = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        if defect == "datagram":
            panel.close()
            panel.channel, panel.peer = socket.socketpair(type=socket.SOCK_DGRAM)
        if defect == "duplicate":
            panel.channel.close()
            panel.channel = host.channel.dup()
        start: Callable[[], None] = fail if defect == "start" else panel.start
        return RoomStream(expected, panel.channel, lambda: defect != "invalid", start)

    try:
        with pytest.raises(RoomError, match="^room_stream_unavailable$"):
            await RoomRelay.open(binding(), host.open, opener, lambda: True)
        assert not host.started
        assert host.channel.fileno() == panel.channel.fileno() == -1
    finally:
        host.close()
        panel.close()


async def test_partial_frame_cannot_extend_ack_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("custom_components.brilliant_mqtt.room_relay._STALE", 0.05)
    host, panel = Peer(), Peer()
    relay = await RoomRelay.open(binding(), host.open, panel.open, lambda: True)
    try:
        host.peer.sendall(b"BFR1")
        await asyncio.wait_for(relay.wait_closed(), 1)
        with pytest.raises(RoomError):
            await relay.wait_ready()
    finally:
        host.close()
        panel.close()
