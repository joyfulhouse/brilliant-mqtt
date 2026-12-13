"""Mutual authentication and live revocation using only inherited Unix sockets."""

from __future__ import annotations

import asyncio
import shutil
import socket
import ssl
from dataclasses import dataclass, replace
from typing import Any
from uuid import uuid4

import pytest

from custom_components.brilliant_mqtt import room_transport
from custom_components.brilliant_mqtt.room_relay import RoomBinding, RoomStream
from custom_components.brilliant_mqtt.room_transport import RoomTransport, TransportError
from tools.kiosk_tls_demo import synthetic_contexts

pytestmark = pytest.mark.skipif(
    shutil.which("openssl") is None, reason="OpenSSL CLI required for disposable mTLS identities"
)


@dataclass
class Grant:
    live: bool = True

    def allowed(self) -> bool:
        return self.live


class Pair:
    def __init__(self, defect: str = "") -> None:
        self.room = RoomBinding(
            "hall", "SHA256:" + "a" * 43, "/lovelace/0", "b" * 64, 3, str(uuid4()), str(uuid4())
        )
        room = self.room
        changes: dict[str, Any] = {
            "panel": "office",
            "path": "/lovelace/other",
            "fingerprint": "SHA256:" + "d" * 43,
            "manifest_sha256": "c" * 64,
            "transaction_id": str(uuid4()),
            "boot_id": str(uuid4()),
            "generation": 2,
        }
        if defect in changes:
            room = replace(room, **{defect: changes[defect]})
        host_context, relay_pin, client_context, host_pin = synthetic_contexts()
        if defect == "host_pin":
            host_pin = "f" * 64
        if defect == "relay_pin":
            relay_pin = "f" * 64
        if defect == "optional":
            host_context.verify_mode = ssl.CERT_OPTIONAL
        if defect == "old_tls":
            client_context.minimum_version = ssl.TLSVersion.TLSv1_2
        if defect == "no_name":
            client_context.check_hostname = False
        if defect == "untrusted":
            client_context = synthetic_contexts()[2]
        self.host_grant = Grant(defect != "no_host_consent")
        self.relay_grant = Grant(defect != "no_relay_consent")
        left, right = socket.socketpair()
        self.server: RoomTransport[Any, Any] = RoomTransport(
            room, left, host_context, relay_pin, self.host_grant.allowed
        )
        self.client: RoomTransport[Any, Any] = RoomTransport(
            self.room, right, client_context, host_pin, self.relay_grant.allowed
        )
        self.started = asyncio.Event()
        self.preparing = asyncio.Event()
        self.stall = defect == "stall"
        self.browser: socket.socket | None = None
        self.service = asyncio.create_task(self.server.serve(self.produce))

    async def produce(self, binding: Any) -> Any:
        assert binding == self.room
        self.preparing.set()
        if self.stall:
            await asyncio.Event().wait()
        self.browser, channel = socket.socketpair()
        self.browser.setblocking(False)
        return RoomStream(binding, channel, self.host_grant.allowed, self.started.set)

    async def open(self) -> Any:
        return await asyncio.wait_for(self.client.open(self.room, RoomStream), 2)

    async def close(self) -> None:
        self.client.close()
        self.server.close()
        self.service.cancel()
        await asyncio.gather(self.service, return_exceptions=True)
        await asyncio.wait_for(self.client.wait_closed(), 1)
        if self.browser:
            self.browser.close()


@pytest.mark.parametrize(
    "defect",
    [
        "host_pin",
        "relay_pin",
        "optional",
        "old_tls",
        "no_name",
        "untrusted",
        "no_host_consent",
        "no_relay_consent",
        "panel",
        "fingerprint",
        "path",
        "manifest_sha256",
        "generation",
        "transaction_id",
        "boot_id",
    ],
)
async def test_mismatches_fail_before_browser_open(defect: str) -> None:
    pair = Pair(defect)
    try:
        with pytest.raises(TransportError, match="^room_transport_refused$"):
            await pair.open()
        with pytest.raises(TransportError, match="^room_transport_refused$"):
            await asyncio.wait_for(pair.service, 1)
        assert pair.browser is None and not pair.started.is_set()
        assert not pair.client.valid() and not pair.server.valid()
    finally:
        await pair.close()


@pytest.mark.parametrize("side", ["relay", "host", "browser", "receiver"])
async def test_duplex_one_shot_and_revocation(side: str) -> None:
    pair = Pair()
    try:
        stream = await pair.open()
        assert pair.browser is not None
        with stream.channel as receiver:
            receiver.setblocking(False)
            assert stream.valid() and not pair.started.is_set()
            with pytest.raises(TransportError):
                await pair.open()
            stream.start()
            await asyncio.wait_for(pair.started.wait(), 1)
            with pytest.raises(TransportError):
                stream.start()
            loop = asyncio.get_running_loop()
            for source, destination in ((pair.browser, receiver), (receiver, pair.browser)):
                await loop.sock_sendall(source, b"fixture")
                assert await asyncio.wait_for(loop.sock_recv(destination, 7), 1) == b"fixture"
            if side == "relay":
                pair.relay_grant.live = False
                await loop.sock_sendall(receiver, b"withdrawn")
            elif side == "host":
                pair.host_grant.live = False
                await loop.sock_sendall(pair.browser, b"withdrawn")
            elif side == "browser":
                pair.browser.close()
            else:
                receiver.close()
            await asyncio.wait_for(pair.client.wait_closed(), 1)
            await asyncio.wait_for(pair.service, 1)
            assert not stream.valid() and not pair.server.valid()
            if side in ("relay", "host"):
                destination = pair.browser if side == "relay" else receiver
                assert await asyncio.wait_for(loop.sock_recv(destination, 9), 1) == b""
    finally:
        await pair.close()


async def test_abandoned_before_start_never_activates_browser() -> None:
    pair = Pair()
    try:
        stream = await pair.open()
        stream.channel.close()
        await asyncio.wait_for(pair.client.wait_closed(), 1)
        await asyncio.wait_for(pair.service, 1)
        assert not pair.started.is_set()
    finally:
        await pair.close()


@pytest.mark.parametrize("side", ["host", "relay"])
async def test_pre_start_data_is_not_buffered_for_later_consent(side: str) -> None:
    pair = Pair()
    try:
        stream = await pair.open()
        assert pair.browser is not None
        with stream.channel:
            peer = pair.browser if side == "host" else stream.channel
            peer.sendall(b"premature")
            await asyncio.wait_for(pair.client.wait_closed(), 1)
            await asyncio.wait_for(pair.service, 1)
            assert not pair.started.is_set()
    finally:
        await pair.close()


@pytest.mark.parametrize("cancel", [False, True])
async def test_handshake_cancellation_closes_wire(cancel: bool) -> None:
    room = RoomBinding(
        "hall", "SHA256:" + "a" * 43, "/lovelace/0", "b" * 64, 2, str(uuid4()), str(uuid4())
    )
    _, _, context, pin = synthetic_contexts()
    wire, idle = socket.socketpair()
    client: RoomTransport[Any, Any] = RoomTransport(room, wire, context, pin, lambda: True)
    with idle:
        idle.setblocking(False)
        task = asyncio.create_task(client.open(room, RoomStream))
        assert await asyncio.wait_for(asyncio.get_running_loop().sock_recv(idle, 4096), 1)
        if cancel:
            task.cancel()
        else:
            client.close()
        with pytest.raises(asyncio.CancelledError if cancel else TransportError):
            await asyncio.wait_for(task, 1)
        await asyncio.wait_for(client.wait_closed(), 1)
        assert wire.fileno() == -1 and not client.valid()


@pytest.mark.parametrize("side", ["host", "relay"])
async def test_revoke_during_preparation(side: str) -> None:
    pair = Pair("stall")
    task = asyncio.create_task(pair.open())
    try:
        await asyncio.wait_for(pair.preparing.wait(), 1)
        grant = pair.host_grant if side == "host" else pair.relay_grant
        grant.live = False
        with pytest.raises(TransportError):
            await asyncio.wait_for(task, 1)
        with pytest.raises(TransportError):
            await asyncio.wait_for(pair.service, 1)
        await asyncio.wait_for(pair.server.wait_closed(), 1)
        assert not pair.started.is_set()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await pair.close()


async def test_close_fences_immediately_and_releases_after_reader_cleanup() -> None:
    pair = Pair()
    try:
        stream = await pair.open()
        with stream.channel:
            stream.start()
            await asyncio.wait_for(pair.started.wait(), 1)
            assert pair.browser is not None
            pair.browser.sendall(b"ready")
            stream.channel.setblocking(False)
            loop = asyncio.get_running_loop()
            assert await asyncio.wait_for(loop.sock_recv(stream.channel, 5), 1) == b"ready"
            local = pair.client._local
            assert local is not None
            descriptor = local.fileno()
            pair.client.close()
            assert not stream.valid() and local.fileno() == descriptor
            await asyncio.wait_for(pair.client.wait_closed(), 1)
            assert local.fileno() == -1
            read, write = socket.socketpair()
            with read, write:
                read.setblocking(False)
                receive = asyncio.create_task(loop.sock_recv(read, 1))
                await asyncio.sleep(0)
                write.sendall(b"x")
                assert await asyncio.wait_for(receive, 1) == b"x"
    finally:
        await pair.close()


def test_deadlines_fit_inside_relay_admission() -> None:
    assert room_transport._HANDSHAKE + room_transport._PREPARE + 1 < 30


async def test_buffered_data_is_discarded_when_transport_reports_loss() -> None:
    pair = Pair()
    try:
        stream = await pair.open()
        with stream.channel:
            stream.channel.setblocking(False)
            stream.start()
            await asyncio.wait_for(pair.started.wait(), 1)
            assert pair.browser is not None
            pair.browser.sendall(b"ready")
            loop = asyncio.get_running_loop()
            assert await asyncio.wait_for(loop.sock_recv(stream.channel, 5), 1) == b"ready"
            reader = pair.client._reader
            assert reader is not None
            reader.feed_data(b"discard me")
            reader.feed_eof()
            assert not reader.at_eof() and not stream.valid()
            await asyncio.wait_for(pair.client.wait_closed(), 1)
            assert await asyncio.wait_for(loop.sock_recv(stream.channel, 10), 1) == b""
    finally:
        await pair.close()


async def test_wrong_start_echo_refuses_all_browser_data(monkeypatch: pytest.MonkeyPatch) -> None:
    pair = Pair()
    try:
        stream = await pair.open()
        with stream.channel:
            stream.channel.setblocking(False)
            send = pair.server._send

            async def wrong_echo(data: bytes) -> None:
                assert data[:1] == b"A" and len(data) == 33
                await send(data[:-1] + bytes([data[-1] ^ 1]) + b"never share")

            monkeypatch.setattr(pair.server, "_send", wrong_echo)
            stream.start()
            await asyncio.wait_for(pair.client.wait_closed(), 1)
            assert not stream.valid()
            loop = asyncio.get_running_loop()
            assert await asyncio.wait_for(loop.sock_recv(stream.channel, 11), 1) == b""
    finally:
        await pair.close()
