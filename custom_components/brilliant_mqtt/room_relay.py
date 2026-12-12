"""Single-use private BFR1/BIN1 relay. No endpoint discovery, dialing or listeners."""

from __future__ import annotations

import asyncio
import os
import re
import socket
import struct
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from uuid import UUID

_FRAME = struct.Struct("!4sQI")
_INPUT = struct.Struct("!4sQBHH")
_STALE = 4.0
_SEGMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
_DASHBOARD = re.compile(r"lovelace|[a-z0-9][a-z0-9_]*(?:-[a-z0-9_]+)+")
_RESERVED = frozenset({"developer-tools", "media-browser", "shopping-list"})


def dashboard_path(value: object) -> str:
    """Require an explicit dashboard and view, never a URL to resolve."""
    if isinstance(value, str) and value.startswith("/") and len(value) <= 130:
        parts = value[1:].split("/")
        if (
            len(parts) == 2
            and parts[0] not in _RESERVED
            and _DASHBOARD.fullmatch(parts[0])
            and all(_SEGMENT.fullmatch(part) for part in parts)
        ):
            return value
    raise ValueError("invalid_dashboard_path")


class RoomError(RuntimeError):
    """Never expose provider exceptions, browser state, input or pixels."""


def _require(condition: bool) -> None:
    if not condition:
        raise RoomError("room_unverified")


@dataclass(frozen=True, repr=False)
class RoomBinding:
    panel: str
    fingerprint: str
    path: str
    manifest_sha256: str
    generation: int
    transaction_id: str
    boot_id: str

    def __post_init__(self) -> None:
        dashboard_path(self.path)
        _require(
            self.panel != "mesh" and bool(re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", self.panel))
        )
        _require(bool(re.fullmatch(r"SHA256:[A-Za-z0-9+/]{43}", self.fingerprint)))
        _require(bool(re.fullmatch(r"[a-f0-9]{64}", self.manifest_sha256)))
        _require(type(self.generation) is int and 0 < self.generation < 2**63)
        for value in (self.transaction_id, self.boot_id):
            _require(str(UUID(value)) == value and UUID(value).int != 0)

    def renderer_config(self) -> dict[str, str | int]:
        return {
            "panel": self.panel,
            "path": self.path,
            "css_width": 360,
            "css_height": 640,
            "device_scale_factor": 2,
        }


@dataclass(frozen=True, repr=False)
class RoomStream:
    binding: RoomBinding
    channel: socket.socket
    valid: Callable[[], bool]
    start: Callable[[], None] | None = None


RoomOpener = Callable[[RoomBinding], Awaitable[RoomStream]]
RoomProviders = tuple[RoomOpener, RoomOpener]


class RoomRelay:
    """Own transferred descriptors until either side loses authority or disconnects."""

    def __init__(self, binding: RoomBinding, authorized: Callable[[], bool]) -> None:
        self.binding = binding
        self._authorized = authorized
        self._streams: list[RoomStream] = []
        self._tasks: list[asyncio.Task[None]] = []
        self._closed = asyncio.Event()
        self._ready = asyncio.Event()
        self._displayed = 0
        self._pending = 0
        self._deadline = float("inf")

    @classmethod
    async def open(
        cls,
        binding: RoomBinding,
        host: RoomOpener,
        panel: RoomOpener,
        authorized: Callable[[], bool],
    ) -> RoomRelay:
        relay = cls(binding, authorized)
        await relay.prepare(host)
        await relay.connect(panel)
        return relay

    def valid(self) -> bool:
        try:
            allowed = (
                not self._closed.is_set()
                and asyncio.get_running_loop().time() < self._deadline
                and self._authorized() is True
                and all(
                    stream.binding == self.binding
                    and stream.channel.fileno() >= 0
                    and stream.valid() is True
                    for stream in self._streams
                )
            )
        except Exception:
            allowed = False
        if not allowed and not self._closed.is_set():
            self.close()
        return allowed

    async def _attach(self, opener: RoomOpener, seconds: float) -> None:
        _require(self.valid())
        async with asyncio.timeout(seconds):
            stream = await opener(self.binding)
        channel = stream.channel
        _require(isinstance(channel, socket.socket))
        self._streams.append(stream)
        _require(channel.family == socket.AF_UNIX and channel.type == socket.SOCK_STREAM)
        channel.getpeername()
        channel.setblocking(False)
        channel.set_inheritable(False)
        _require(self.valid())

    async def prepare(self, host: RoomOpener) -> None:
        try:
            _require(not self._streams)
            await self._attach(host, 30)
        except asyncio.CancelledError:
            self.close()
            raise
        except Exception:
            self.close()
            raise RoomError("room_host_unavailable") from None

    async def connect(self, panel: RoomOpener) -> None:
        try:
            _require(len(self._streams) == 1)
            await self._attach(panel, 120)
            host_stream, panel_stream = self._streams
            source, screen = host_stream.channel, panel_stream.channel
            _require(not os.path.samestat(os.fstat(source.fileno()), os.fstat(screen.fileno())))
            for stream in (panel_stream, host_stream):
                _require(self.valid())
                if stream.start is not None:
                    stream.start()
            _require(self.valid())
            self._deadline = asyncio.get_running_loop().time() + _STALE
            for worker in (
                self._frames(source, screen),
                self._inputs(screen, source),
                self._watch(),
            ):
                task = asyncio.create_task(worker)
                self._tasks.append(task)
                task.add_done_callback(self._finished)
        except asyncio.CancelledError:
            self.close()
            raise
        except Exception:
            self.close()
            raise RoomError("room_stream_unavailable") from None

    def close(self) -> None:
        self._closed.set()
        self._ready.set()
        for stream in self._streams:
            with suppress(OSError):
                stream.channel.shutdown(socket.SHUT_RDWR)
            stream.channel.close()
        for task in self._tasks:
            if not task.done() and task is not asyncio.current_task():
                task.cancel()

    async def wait_ready(self) -> None:
        await self._ready.wait()
        _require(self.valid() and self._displayed > 0)

    async def wait_closed(self) -> None:
        await self._closed.wait()
        await asyncio.gather(*self._tasks, return_exceptions=True)

    def _finished(self, task: asyncio.Task[None]) -> None:
        if not task.cancelled():
            task.exception()
        self.close()

    async def _watch(self) -> None:
        while self.valid():
            with suppress(TimeoutError):
                await asyncio.wait_for(self._closed.wait(), 0.1)

    async def _read(self, channel: socket.socket, count: int) -> bytes:
        buffer = bytearray()
        while len(buffer) < count:
            _require(self.valid())
            chunk = await asyncio.get_running_loop().sock_recv(channel, count - len(buffer))
            _require(bool(chunk))
            buffer.extend(chunk)
        return bytes(buffer)

    async def _write(self, channel: socket.socket, data: bytes) -> None:
        remaining = memoryview(data)
        while remaining:
            _require(self.valid())
            try:
                sent = channel.send(remaining)
            except BlockingIOError:
                await asyncio.sleep(0.005)
                continue
            _require(sent > 0)
            remaining = remaining[sent:]

    async def _frames(self, source: socket.socket, screen: socket.socket) -> None:
        while True:
            header = await self._read(source, _FRAME.size)
            magic, sequence, size = _FRAME.unpack(header)
            _require(magic == b"BFR1" and not self._pending and sequence > self._displayed)
            _require(0 < size <= 4 * 1024 * 1024)
            await self._write(screen, header)
            while size:
                chunk = await self._read(source, min(size, 65536))
                await self._write(screen, chunk)
                size -= len(chunk)
            self._pending = sequence

    async def _inputs(self, screen: socket.socket, source: socket.socket) -> None:
        contact = False
        while True:
            record = await self._read(screen, _INPUT.size)
            magic, sequence, kind, horizontal, vertical = _INPUT.unpack(record)
            _require(magic == b"BIN1" and sequence > 0 and kind <= 5)
            _require(horizontal < 360 and vertical < 640)
            if kind in (0, 4, 5):
                _require(horizontal == vertical == 0)
            if kind == 0:
                _require(sequence == self._pending and self.valid())
                self._displayed, self._pending = sequence, 0
                self._deadline = asyncio.get_running_loop().time() + _STALE
            else:
                _require(sequence == self._displayed)
                if kind != 5:
                    _require((kind == 1) != contact)
                    contact = kind in (1, 2)
            await self._write(source, record)
            if kind == 5:
                return
            if kind == 0:
                self._ready.set()
            await asyncio.sleep(0)
