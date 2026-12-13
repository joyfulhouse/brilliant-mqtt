"""One authenticated browser-to-relay link over an already connected private socket."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import re
import secrets
import socket
import ssl
from collections.abc import Awaitable, Callable, Coroutine
from contextlib import suppress
from typing import Any, Protocol

_HANDSHAKE = 2.0
_PREPARE = 26.0
_ARM = 125.0
_CHUNK = 32768


class Binding(Protocol):
    @property
    def panel(self) -> str: ...
    @property
    def fingerprint(self) -> str: ...
    @property
    def path(self) -> str: ...
    @property
    def manifest_sha256(self) -> str: ...
    @property
    def generation(self) -> int: ...
    @property
    def transaction_id(self) -> str: ...
    @property
    def boot_id(self) -> str: ...


class Stream(Protocol):
    @property
    def channel(self) -> socket.socket: ...
    @property
    def binding(self) -> object: ...
    @property
    def valid(self) -> Callable[[], bool]: ...
    @property
    def start(self) -> Callable[[], None] | None: ...


class TransportError(RuntimeError):
    """Fixed error only; neither endpoint logs transport or assignment data."""


class _Reader(asyncio.StreamReader):
    """Stop consuming buffered data as soon as the TLS connection reports loss."""

    lost = False

    def feed_eof(self) -> None:
        self.lost = True
        super().feed_eof()

    def set_exception(self, exc: Exception) -> None:
        self.lost = True
        super().set_exception(exc)


def _require(condition: bool) -> None:
    if not condition:
        raise TransportError("room_transport_refused")


def _identity(room: Binding) -> bytes:
    fields = [
        room.panel,
        room.fingerprint,
        room.path,
        room.manifest_sha256,
        room.generation,
        room.transaction_id,
        room.boot_id,
    ]
    _require(type(room.generation) is int and 0 < room.generation < 2**63)
    _require(all(type(value) is str and 0 < len(value) <= 256 for value in fields[:4] + fields[5:]))
    return hashlib.sha256(json.dumps(fields, separators=(",", ":")).encode()).digest()


class RoomTransport[Bound: Binding, Local: Stream]:
    """Trusted owners provision both contexts, peer pins and expected grants independently."""

    def __init__(
        self,
        expected: Bound,
        wire: socket.socket,
        context: ssl.SSLContext,
        peer_sha256: str,
        authorized: Callable[[], bool],
    ) -> None:
        self._room = expected
        self._identity = _identity(expected)
        self._wire = wire
        self._context = context
        self._pin = peer_sha256
        self._authorized = authorized
        self._used = False
        self._stopped = asyncio.Event()
        self._finished = asyncio.Event()
        self._start = asyncio.Event()
        self._active = False
        self._local: socket.socket | None = None
        self._producer: Local | None = None
        self._reader: _Reader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._task: asyncio.Task[None] | None = None

    def _allowed(self) -> bool:
        try:
            return (
                not self._stopped.is_set()
                and (self._reader is None or not self._reader.lost)
                and self._authorized() is True
                and _identity(self._room) == self._identity
                and (self._producer is None or self._producer.valid() is True)
            )
        except Exception:
            return False

    def valid(self) -> bool:
        if not self._active and self._local is not None:
            try:
                self._local.recv(1, socket.MSG_PEEK)
            except BlockingIOError:
                pass
            except OSError:
                return False
            else:
                return False
        return (
            self._allowed()
            and self._reader is not None
            and not self._reader.at_eof()
            and self._writer is not None
            and not self._writer.is_closing()
            and self._local is not None
            and self._local.fileno() >= 0
        )

    def close(self) -> None:
        self._stopped.set()
        self._start.set()
        if self._local is not None:
            with suppress(OSError):
                self._local.shutdown(socket.SHUT_RDWR)
        if self._writer is not None:
            self._writer.transport.abort()
        elif not self._used:
            self._wire.close()
            self._finished.set()

    def _finish(self) -> None:
        if self._finished.is_set():
            return
        self.close()
        if self._local is not None:
            self._local.close()
        if self._writer is None:
            self._wire.close()
        self._finished.set()

    async def wait_closed(self) -> None:
        await self._finished.wait()

    def _claim(self) -> None:
        _require(not self._used and not self._stopped.is_set())
        self._used = True

    async def _guard(self, operation: Coroutine[Any, Any, None], seconds: float) -> None:
        task = asyncio.create_task(operation)
        watch = asyncio.create_task(self._watch())
        try:
            done, _ = await asyncio.wait(
                (task, watch), timeout=seconds, return_when=asyncio.FIRST_COMPLETED
            )
            _require(task in done and watch not in done and self._allowed())
            task.result()
        finally:
            task.cancel()
            watch.cancel()
            await asyncio.gather(task, watch, return_exceptions=True)

    async def _authenticate(self, *, server: bool) -> None:
        context = self._context
        _require(self._allowed() and context.verify_mode == ssl.CERT_REQUIRED)
        _require(context.minimum_version == ssl.TLSVersion.TLSv1_3)
        _require(server or context.check_hostname)
        _require(
            context.protocol == (ssl.PROTOCOL_TLS_SERVER if server else ssl.PROTOCOL_TLS_CLIENT)
        )
        _require(context.keylog_filename is None and bool(re.fullmatch("[0-9a-f]{64}", self._pin)))
        _require(self._wire.type == socket.SOCK_STREAM)
        _require(self._wire.family in (socket.AF_UNIX, socket.AF_INET, socket.AF_INET6))
        self._wire.getpeername()
        self._wire.setblocking(False)
        self._wire.set_inheritable(False)
        reader = _Reader(limit=_CHUNK)
        protocol = asyncio.StreamReaderProtocol(reader)
        loop = asyncio.get_running_loop()
        if server:
            transport, _ = await loop.connect_accepted_socket(
                lambda: protocol, self._wire, ssl=context, ssl_handshake_timeout=_HANDSHAKE
            )
        else:
            transport, _ = await loop.create_connection(
                lambda: protocol,
                sock=self._wire,
                ssl=context,
                server_hostname="kiosk-host.invalid",
                ssl_handshake_timeout=_HANDSHAKE,
            )
        self._reader = reader
        self._writer = asyncio.StreamWriter(transport, protocol, reader, loop)
        tls = self._writer.get_extra_info("ssl_object")
        _require(self._allowed() and tls.version() == "TLSv1.3" and not tls.session_reused)
        certificate = tls.getpeercert(binary_form=True)
        _require(
            bool(certificate)
            and hmac.compare_digest(hashlib.sha256(certificate).hexdigest(), self._pin)
        )
        mine, peer = (b"H", b"R") if server else (b"R", b"H")
        await self._send(b"BRM1" + mine + self._identity)
        _require(await reader.readexactly(37) == b"BRM1" + peer + self._identity)
        _require(self._allowed())

    async def _send(self, data: bytes) -> None:
        writer = self._writer
        if writer is None or writer.is_closing() or not self._allowed():
            raise TransportError("room_transport_closed")
        writer.write(data)
        await asyncio.wait_for(writer.drain(), 2)

    def _begin(self) -> None:
        _require(self.valid() and not self._start.is_set())
        self._start.set()

    async def _ready(self) -> None:
        assert self._reader is not None
        _require(await self._reader.readexactly(1) == b"R")

    async def open(
        self,
        binding: Bound,
        factory: Callable[[Bound, socket.socket, Callable[[], bool], Callable[[], None]], Local],
    ) -> Local:
        """Relay side: return an ordinary RoomStream without starting the browser pump."""
        self._claim()
        peer = None
        try:
            _require(_identity(binding) == self._identity)
            await self._guard(self._authenticate(server=False), _HANDSHAKE)
            await self._guard(self._ready(), _PREPARE + 1)
            self._local, peer = socket.socketpair()
            self._local.setblocking(False)
            _require(self.valid())
            stream = factory(binding, peer, self.valid, self._begin)
            self._task = asyncio.create_task(self._run())
            return stream
        except BaseException as error:
            if peer is not None:
                peer.close()
            self._finish()
            if not isinstance(error, Exception):
                raise
            raise TransportError("room_transport_refused") from None

    async def _prepare(self, opener: Callable[[Bound], Awaitable[Local]]) -> None:
        producer = await opener(self._room)
        self._producer = producer
        self._local = producer.channel
        _require(producer.binding == self._room and producer.start is not None)
        _require(self._local.family == socket.AF_UNIX and self._local.type == socket.SOCK_STREAM)
        self._local.getpeername()
        self._local.setblocking(False)
        _require(self.valid())
        await self._send(b"R")

    async def serve(self, opener: Callable[[Bound], Awaitable[Local]]) -> None:
        """Host side: handle one accepted stream. No listening, discovery or reconnect."""
        self._claim()
        try:
            await self._guard(self._authenticate(server=True), _HANDSHAKE)
            await self._guard(self._prepare(opener), _PREPARE)
            await self._run()
        except Exception:
            raise TransportError("room_transport_refused") from None
        finally:
            self._finish()

    async def _forward(self, *, outbound: bool) -> None:
        assert self._local is not None and self._reader is not None
        loop = asyncio.get_running_loop()
        while self.valid():
            if outbound:
                data = await loop.sock_recv(self._local, _CHUNK)
                if not data:
                    return
                await self._send(data)
            else:
                data = await self._reader.read(_CHUNK)
                if not data:
                    return
                remaining = memoryview(data)
                while remaining and self.valid():
                    try:
                        sent = self._local.send(remaining)
                    except BlockingIOError:
                        await asyncio.sleep(0.005)
                        continue
                    _require(sent > 0)
                    remaining = remaining[sent:]

    async def _watch(self) -> None:
        while self._allowed() if self._local is None else self.valid():
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stopped.wait(), 0.05)

    async def _pump(self) -> None:
        assert self._reader is not None
        if self._producer is not None:
            assert self._producer.start is not None
            request = await asyncio.wait_for(self._reader.readexactly(33), _ARM)
            _require(request[:1] == b"S" and self.valid())
            await self._send(b"A" + request[1:])
            _require(self.valid())
            self._active = True
            self._producer.start()
        else:
            await asyncio.wait_for(self._start.wait(), _ARM)
            _require(self.valid())
            nonce = secrets.token_bytes(32)
            await self._send(b"S" + nonce)
            _require(await asyncio.wait_for(self._reader.readexactly(33), 2) == b"A" + nonce)
            _require(self.valid())
            self._active = True
        tasks = [
            asyncio.create_task(self._forward(outbound=direction)) for direction in (True, False)
        ]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _run(self) -> None:
        tasks = [asyncio.create_task(self._watch()), asyncio.create_task(self._pump())]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            self.close()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self._finish()
