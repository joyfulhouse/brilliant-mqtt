"""Trusted display loop for inherited, synthetic Office surfaces. No device paths."""

from __future__ import annotations

import fcntl
import os
import select
import socket
import stat
import time
from collections.abc import Callable
from contextlib import AbstractContextManager, ExitStack
from dataclasses import dataclass, fields
from typing import Protocol

from brilliant_kiosk_client import ACK, FRAME_BYTES, INPUT, RETURN, FrameReader
from brilliant_kiosk_client.touch import EVENT, Touch

from .helper import Identity, KioskError, Record, Release, require
from .launcher import qualify

_GET_SEALS = 1034
_FIXED_SIZE = 0x01 | 0x02 | 0x04
_STALE = 5.0
_FIRST_FRAME = 3.0
# The room renderer abandons its stream four seconds after its last acknowledgement
# (tools/kiosk_renderer.py). Keep one second for result bookkeeping and a health sample.
_ACK_WINDOW = 4.0
_SLACK = 1.0


@dataclass(frozen=True)
class Binding:
    panel: str
    fingerprint: str
    path: str
    manifest_sha256: str
    generation: int
    transaction_id: str
    boot_id: str

    def matches(self, other: object) -> bool:
        for field in fields(self):
            expected = getattr(self, field.name)
            observed = getattr(other, field.name, None)
            if type(observed) is not type(expected) or observed != expected:
                return False
        return True


class RoomStream(Protocol):
    @property
    def binding(self) -> object: ...
    @property
    def channel(self) -> socket.socket: ...
    def valid(self) -> bool: ...


@dataclass(frozen=True)
class Handles:
    """One-shot transfer of the consumer's three private descriptor references."""

    surface: int
    touch: int
    stream: RoomStream


class Provider(Protocol):
    """Only the sealed helper owner may supply this seam, never a staged release."""

    def ready(self, binding: Binding) -> bool: ...
    def acquire(self, binding: Binding) -> Handles: ...
    def exclusive(self, binding: Binding) -> AbstractContextManager[bool]:
        """Validate the lease and serialize each use with revocation."""
        ...

    def release(self, binding: Binding) -> None: ...


@dataclass(frozen=True)
class Office:
    fingerprint: str
    path: str
    abi: bytes
    provider: Provider


def _validate(handles: Handles) -> None:
    surface, touch, channel = handles.surface, handles.touch, handles.stream.channel
    descriptors = (surface, touch, channel.fileno())
    require(all(type(fd) is int and fd >= 3 for fd in descriptors))
    require(len(set(descriptors)) == 3)
    info = os.fstat(surface)
    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 0 and info.st_size == FRAME_BYTES * 3)
    require(fcntl.fcntl(surface, _GET_SEALS) == _FIXED_SIZE)
    flags = fcntl.fcntl(surface, fcntl.F_GETFL)
    require(flags & os.O_ACCMODE == os.O_RDWR and not flags & os.O_APPEND)
    require(stat.S_ISFIFO(os.fstat(touch).st_mode))
    require(fcntl.fcntl(touch, fcntl.F_GETFL) & os.O_ACCMODE == os.O_RDONLY)
    require(channel.family == socket.AF_UNIX and channel.type == socket.SOCK_STREAM)
    channel.getpeername()
    for fd in descriptors:
        os.set_inheritable(fd, False)
    os.set_blocking(touch, False)
    channel.setblocking(False)


class OfficeDisplay:
    """Cooperative pump: the same supervised writer owns drawing and restoration."""

    def __init__(self, office: Office, check_admission: Callable[[Identity], None]) -> None:
        self.office = office
        self.check_admission = check_admission
        self.resources = ExitStack()
        self.active = False
        self.released = True

    def _binding(self, record: Record, release: Release) -> Binding:
        return Binding(
            record.identity.panel_id,
            self.office.fingerprint,
            self.office.path,
            release.manifest_sha256,
            record.generation,
            record.transaction_id,
            record.identity.boot_id,
        )

    def preflight(self, record: Record, release: Release) -> None:
        self.check_admission(record.identity)
        require(qualify(self.office.abi)["abi_match"] is True and EVENT.size == 16)
        require(bool(self.office.fingerprint and self.office.path))
        require(self.office.provider.ready(self._binding(record, release)))

    def start(self, record: Record, release: Release) -> None:
        require(self.released and record.phase == "starting" and record.baseline is not None)
        self.check_admission(record.identity)
        self.identity = record.identity
        self.binding = self._binding(record, release)
        provider = self.office.provider
        with ExitStack() as stack:
            handles = provider.acquire(self.binding)
            self.released = False
            stack.callback(self._release)
            for fd in {handles.touch, handles.surface}:
                if type(fd) is int and fd >= 3 and fd != handles.stream.channel.fileno():
                    stack.callback(os.close, fd)
            stack.callback(handles.stream.channel.close)
            _validate(handles)
            self.handles = handles
            self.reader = FrameReader()
            self.touch = Touch()
            self.sequence = 0
            self.acked = time.monotonic()
            self.expires = self.acked + _FIRST_FRAME
            self.active = True
            try:
                self.check(record)
                start = getattr(handles.stream, "start", None)
                if start is not None:
                    start()
                self.pump(_FIRST_FRAME, committed=False, first=True)
                require(self.sequence > 0)
                self.resources = stack.pop_all()
            except BaseException:
                self.active = False
                raise

    def budget(self) -> float:
        """Seconds the worker may block without pumping before this session must end."""
        require(self.active)
        return min(self.expires, self.acked + _ACK_WINDOW) - _SLACK - time.monotonic()

    def _release(self) -> None:
        self.office.provider.release(self.binding)
        self.released = True

    def close(self) -> None:
        self.active = False
        self.resources.close()
        require(self.released)

    def _valid(self) -> None:
        require(self.active and time.monotonic() < self.expires)
        stream = self.handles.stream
        require(self.binding.matches(stream.binding))
        require(stream.valid())

    def check(self, record: Record) -> None:
        self.check_admission(self.identity)
        self._valid()
        require(record.generation == self.binding.generation)
        require(record.transaction_id == self.binding.transaction_id)
        require(record.identity == self.identity)
        require(not record.active or record.active == self.binding.manifest_sha256)
        with self.office.provider.exclusive(self.binding) as held:
            require(held)

    def _send(self, kind: int, horizontal: int = 0, vertical: int = 0) -> None:
        self._valid()
        data = INPUT.pack(b"BIN1", self.sequence, kind, horizontal, vertical)
        require(self.handles.stream.channel.send(data) == len(data))

    def pump(self, seconds: float, *, committed: bool, first: bool = False) -> None:
        until = time.monotonic() + seconds
        channel = self.handles.stream.channel
        touch = self.handles.touch
        while time.monotonic() < until:
            self._valid()
            wake = min(until, self.expires, self.touch.return_at or until)
            timeout = min(0.25, max(0.0, wake - time.monotonic()))
            ready, _, _ = select.select([channel.fileno(), touch], [], [], timeout)
            self.check_admission(self.identity)
            with self.office.provider.exclusive(self.binding) as held:
                require(held)
                self._valid()
                now = time.monotonic()
                if self.touch.return_at is not None and now >= self.touch.return_at:
                    if self.sequence:
                        self._send(RETURN)
                    raise KioskError("kiosk_local_return")
                if touch in ready:
                    events = os.read(touch, 4096)
                    require(bool(events))
                    for action in self.touch.feed(events, now, committed):
                        self._send(*action)
                if channel.fileno() not in ready:
                    continue
                data = channel.recv(self.reader.want)
            pixels = self.reader.feed(data, self.sequence)
            if pixels is None:
                continue
            self.check_admission(self.identity)
            with self.office.provider.exclusive(self.binding) as held:
                require(held)
                self._valid()
                require(os.pwrite(self.handles.surface, pixels, 0) == FRAME_BYTES)
                self.sequence = self.reader.sequence
                self._send(ACK)
                self.acked = time.monotonic()
                self.expires = self.acked + _STALE
            self.reader = FrameReader()
            if first:
                return
        self._valid()
