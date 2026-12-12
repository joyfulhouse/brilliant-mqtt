"""Private stream client. All local exits work without a renderer response."""

from __future__ import annotations

import os
import select
import socket
import stat
import time
from typing import Protocol

from . import ACK, CANCEL, INPUT, RETURN, ClientError, FrameReader, Preview
from .touch import Touch

STALE_SECONDS = 5.0
MAX_PENDING = 64 * INPUT.size


class Display(Protocol):
    def draw(self, pixels: bytes) -> None: ...
    def clear(self) -> None: ...


def _notify(channel: socket.socket, sequence: int, kind: int) -> None:
    if sequence:
        try:
            channel.send(INPUT.pack(b"BIN1", sequence, kind, 0, 0))
        except OSError:
            pass


def run(
    channel: socket.socket,
    display: Display,
    *,
    events_fd: int | None = None,
    touch_mode: str = "mt",
) -> str:
    """Consume a connected Unix stream. Caller owns descriptors and local handback."""
    if channel.family != socket.AF_UNIX or channel.type != socket.SOCK_STREAM:
        raise ClientError("private_stream_required")
    channel.getpeername()
    channel.setblocking(False)
    readers = [channel.fileno()]
    if events_fd is not None:
        mode = os.fstat(events_fd).st_mode
        if not (stat.S_ISFIFO(mode) or stat.S_ISREG(mode)):
            raise ClientError("synthetic_input_required")
        os.set_blocking(events_fd, False)
        readers.append(events_fd)
    touch = Touch(touch_mode)
    reader = FrameReader()
    displayed = 0
    pending = bytearray()
    stale = time.monotonic() + STALE_SECONDS
    keep_preview = False
    try:
        while True:
            now = time.monotonic()
            if touch.return_at is not None and now >= touch.return_at:
                if len(pending) % INPUT.size == 0:
                    _notify(channel, displayed, RETURN)
                return "local_return"
            if now >= stale:
                raise ClientError("frame_stale")
            wake = min(stale, touch.return_at or stale)
            readable, _, _ = select.select(
                readers, [channel.fileno()] if pending else [], [], wake - now
            )
            now = time.monotonic()
            if now >= stale:
                raise ClientError("frame_stale")
            if events_fd is not None and events_fd in readable:
                events = os.read(events_fd, 4096)
                if not events:
                    raise ClientError("input_closed")
                for kind, horizontal, vertical in touch.feed(events, now, bool(displayed)):
                    pending.extend(INPUT.pack(b"BIN1", displayed, kind, horizontal, vertical))
            if channel.fileno() in readable:
                data = channel.recv(reader.want)
                if not data:
                    if not displayed or reader.sequence or reader.buffer or pending:
                        raise ClientError("incomplete_stream")
                    keep_preview = isinstance(display, Preview)
                    return "eof"
                pixels = reader.feed(data, displayed)
                if pixels is not None:
                    if time.monotonic() >= stale:
                        raise ClientError("frame_stale")
                    display.draw(pixels)
                    del pixels
                    now = time.monotonic()
                    if now >= stale:
                        raise ClientError("frame_stale")
                    displayed = reader.sequence
                    reader = FrameReader()
                    stale = now + STALE_SECONDS
                    pending.extend(INPUT.pack(b"BIN1", displayed, ACK, 0, 0))
            if len(pending) > MAX_PENDING:
                raise ClientError("input_backpressure")
            if pending:
                try:
                    sent = channel.send(pending)
                except BlockingIOError:
                    continue
                if not sent:
                    raise ClientError("stream_closed")
                del pending[:sent]
    finally:
        if not keep_preview:
            if touch.reported is not None and len(pending) % INPUT.size == 0:
                _notify(channel, displayed, CANCEL)
            display.clear()
