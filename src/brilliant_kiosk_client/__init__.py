"""Preview-only thin client. No browser, network listener or device discovery."""

from __future__ import annotations

import os
import stat
import struct
import tempfile
import zlib
from pathlib import Path

WIDTH = 720
HEIGHT = 1280
STRIDE = WIDTH * 4
FRAME_BYTES = STRIDE * HEIGHT
MAX_COMPRESSED = 4 * 1024 * 1024
FRAME = struct.Struct("!4sQI")
INPUT = struct.Struct("!4sQBHH")
ACK, DOWN, MOVE, UP, CANCEL, RETURN = range(6)


class ClientError(Exception):
    """Fixed error codes only: never log dashboard pixels or input data."""


class FrameReader:
    """One bounded BFR1 frame at a time; sequence commits only after display."""

    def __init__(self) -> None:
        self.buffer = bytearray()
        self.size = FRAME.size
        self.sequence = 0

    @property
    def want(self) -> int:
        return min(65536, self.size - len(self.buffer))

    def feed(self, data: bytes, displayed: int) -> bytes | None:
        if not data or len(data) > self.want:
            raise ClientError("invalid_frame_chunk")
        self.buffer.extend(data)
        if len(self.buffer) != self.size:
            return None
        if not self.sequence:
            magic, sequence, length = FRAME.unpack(self.buffer)
            if magic != b"BFR1" or sequence <= displayed or not 0 < length <= MAX_COMPRESSED:
                raise ClientError("invalid_frame_header")
            self.sequence = sequence
            self.size = length
            self.buffer.clear()
            return None
        decoder = zlib.decompressobj()
        try:
            pixels = decoder.decompress(self.buffer, FRAME_BYTES + 1)
        except zlib.error:
            raise ClientError("invalid_compression") from None
        if (
            len(pixels) != FRAME_BYTES
            or not decoder.eof
            or decoder.unused_data
            or decoder.unconsumed_tail
            or pixels[3::4].count(255) != WIDTH * HEIGHT
        ):
            raise ClientError("invalid_pixels")
        return pixels


def blit(pixels: bytes, target: memoryview, *, page: int = 0) -> None:
    """Copy one visible portrait page into a synthetic 720x3840 BGRA surface."""
    if (
        len(pixels) != FRAME_BYTES
        or target.nbytes != FRAME_BYTES * 3
        or target.readonly
        or not target.c_contiguous
        or type(page) is not int
        or not 0 <= page < 3
    ):
        raise ClientError("invalid_surface")
    start = page * FRAME_BYTES
    target.cast("B")[start : start + FRAME_BYTES] = pixels


class MockFramebuffer:
    """Synthetic three-page portrait surface, never mapped from a device by the client."""

    def __init__(self, surface: memoryview, *, page: int = 0) -> None:
        self.surface = surface
        self.page = page

    def draw(self, pixels: bytes) -> None:
        blit(pixels, self.surface, page=self.page)

    def clear(self) -> None:
        self.draw(b"\0\0\0\xff" * (WIDTH * HEIGHT))


class Preview:
    """Atomically publish one private raw frame. Never open the destination for writing."""

    def __init__(self, path: Path) -> None:
        self.path = path.parent.resolve(strict=True) / path.name
        if any(self.path.is_relative_to(root) for root in ("/dev", "/proc", "/sys")):
            raise ClientError("preview_only")
        self.owned: tuple[int, int] | None = None
        self._check_path()

    def _check_path(self) -> None:
        try:
            info = self.path.lstat()
        except FileNotFoundError:
            return
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.geteuid()
            or info.st_size not in (0, FRAME_BYTES)
            or self.owned is not None
            and self.owned != (info.st_dev, info.st_ino)
        ):
            raise ClientError("preview_only")

    def draw(self, pixels: bytes) -> None:
        if len(pixels) != FRAME_BYTES:
            raise ClientError("invalid_surface")
        temporary = tempfile.NamedTemporaryFile(dir=self.path.parent, delete=False)
        try:
            with temporary:
                temporary.write(pixels)
                info = os.fstat(temporary.fileno())
            self._check_path()
            os.replace(temporary.name, self.path)
            self.owned = info.st_dev, info.st_ino
        finally:
            Path(temporary.name).unlink(missing_ok=True)

    def clear(self) -> None:
        if self.owned is not None:
            self._check_path()
            self.path.unlink(missing_ok=True)
            self.owned = None
