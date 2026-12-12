"""Synthetic kiosk wire, file-backed framebuffer, input and CLI integration."""

from __future__ import annotations

import mmap
import os
import socket
import stat
import subprocess
import sys
import zlib
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

import pytest

from brilliant_kiosk_client import (
    ACK,
    CANCEL,
    DOWN,
    FRAME,
    FRAME_BYTES,
    INPUT,
    MAX_COMPRESSED,
    MOVE,
    RETURN,
    UP,
    ClientError,
    FrameReader,
    MockFramebuffer,
    Preview,
    blit,
    client,
)
from brilliant_kiosk_client.touch import (
    ABS_X,
    ABS_Y,
    BTN_TOUCH,
    EV_ABS,
    EV_KEY,
    EV_SYN,
    EVENT,
    MT_X,
    MT_Y,
    SLOT,
    SYN_DROPPED,
    SYN_REPORT,
    TRACKING,
    Touch,
)

PIXELS = b"\x12\x34\x56\xff" * (FRAME_BYTES // 4)
BODY = zlib.compress(PIXELS, 1)


def frame(sequence: int, body: bytes = BODY) -> bytes:
    return FRAME.pack(b"BFR1", sequence, len(body)) + body


def event(code: int, value: int, event_type: int = EV_ABS) -> bytes:
    return EVENT.pack(1, 0, event_type, code, value)


SYNC = event(SYN_REPORT, 0, EV_SYN)
LIFT = event(TRACKING, -1) + SYNC


def contact(horizontal: int, vertical: int) -> bytes:
    return event(TRACKING, 22) + event(MT_X, horizontal) + event(MT_Y, vertical) + SYNC


def record(host: socket.socket) -> tuple[bytes, int, int, int, int]:
    data = host.recv(INPUT.size, socket.MSG_WAITALL)
    magic, sequence, kind, horizontal, vertical = INPUT.unpack(data)
    return magic, sequence, kind, horizontal, vertical


@contextmanager
def paired() -> Iterator[tuple[socket.socket, socket.socket]]:
    host, panel = socket.socketpair()
    with host, panel:
        host.settimeout(8)
        yield host, panel


def test_real_cli_atomic_preview_ack_and_local_exit(tmp_path: Path) -> None:
    target = tmp_path / "frame.raw"
    incoming, events = os.pipe()
    with paired() as (host, panel), os.fdopen(events, "wb", buffering=0) as touch:
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "brilliant_kiosk_client",
                "--fd",
                str(panel.fileno()),
                "--events-fd",
                str(incoming),
                "--preview",
                str(target),
            ],
            pass_fds=(panel.fileno(), incoming),
            stderr=subprocess.PIPE,
        )
        os.close(incoming)
        panel.close()
        try:
            packet = frame(41)
            for start in range(0, len(packet), 43):
                host.sendall(packet[start : start + 43])
            assert record(host) == (b"BIN1", 41, ACK, 0, 0)
            assert target.read_bytes() == PIXELS
            assert stat.S_IMODE(target.stat().st_mode) == 0o600
            first = target.stat().st_ino
            touch.write(contact(719, 1279))
            assert record(host) == (b"BIN1", 41, DOWN, 359, 639)
            host.sendall(frame(42))
            assert record(host) == (b"BIN1", 42, ACK, 0, 0)
            assert target.stat().st_ino != first
            touch.write(event(MT_Y, 101) + SYNC + LIFT)
            assert record(host) == (b"BIN1", 42, MOVE, 359, 50)
            assert record(host) == (b"BIN1", 42, UP, 359, 50)
            host.sendall(frame(43)[:7])
            touch.write(contact(47, 47))
            assert record(host) == (b"BIN1", 42, RETURN, 0, 0)
            assert proc.wait(timeout=5) == 0
            assert not target.exists()
        finally:
            if proc.poll() is None:
                proc.kill()
            proc.communicate(timeout=5)


def test_file_backed_blit_covers_exactly_one_page(tmp_path: Path) -> None:
    with (tmp_path / "mock_fb").open("w+b") as output:
        output.truncate(FRAME_BYTES * 3)
        with mmap.mmap(output.fileno(), 0) as surface, memoryview(surface) as target:
            blit(PIXELS, target, page=1)
            assert not surface[:FRAME_BYTES].strip(b"\0")
            assert surface[FRAME_BYTES : FRAME_BYTES * 2] == PIXELS
            assert not surface[2 * FRAME_BYTES :].strip(b"\0")
            with pytest.raises(ClientError):
                blit(PIXELS, target, page=3)
            with pytest.raises(ClientError):
                blit(PIXELS[:-1], target)


@pytest.mark.parametrize(
    "magic,seq,length",
    [
        (b"BFR0", 3, 1),
        (b"BFR1", 0, 1),
        (b"BFR1", 2, 1),
        (b"BFR1", 3, 0),
        (b"BFR1", 3, MAX_COMPRESSED + 1),
    ],
)
def test_header_rejected_before_body(magic: bytes, seq: int, length: int) -> None:
    with pytest.raises(ClientError):
        FrameReader().feed(FRAME.pack(magic, seq, length), 2)


@pytest.mark.parametrize(
    "body",
    [
        b"bad",
        BODY[:-1],
        BODY + BODY,
        zlib.compress(PIXELS + b"x"),
        zlib.compress(PIXELS[:-1]),
        zlib.compress(PIXELS[:-1] + b"\x00"),
    ],
    ids=["garbage", "truncated", "concatenated", "oversized", "short", "transparent"],
)
def test_bad_body_never_acked_or_displayed(tmp_path: Path, body: bytes) -> None:
    preview = Preview(tmp_path / "raw")
    with paired() as (host, panel), ThreadPoolExecutor() as pool:
        running = pool.submit(client.run, panel, preview)
        host.sendall(frame(1))
        assert record(host)[2] == ACK
        host.sendall(frame(2, body))
        with pytest.raises(ClientError):
            running.result(timeout=5)
        assert not preview.path.exists()
        panel.close()
        assert host.recv(17) == b""


def test_stale_partial_frame_clears_then_new_session_recovers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(client, "STALE_SECONDS", 1.5)
    preview = Preview(tmp_path / "raw")
    for stale in (True, False):
        with paired() as (host, panel), ThreadPoolExecutor() as pool:
            running = pool.submit(client.run, panel, preview)
            host.sendall(frame(1))
            assert record(host)[2] == ACK
            if stale:
                host.sendall(frame(2)[:-1])
                with pytest.raises(ClientError, match="frame_stale"):
                    running.result(timeout=5)
                assert not preview.path.exists()
            else:
                host.shutdown(socket.SHUT_WR)
                assert running.result(timeout=5) == "eof"
                assert preview.path.read_bytes() == PIXELS


def test_draw_error_has_no_ack_and_releases_display(tmp_path: Path) -> None:
    class Failed(Preview):
        def draw(self, pixels: bytes) -> None:
            super().draw(pixels)
            raise OSError

    preview = Failed(tmp_path / "raw")
    with paired() as (host, panel):
        host.sendall(frame(1))
        with pytest.raises(OSError):
            client.run(panel, preview)
        assert not preview.path.exists()
        panel.close()
        assert host.recv(17) == b""


def test_preview_rejects_wrong_destination_and_transport(tmp_path: Path) -> None:
    file = tmp_path / "existing"
    file.write_bytes(b"keep")
    link = tmp_path / "alias"
    link.symlink_to(file)
    for path in (file, link, tmp_path, Path("/dev/fb0")):
        with pytest.raises(ClientError):
            Preview(path)
    assert file.read_bytes() == b"keep"
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as wrong:
        with pytest.raises(ClientError):
            client.run(wrong, Preview(tmp_path / "frame"))


def test_abs_mode_ignores_mt_duplicates_and_handles_split_events() -> None:
    touch = Touch("abs")
    sample = event(ABS_X, 101) + event(ABS_Y, 1279) + event(BTN_TOUCH, 1, EV_KEY)
    assert touch.feed(sample[:5], 0, True) == []
    assert touch.feed(sample[5:] + contact(9, 9), 0, True) == [(DOWN, 50, 639)]
    assert touch.feed(event(BTN_TOUCH, 0, EV_KEY) + SYNC, 0, True) == [(UP, 50, 639)]


def test_mt_suppresses_entire_local_gesture_and_cancels_ambiguous_contacts() -> None:
    touch = Touch()
    assert not touch.feed(contact(47, 0), 10, False)
    assert touch.return_at == 12
    assert not touch.feed(event(MT_X, 48) + SYNC + LIFT, 11, True)
    assert touch.return_at is None
    assert touch.feed(contact(48, 47), 12, True) == [(DOWN, 24, 23)]
    assert touch.feed(event(SLOT, 1) + contact(123, 234), 13, True) == [(CANCEL, 0, 0)]
    assert not touch.feed(LIFT + event(SLOT, 0) + LIFT, 14, True)
    assert not touch.feed(contact(201, 401), 15, False)
    assert not touch.feed(LIFT, 16, True)


def test_lost_input_and_out_of_range_coordinates_fail_closed() -> None:
    with pytest.raises(ClientError):
        Touch().feed(event(SYN_DROPPED, 0, EV_SYN), 10, True)
    with pytest.raises(ClientError):
        Touch().feed(contact(720, 1279), 10, True)


def test_high_entropy_frame_and_mock_disconnect(tmp_path: Path) -> None:
    pixels = bytearray(os.urandom(FRAME_BYTES))
    pixels[3::4] = b"\xff" * (FRAME_BYTES // 4)
    packet = frame(2**63, zlib.compress(pixels, 1))
    assert 65536 < len(packet) < MAX_COMPRESSED
    with (tmp_path / "surface").open("w+b") as output:
        output.truncate(FRAME_BYTES * 3)
        with mmap.mmap(output.fileno(), 0) as surface, memoryview(surface) as target:
            display = MockFramebuffer(target)
            with paired() as (host, panel), ThreadPoolExecutor() as pool:
                running = pool.submit(client.run, panel, display)
                host.sendall(packet)
                assert record(host) == (b"BIN1", 2**63, ACK, 0, 0)
                assert surface[:FRAME_BYTES] == pixels
                host.shutdown(socket.SHUT_WR)
                assert running.result(timeout=5) == "eof"
                assert surface[:FRAME_BYTES] == b"\0\0\0\xff" * (FRAME_BYTES // 4)


def test_complete_half_closed_frame_still_acked(tmp_path: Path) -> None:
    with paired() as (host, panel):
        host.sendall(frame(1))
        host.shutdown(socket.SHUT_WR)
        assert client.run(panel, Preview(tmp_path / "raw")) == "eof"
        assert record(host) == (b"BIN1", 1, ACK, 0, 0)


def test_input_flood_does_not_build_an_unbounded_queue(tmp_path: Path) -> None:
    incoming, events = os.pipe()
    with paired() as (host, panel), os.fdopen(incoming, "rb"), os.fdopen(events, "wb", 0) as tap:
        preview = Preview(tmp_path / "raw")
        with ThreadPoolExecutor() as pool:
            running = pool.submit(client.run, panel, preview, events_fd=incoming)
            host.sendall(frame(1))
            assert record(host)[2] == ACK
            changes = b"".join(event(MT_X, position) + SYNC for position in range(100, 300, 2))
            tap.write(contact(80, 90) + changes)
            with pytest.raises(ClientError, match="input_backpressure"):
                running.result(timeout=5)
            assert not preview.path.exists()


def test_touch_moving_into_reserved_area_cancels_remote_drag() -> None:
    touch = Touch()
    assert touch.feed(contact(50, 4), 1, True) == [(DOWN, 25, 2)]
    assert touch.feed(event(MT_X, 45) + SYNC, 2, True) == [(CANCEL, 0, 0)]
    assert touch.return_at is None
    assert touch.feed(LIFT, 3, True) == []


def test_mt_slot_reuse_keeps_axes_the_kernel_does_not_repeat() -> None:
    # Linux filters unchanged ABS_MT values per slot, even across tracking IDs.
    touch = Touch()
    assert touch.feed(contact(200, 300), 1, True) == [(DOWN, 100, 150)]
    assert touch.feed(LIFT, 2, True) == [(UP, 100, 150)]
    assert touch.feed(event(TRACKING, 23) + event(MT_Y, 500) + SYNC, 3, True) == [(DOWN, 100, 250)]
    assert touch.feed(LIFT, 4, True) == [(UP, 100, 250)]
    assert touch.feed(event(TRACKING, 24) + SYNC, 5, True) == [(DOWN, 100, 250)]
    assert touch.feed(LIFT, 6, True) == [(UP, 100, 250)]
    assert not touch.feed(contact(10, 10) + LIFT, 7, False)
    assert not touch.feed(event(TRACKING, 25) + SYNC, 8, False)
    assert touch.return_at == 10
