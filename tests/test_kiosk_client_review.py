"""Review probes (#237): zlib, BGRA, no listener, stale exit and local return.

Synthetic streams only: no device, touchscreen, framebuffer or network.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from brilliant_kiosk_client import (
    ACK,
    CANCEL,
    DOWN,
    FRAME_BYTES,
    RETURN,
    ClientError,
    FrameReader,
    Preview,
    client,
)
from brilliant_kiosk_client.touch import MT_X, MT_Y, TRACKING
from tests.test_kiosk_client import PIXELS, SYNC, event, frame, paired, record


# --- zlib -------------------------------------------------------------------------
@pytest.mark.parametrize("wbits", [-15, 31], ids=["raw-deflate", "gzip"])
def test_non_zlib_containers_rejected(wbits: int) -> None:
    enc = zlib.compressobj(1, zlib.DEFLATED, wbits)
    body = enc.compress(PIXELS) + enc.flush()
    reader = FrameReader()
    reader.feed(frame(1, body)[:16], 0)
    with pytest.raises(ClientError):
        data = frame(1, body)[16:]
        for i in range(0, len(data), 65536):
            reader.feed(data[i : i + 65536], 0)


def test_bomb_is_bounded() -> None:
    bomb = zlib.compress(b"\0" * (FRAME_BYTES * 50), 9)
    reader = FrameReader()
    packet = frame(1, bomb)
    reader.feed(packet[:16], 0)
    data = packet[16:]
    with pytest.raises(ClientError, match="invalid_pixels"):
        for i in range(0, len(data), 65536):
            reader.feed(data[i : i + 65536], 0)


# --- BGRA -------------------------------------------------------------------------
def test_bgra_byte_order_and_row_layout_preserved(tmp_path: Path) -> None:
    rows = bytearray()
    for y in range(1280):
        rows += bytes((y & 0xFF, (y >> 8) & 0xFF, 0x7F, 0xFF)) * 720
    preview = Preview(tmp_path / "raw")
    with paired() as (host, panel), ThreadPoolExecutor() as pool:
        running = pool.submit(client.run, panel, preview)
        host.sendall(frame(1, zlib.compress(bytes(rows), 1)))
        assert record(host)[2] == ACK
        data = preview.path.read_bytes()
        assert (
            data[:4] == b"\x00\x00\x7f\xff"
            and data[1279 * 2880 : 1279 * 2880 + 4] == b"\xff\x04\x7f\xff"
        )
        host.shutdown(socket.SHUT_WR)
        assert running.result(timeout=5) == "eof"


# --- no listener --------------------------------------------------------------------
def test_unconnected_or_listening_socket_rejected(tmp_path: Path) -> None:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as unbound:
        with pytest.raises(OSError):
            client.run(unbound, Preview(tmp_path / "a"))
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(tmp_path / "sock"))
        listener.listen()
        with pytest.raises(OSError):
            client.run(listener, Preview(tmp_path / "b"))
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as inet:
        with pytest.raises(ClientError):
            client.run(inet, Preview(tmp_path / "c"))


def test_cli_listener_fd_fails_fast_without_preview(tmp_path: Path) -> None:
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
        listener.bind(str(tmp_path / "sock"))
        listener.listen()
        started = time.monotonic()
        proc = subprocess.run(
            [
                sys.executable,
                "-m",
                "brilliant_kiosk_client",
                "--fd",
                str(listener.fileno()),
                "--preview",
                str(tmp_path / "out"),
            ],
            pass_fds=(listener.fileno(),),
            capture_output=True,
            timeout=10,
        )
        assert proc.returncode == 1 and proc.stderr.strip() == b"preview_failed"
        assert time.monotonic() - started < 10
        assert not (tmp_path / "out").exists()


def test_client_source_never_listens_or_connects() -> None:
    import brilliant_kiosk_client as pkg

    root = Path(pkg.__file__).parent
    text = "".join(p.read_text() for p in root.glob("*.py"))
    for word in (".listen(", ".bind(", ".connect(", ".accept(", "AF_INET", "/dev/input", "/dev/fb"):
        assert word not in text


# --- stale exit ---------------------------------------------------------------------
def test_no_first_frame_goes_stale(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client, "STALE_SECONDS", 0.5)
    with paired() as (host, panel):
        started = time.monotonic()
        with pytest.raises(ClientError, match="frame_stale"):
            client.run(panel, Preview(tmp_path / "raw"))
        assert time.monotonic() - started < 2


def test_trickled_bytes_do_not_extend_stale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(client, "STALE_SECONDS", 0.6)
    preview = Preview(tmp_path / "raw")
    with paired() as (host, panel), ThreadPoolExecutor() as pool:
        running = pool.submit(client.run, panel, preview)
        host.sendall(frame(1))
        assert record(host)[2] == ACK
        packet = frame(2)
        for i in range(6):
            host.sendall(packet[i : i + 1])
            time.sleep(0.2)
        with pytest.raises(ClientError, match="frame_stale"):
            running.result(timeout=5)
        assert not preview.path.exists()


def test_held_contact_cancelled_on_stale(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client, "STALE_SECONDS", 0.8)
    incoming, events = os.pipe()
    with paired() as (host, panel), os.fdopen(incoming, "rb"), os.fdopen(events, "wb", 0) as tap:
        with ThreadPoolExecutor() as pool:
            running = pool.submit(client.run, panel, Preview(tmp_path / "raw"), events_fd=incoming)
            host.sendall(frame(1))
            assert record(host)[2] == ACK
            tap.write(event(TRACKING, 1) + event(MT_X, 200) + event(MT_Y, 300) + SYNC)
            assert record(host)[2] == DOWN
            with pytest.raises(ClientError, match="frame_stale"):
                running.result(timeout=5)
            assert record(host) == (b"BIN1", 1, CANCEL, 0, 0)


# --- local return -------------------------------------------------------------------
def test_local_return_without_any_frame(tmp_path: Path) -> None:
    incoming, events = os.pipe()
    with paired() as (host, panel), os.fdopen(incoming, "rb"), os.fdopen(events, "wb", 0) as tap:
        with ThreadPoolExecutor() as pool:
            running = pool.submit(client.run, panel, Preview(tmp_path / "raw"), events_fd=incoming)
            tap.write(event(TRACKING, 1) + event(MT_X, 5) + event(MT_Y, 5) + SYNC)
            assert running.result(timeout=5) == "local_return"
            host.setblocking(False)
            with pytest.raises(BlockingIOError):
                host.recv(21)


def test_local_return_while_renderer_silent_and_frame_partial(tmp_path: Path) -> None:
    incoming, events = os.pipe()
    preview = Preview(tmp_path / "raw")
    with paired() as (host, panel), os.fdopen(incoming, "rb"), os.fdopen(events, "wb", 0) as tap:
        with ThreadPoolExecutor() as pool:
            running = pool.submit(client.run, panel, preview, events_fd=incoming)
            host.sendall(frame(1))
            assert record(host)[2] == ACK
            host.sendall(frame(2)[:100])
            tap.write(event(TRACKING, 1) + event(MT_X, 5) + event(MT_Y, 5) + SYNC)
            assert running.result(timeout=5) == "local_return"
            assert record(host) == (b"BIN1", 1, RETURN, 0, 0)
            assert not preview.path.exists()
