"""Exercise the sealed worker's Office path with real, anonymous, synthetic descriptors."""

from __future__ import annotations

import fcntl
import io
import json
import os
import select
import shutil
import socket
import zipfile
import zlib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from pathlib import Path

import pytest

from brilliant_kiosk_client import ACK, DOWN, FRAME, FRAME_BYTES, INPUT, RETURN, UP, FrameReader
from brilliant_kiosk_client.touch import EVENT, MT_X, MT_Y, TRACKING
from brilliant_kiosk_recovery import helper, launcher_supervision, office_display
from brilliant_kiosk_recovery.helper import KioskError, Release, StockImage
from brilliant_kiosk_recovery.launcher import worker_service
from brilliant_kiosk_recovery.launcher_build import build
from brilliant_kiosk_recovery.office_display import Binding, Handles, Office
from tests.test_kiosk_helper import BASELINE, FIRST, RELEASES, SECOND
from tests.test_kiosk_launcher import EXAMPLE, Supervision

_ADD_SEALS = 1033
_PIXELS = b"\x11\x22\x33\xff" * (FRAME_BYTES // 4)
_COMPRESSED = zlib.compress(_PIXELS, 1)
_STOCK = b"\x88\x77\x66\xff" * (FRAME_BYTES // 4)


@dataclass(frozen=True)
class Stream:
    binding: Binding
    channel: socket.socket
    valid: Callable[[], bool]
    start: Callable[[], None]


class Lab:
    """Act as the independent descriptor provider and the already authorized remote peer."""

    ready_for_stream = True
    live = True
    frames = True
    exclusive_grant = True
    started = False
    released = False
    sequence = 0
    tamper = ""
    next_frame = 0.0

    def __init__(self, sim: Supervision, abi: bytes = EXAMPLE) -> None:
        self.sim = sim
        self.surface = os.memfd_create("synthetic-display", os.MFD_ALLOW_SEALING)
        os.ftruncate(self.surface, FRAME_BYTES * 3)
        os.pwrite(self.surface, _STOCK, 0)
        self.touch, self.events = os.pipe()
        self.host, self.receiver = socket.socketpair()
        self.host.settimeout(1)
        self.sim.rescue.tick()
        self.service = worker_service(
            sim.guard, sim.rig.root, sim.runtime, Office("pin", "/dashboard/office", abi, self)
        )
        assert not self.service.helper.releases
        self.service.helper.releases = RELEASES.copy()
        self.restore = sim.rig.panel.restore

    def close(self) -> None:
        if self.service.helper.display is not None:
            self.service.helper.display.close()
        self.host.close()
        self.receiver.close()
        for fd in (self.surface, self.touch, self.events):
            os.close(fd)

    def ready(self, binding: Binding) -> bool:
        self.approved = binding
        return self.ready_for_stream

    def acquire(self, binding: Binding) -> Handles:
        assert not self.sim.rig.panel.stock.active
        assert self.sim.rig.panel.routes == "none"
        assert self.sim.worker.read().phase == "starting"
        assert self.sim.rescue.token and self.approved == binding
        if self.tamper == "geometry":
            os.ftruncate(self.surface, FRAME_BYTES)
        if self.tamper != "unsealed":
            fcntl.fcntl(self.surface, _ADD_SEALS, 7)
        if self.tamper in Binding.__dataclass_fields__:
            binding = (
                replace(binding, generation=2)
                if self.tamper == "generation"
                else Binding(**(vars(binding) | {self.tamper: "different"}))
            )
        self.consumer = self.receiver.dup()
        self.receiver.close()
        stream = Stream(binding, self.consumer, lambda: self.live, self.start)
        self.owned = (
            os.dup(self.surface),
            os.dup(self.events if self.tamper == "pipe" else self.touch),
        )
        return Handles(*self.owned, stream)

    @contextmanager
    def exclusive(self, binding: Binding) -> Iterator[bool]:
        yield self.exclusive_grant and self.approved == binding

    def release(self, binding: Binding) -> None:
        assert binding == self.approved and self.consumer.fileno() == -1
        for fd in self.owned:
            with pytest.raises(OSError):
                os.fstat(fd)
        self.released = True

    def stock_restore(self, stock: StockImage) -> None:
        assert self.released
        self.restore(stock)
        os.pwrite(self.surface, _STOCK, 0)

    def start(self) -> None:
        assert not self.started
        self.started = True
        if self.frames:
            self.send_frame()

    def send_frame(self) -> None:
        self.sequence += 1
        self.host.sendall(FRAME.pack(b"BFR1", self.sequence, len(_COMPRESSED)) + _COMPRESSED)

    def record(self) -> tuple[int, int, int, int]:
        magic, seq, kind, horizontal, vertical = INPUT.unpack(self.host.recv(INPUT.size))
        assert magic == b"BIN1"
        return seq, kind, horizontal, vertical

    def select(
        self, readers: list[int], writes: list[int], errors: list[int], timeout: float
    ) -> tuple[list[int], list[int], list[int]]:
        available = select.select(readers, writes, errors, 0)
        if not available[0]:
            self.sim.sleep(timeout)
            if self.frames and self.sim.now >= self.next_frame:
                assert self.record() == (self.sequence, ACK, 0, 0)
                assert os.pread(self.surface, FRAME_BYTES, 0) == _PIXELS
                self.next_frame = self.sim.now + 2.0
                self.send_frame()
        return available

    def install(self) -> dict[str, object]:
        self.next_frame = self.sim.now + 2.0
        request = self.sim.rig.request("install", FIRST)
        transaction = str(request["transaction_id"])
        self.service.command("prepare", transaction)
        job = self.service.jobs / transaction
        (job / "request").write_text(json.dumps(request))
        shutil.copytree(self.sim.rig.tree, job / "tree")
        self.service.command("submit", transaction)
        self.service.tick()
        self.frames = False
        return self.service.command("result", transaction)

    def active(self) -> None:
        assert self.install()["owner"] == "brilliant-mqtt"
        assert self.sequence >= 30 and self.sim.rig.panel.routes == "kiosk"
        self.service.idle()
        assert self.record() == (self.sequence, ACK, 0, 0)
        assert os.pread(self.surface, FRAME_BYTES, 0) == _PIXELS
        assert not any(os.pread(self.surface, 4096, FRAME_BYTES))

    def assert_recovered(self) -> None:
        assert self.released and not self.sim.rig.panel.running
        assert self.sim.rig.panel.stock == BASELINE and self.sim.rig.panel.routes == "stock"
        assert self.sim.rig.panel.events.count("restore") == 1
        assert self.sim.worker.read().phase == "stock"
        assert os.pread(self.surface, FRAME_BYTES, 0) == _STOCK


@pytest.fixture
def lab(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[Lab]:
    simulation = Supervision(tmp_path)
    for module in (helper, launcher_supervision, office_display):
        monkeypatch.setattr(module, "time", simulation)
    instance = Lab(simulation)
    monkeypatch.setattr(office_display, "select", instance)
    monkeypatch.setattr(simulation.rig.panel, "restore", instance.stock_restore)
    try:
        yield instance
    finally:
        instance.close()


def _event(code: int, value: int) -> bytes:
    return EVENT.pack(0, 0, int(code != 0) * 3, code, value)


def _touch(horizontal: int, vertical: int) -> bytes:
    return _event(TRACKING, 42) + _event(MT_X, horizontal) + _event(MT_Y, vertical) + _event(0, 0)


def test_actual_display_and_touch_handoff_then_reserved_local_exit(lab: Lab) -> None:
    lab.active()
    os.write(lab.events, _touch(719, 1279) + _event(TRACKING, -1) + _event(0, 0))
    lab.service.idle()
    assert lab.record() == (lab.sequence, DOWN, 359, 639)
    assert lab.record() == (lab.sequence, UP, 359, 639)
    lab.send_frame()
    os.write(lab.events, _touch(47, 47))
    for _ in range(3):
        lab.service.idle()
        lab.service.tick()
    assert lab.record() == (lab.sequence, ACK, 0, 0)
    assert lab.record() == (lab.sequence, RETURN, 0, 0)
    lab.assert_recovered()


@pytest.mark.parametrize("tamper", [*Binding.__dataclass_fields__, "geometry", "unsealed", "pipe"])
def test_bad_stream_binding_or_descriptor_never_starts(lab: Lab, tamper: str) -> None:
    lab.tamper = tamper
    assert lab.install()["recovered"] is True
    assert not lab.started
    lab.assert_recovered()


@pytest.mark.parametrize("reason", ["offline", "broker", "abi"])
def test_bad_preflight_never_stops_stock(lab: Lab, reason: str) -> None:
    if reason == "offline":
        lab.ready_for_stream = False
    elif reason == "broker":
        lab.sim.rig.panel.broker = False
    else:
        display = lab.service.helper.display
        assert isinstance(display, office_display.OfficeDisplay)
        display.office = replace(display.office, abi=EXAMPLE.replace(b"2880", b"720"))
    assert "failed" in lab.install()
    assert not lab.started and "stop_stock" not in lab.sim.rig.panel.events
    assert lab.sim.rig.panel.stock == BASELINE


def test_startup_timeout(lab: Lab) -> None:
    lab.frames = False
    assert lab.install()["recovered"] is True
    lab.assert_recovered()


@pytest.mark.parametrize("cause", ["stale", "eof", "malformed", "lease", "revoke", "broker"])
def test_active_failure_hands_back_once_without_retry(lab: Lab, cause: str) -> None:
    lab.active()
    if cause == "eof":
        lab.host.close()
    elif cause == "malformed":
        lab.host.sendall(FRAME.pack(b"BFR1", lab.sequence, 10))
    elif cause == "lease":
        lab.exclusive_grant = False
    elif cause == "revoke":
        lab.live = False
    elif cause == "broker":
        lab.sim.rig.panel.broker = False
    else:
        lab.host.sendall(FRAME.pack(b"BFR1", lab.sequence + 1, 100) + b"abc")
    for _ in range(6):
        lab.service.tick()
        if not lab.released:
            lab.service.idle()
    lab.assert_recovered()
    assert lab.sim.rig.panel.events.count("start") == 1


def test_worker_crash_rescue_owns_exact_handback(lab: Lab) -> None:
    lab.active()
    display = lab.service.helper.display
    assert display is not None
    display.close()
    lab.sim.guard.alive = False
    assert not lab.sim.rescue.tick()
    assert lab.sim.guard.events == ["deny", "stop", "verify", "verify"]
    lab.assert_recovered()


def test_revoke_after_decode_fences_last_writer(lab: Lab, monkeypatch: pytest.MonkeyPatch) -> None:
    original = FrameReader.feed

    def invalidate(reader: FrameReader, data: bytes, sequence: int) -> bytes | None:
        pixels = original(reader, data, sequence)
        if pixels:
            lab.live = False
        return pixels

    monkeypatch.setattr(FrameReader, "feed", invalidate)
    writes = []
    original_write = os.pwrite

    def audited(fd: int, data: bytes, offset: int) -> int:
        writes.append(fd)
        return original_write(fd, data, offset)

    monkeypatch.setattr(os, "pwrite", audited)
    assert lab.install()["recovered"] is True
    assert writes == [lab.surface]
    lab.assert_recovered()


def test_mismatched_stock_image_remains_in_repair(lab: Lab) -> None:
    lab.frames = False
    lab.sim.rig.panel.corrupt_restore = True
    assert "failed" in lab.install()
    assert lab.released and lab.service.command("probe")["owner"] == "repair_required"
    assert lab.sim.worker.read().baseline == BASELINE
    assert lab.sim.rig.panel.routes == "none"


def test_unverified_release_leaves_repair_before_stock_restart(
    lab: Lab, monkeypatch: pytest.MonkeyPatch
) -> None:
    lab.active()

    def uncertain(binding: Binding) -> None:
        raise OSError

    monkeypatch.setattr(lab, "release", uncertain)
    lab.live = False
    with pytest.raises(KioskError, match="recovery_required"):
        lab.service.idle()
    assert lab.sim.worker.read().phase == "recovery_required"
    assert not lab.sim.rig.panel.running and "restore" not in lab.sim.rig.panel.events
    assert lab.consumer.fileno() == -1
    lab.service.helper.display = None


def test_only_helper_seal_contains_display_and_bounded_decoders() -> None:
    for role in ("helper", "rescue"):
        with zipfile.ZipFile(io.BytesIO(build(role))) as archive:
            assert ("brilliant_kiosk_recovery/office_display.py" in archive.namelist()) == (
                role == "helper"
            )
            assert ("brilliant_kiosk_client/touch.py" in archive.namelist()) == (role == "helper")
            assert "brilliant_kiosk_client/__main__.py" not in archive.namelist()


@pytest.mark.parametrize("staging", [3.95, 4.05])
def test_failed_update_staging_keeps_committed_display(
    lab: Lab, monkeypatch: pytest.MonkeyPatch, staging: float
) -> None:
    """Staging yields before the stream or the renderer's acknowledgement window ends."""
    lab.active()
    lab.frames = True
    lab.next_frame = lab.sim.now + 2.0
    lab.send_frame()
    acknowledged: list[float] = []
    send = office_display.OfficeDisplay._send

    def audited(display: office_display.OfficeDisplay, kind: int, *point: int) -> None:
        send(display, kind, *point)
        if kind == ACK:
            acknowledged.append(lab.sim.now)

    monkeypatch.setattr(office_display.OfficeDisplay, "_send", audited)
    lab.service.tick()
    lab.service.idle()
    armed: list[float] = []
    lab.service.helper.arm_timer = armed.append

    def slow_self_test(release: Release) -> bool:
        if staging >= armed[-1]:
            lab.sim.sleep(armed[-1] + 0.05)  # SIGALRM delivery is never instantaneous
            raise TimeoutError
        lab.sim.sleep(staging)
        return False

    monkeypatch.setattr(lab.sim.rig.panel, "self_test", slow_self_test)
    request = lab.sim.rig.request("update", SECOND)
    transaction = str(request["transaction_id"])
    lab.service.command("prepare", transaction)
    job = lab.service.jobs / transaction
    (job / "request").write_text(json.dumps(request))
    shutil.copytree(lab.sim.rig.tree, job / "tree")
    lab.service.command("submit", transaction)
    lab.service.tick()
    assert lab.service.command("result", transaction) == {"failed": transaction}
    assert lab.sim.now - acknowledged[-1] < 4.0 and not lab.released
    for _ in range(3):
        lab.service.idle()
        lab.service.tick()
    record = lab.sim.worker.read()
    assert record.phase == "active" and record.current == FIRST.manifest_sha256
    assert not lab.released and lab.sim.rig.panel.events.count("start") == 1
