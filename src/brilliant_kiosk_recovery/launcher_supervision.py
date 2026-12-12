"""Independent recovery authority; no actual device or service controls are supplied."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import signal
import stat
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from types import FrameType
from typing import Protocol
from uuid import uuid4

from .helper import (
    HANDBACK_SECONDS,
    HANDOFF_SECONDS,
    Firmware,
    KioskError,
    KioskHelper,
    Record,
    durable_write,
    require,
)

LEASE_SECONDS = 5.0
POLL_SECONDS = 0.25


def _expired(signum: int, frame: FrameType | None) -> None:
    raise TimeoutError("kiosk_rescue_deadline")


class Guard(Protocol):
    """Independently bound rescue controls, never implemented by a plugin."""

    firmware: Firmware

    def worker_alive(self) -> bool: ...
    def deny_devices(self) -> None: ...
    def stop_worker(self) -> None: ...
    def worker_quiescent(self) -> bool: ...
    def indicate_repair(self) -> None: ...


def _private(directory: Path) -> None:
    info = directory.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid())
    require(stat.S_IMODE(info.st_mode) == 0o700)


@contextmanager
def _lock(path: Path) -> Iterator[None]:
    descriptor = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(descriptor)
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1)
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(descriptor)


def _binding(record: Record) -> str:
    if record.baseline is None:
        raise KioskError("missing_rescue_baseline")
    require(bool(record.transaction_id) and record.generation > 0)
    payload = [
        asdict(record.identity),
        record.transaction_id,
        record.generation,
        asdict(record.baseline),
    ]
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def _publish(path: Path, token: str, deadline: float) -> None:
    durable_write(path, json.dumps([token, deadline], allow_nan=False).encode())


def _fresh(path: Path, lifetime: float) -> str:
    with path.open("rb") as source:
        data = source.read(257)
    require(len(data) <= 256)
    item = json.loads(data)
    require(type(item) is list and len(item) == 2)
    token, expiry = item
    require(type(token) is str and bool(token))
    now = time.monotonic()
    require(type(expiry) is float and now < expiry <= now + lifetime)
    return str(token)


class SupervisedHelper(KioskHelper):
    """Renew from the working loop, never a detached heartbeat thread."""

    def __init__(self, root: Path, runtime: Path, firmware: Firmware) -> None:
        _private(root)
        _private(runtime)
        super().__init__(root, firmware, {})
        self.runtime = runtime
        self.epoch = ""

    def check_admission(self) -> None:
        require(not (self.path.parent / "rescue-required").exists())
        live = _fresh(self.runtime / "ready", LEASE_SECONDS)
        require(not self.epoch or self.epoch == live)
        self.epoch = live

    def _renew(self, record: Record) -> str:
        self.check_admission()
        token = self.epoch + _binding(record)
        path = self.runtime / f"lease-{record.generation % 2}"
        _publish(path, token, time.monotonic() + LEASE_SECONDS)
        return token

    def save(self, record: Record) -> Record:
        if record.phase == "handoff":
            token = self._renew(record)
            (self.runtime / "ack").unlink(missing_ok=True)
        elif record.phase == "restoring":
            try:
                self._renew(record)
            except (OSError, KioskError, ValueError):
                pass
        saved = super().save(record)
        if record.phase == "handoff":
            until = time.monotonic() + 1.5
            while time.monotonic() < until:
                try:
                    if _fresh(self.runtime / "ack", LEASE_SECONDS) == token:
                        self.check_admission()
                        require(self.read() == saved)
                        return saved
                except FileNotFoundError:
                    pass
                time.sleep(0.05)
            raise KioskError("rescue_ack_missing")
        return saved

    def _check_health(self, record: Record) -> None:
        super()._check_health(record)
        self._renew(record)


class Rescue:
    """Run in a separate failure domain with a separate, pinned interpreter."""

    def __init__(self, root: Path, runtime: Path, guard: Guard) -> None:
        _private(root)
        _private(runtime)
        self.root = root
        self.runtime = runtime
        self.guard = guard
        self.helper = KioskHelper(root, guard.firmware, {})
        self.epoch = uuid4().hex
        self.token = ""
        self.deadline = 0.0
        self.watching = False
        self.repair = root / "rescue-required"

    def _observe(self, record: Record) -> None:
        require(self.guard.worker_alive())
        live = self.guard.firmware.identity()
        if record.phase == "restoring":
            # A handback after reboot or OTA still names the previous boot or firmware;
            # the lease binding, not the live identity, proves it is this worker's.
            require(live.panel_id == record.identity.panel_id)
        else:
            require(live == record.identity)
        token = self.epoch + _binding(record)
        lease = self.runtime / f"lease-{record.generation % 2}"
        require(_fresh(lease, LEASE_SECONDS) == token)
        now = time.monotonic()
        if token != self.token:
            require(record.phase in {"handoff", "restoring"})
            duration = HANDOFF_SECONDS if record.phase == "handoff" else HANDBACK_SECONDS
            self.deadline = now + duration
            self.token = token
            if record.phase == "handoff":
                assert record.baseline is not None
                require(self.guard.firmware.prove_restore(record.baseline))
                require(self.helper.read() == record)
                require(_fresh(lease, LEASE_SECONDS) == token)
                _publish(self.runtime / "ack", token, now + LEASE_SECONDS)
        require(time.monotonic() < self.deadline)
        require(self.deadline != float("inf") or record.phase == "active")
        if record.phase == "active":
            self.deadline = float("inf")

    def _takeover(self) -> None:
        self.guard.stop_worker()
        require(self.guard.worker_quiescent())
        with _lock(self.root / "owner.lock"):
            require(self.guard.worker_quiescent())
            before = self.helper.read()
            require(before.baseline is not None and before.phase != "recovery_required")
            self.helper.monitor(interrupted=True)
            after = self.helper.read()
            require(after.phase == "stock" and not after.active)
            require(self.guard.firmware.stock_ready())

    def tick(self) -> bool:
        """False ends this watch generation. A failure requires explicit operator repair."""
        require(not self.repair.exists())
        try:
            record = self.helper.read()
            if record.phase in {"stock", "cleanup"}:
                require(not self.token or self.helper.path.exists())
                if record.phase == "cleanup":
                    require(
                        record.cleanup_pending and record.removal_pending in {"remove", "purge"}
                    )
                require(self.guard.firmware.drained())
                self.token = ""
                if not self.guard.firmware.stock_ready():
                    # Nothing is owned: a booting or self-restarting stock UI only
                    # withholds admission. It is not a rescue or a repair.
                    (self.runtime / "ready").unlink(missing_ok=True)
                    return True
            else:
                self._observe(record)
            _publish(self.runtime / "ready", self.epoch, time.monotonic() + LEASE_SECONDS)
            return True
        except Exception:
            if self.watching:
                signal.alarm(HANDBACK_SECONDS)
            try:
                self.guard.deny_devices()
                (self.runtime / "ready").unlink(missing_ok=True)
                durable_write(self.repair, b"rescue_in_progress\n")
                self._takeover()
            except Exception:
                self.guard.indicate_repair()
                durable_write(self.repair, b"operator_repair_required\n")
                raise KioskError("rescue_failed") from None
            self.repair.unlink()
            return False

    def watch(self) -> None:
        with _lock(self.root / "rescue.lock"):
            previous = signal.signal(signal.SIGALRM, _expired)
            self.watching = True
            try:
                while True:
                    signal.setitimer(signal.ITIMER_REAL, LEASE_SECONDS)
                    if not self.tick():
                        return
                    signal.alarm(0)
                    time.sleep(POLL_SECONDS)
            finally:
                signal.alarm(0)
                self.watching = False
                signal.signal(signal.SIGALRM, previous)
