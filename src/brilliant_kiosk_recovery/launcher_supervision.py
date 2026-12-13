"""Independent recovery authority; no actual device or service controls are supplied."""

from __future__ import annotations

import fcntl
import json
import os
import signal
import stat
import time
from collections.abc import Iterator
from contextlib import contextmanager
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
from .rescue_proof import Receipt, StockObservation, binding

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
    def observe_stock(self) -> StockObservation:
        """Sample the stock service and offline controls independently of the worker."""
        ...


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
        token = self.epoch + binding(record)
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

    def __init__(
        self,
        root: Path,
        runtime: Path,
        guard: Guard,
        *,
        stock_transitions: frozenset[tuple[str, str, str]] = frozenset(),
    ) -> None:
        _private(root)
        _private(runtime)
        self.root = root
        self.runtime = runtime
        self.guard = guard
        self.helper = KioskHelper(root, guard.firmware, {}, stock_transitions=stock_transitions)
        self.epoch = uuid4().hex
        self.token = ""
        self.deadline = 0.0
        self.watching = False
        self.repair = root / "rescue-required"
        directory = root / "rescue-only"
        _private(directory)
        self.receipt = directory / "accepted-v1"

    def _verify_stock(self, record: Record, receipt: Receipt, *, handoff: bool = False) -> None:
        firmware = self.guard.firmware
        started = time.monotonic()
        live = firmware.identity()
        require(live == record.identity or (not handoff and record.identity == receipt.origin))
        require(type(record.generation) is int and record.generation >= receipt.generation)
        if record.generation == receipt.generation:
            require(Receipt.from_record(record) == receipt)
        require(firmware.drained())
        require(firmware.exclusive_manager())
        snapshot = firmware.snapshot()
        transition = live.firmware_profile != receipt.origin.firmware_profile
        if transition:
            require(not handoff and live.panel_id == receipt.origin.panel_id)
            key = (live.panel_id, receipt.origin.firmware_profile, live.firmware_profile)
            require(key in self.helper.stock_transitions)
            require(firmware.prove_stock_transition(receipt.origin, live, snapshot))
            if record.baseline is not None:
                require(record.retired_origin == receipt.origin and record.cleanup_pending is True)
                receipt.check_stock(receipt.origin, record.baseline)
        else:
            receipt.check_stock(live, snapshot)
            if record.baseline is not None:
                receipt.check_stock(record.identity, record.baseline)
                if live == record.identity:
                    require(record.baseline.state() == snapshot.state())
        observation = self.guard.observe_stock()
        require(firmware.stock_ready())
        require(firmware.core_ok(snapshot, offline=True))
        require(firmware.identity() == live and firmware.snapshot() == snapshot)
        require(self.helper.read() == record)
        observation.verify(live, snapshot, started, time.monotonic())
        if handoff:
            return
        require(Receipt.read(self.receipt) == receipt)
        if record.baseline is None:
            require(not record.current and not record.previous and not record.cleanup_pending)
            receipt.retire(self.receipt)
        elif not transition and record.identity == live:
            updated = Receipt.from_record(record)
            if receipt != updated:
                updated.write(self.receipt)

    def _observe(self, record: Record) -> None:
        require(self.guard.worker_alive())
        live = self.guard.firmware.identity()
        if record.phase == "restoring":
            # A handback after reboot or OTA still names the previous boot or firmware;
            # the lease binding, not the live identity, proves it is this worker's.
            require(live.panel_id == record.identity.panel_id)
        else:
            require(live == record.identity)
        token = self.epoch + binding(record)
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
                accepted = Receipt.read(self.receipt)
                candidate = Receipt.from_record(record)
                if accepted is not None:
                    require(record.generation > accepted.generation)
                    accepted.check_stock(live, record.baseline)
                if self.guard.firmware.drained():
                    self._verify_stock(record, candidate, handoff=True)
                else:
                    require(accepted is not None and accepted.origin == live)
                    require(self.guard.firmware.exclusive_manager())
                require(self.guard.firmware.prove_restore(record.baseline))
                candidate.write(self.receipt)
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
            accepted = Receipt.read(self.receipt)
            if accepted is None:
                raise KioskError("missing_rescue_receipt")
            accepted.check_interrupted(before)
            after = self.helper.recover_interrupted(before)
            require(after.phase == "stock" and not after.active)
            self._verify_stock(after, accepted)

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
                if not self.guard.firmware.stock_ready():
                    # Nothing is owned: a booting or self-restarting stock UI only
                    # withholds admission. It is not a rescue or a repair.
                    (self.runtime / "ready").unlink(missing_ok=True)
                    return True
                accepted = Receipt.read(self.receipt)
                if accepted is None and record.baseline is not None:
                    (self.runtime / "ready").unlink(missing_ok=True)
                    return True
                if accepted is not None and record.phase == "stock":
                    try:
                        self._verify_stock(record, accepted)
                    except Exception:
                        (self.runtime / "ready").unlink(missing_ok=True)
                        return True
                self.token = ""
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
                try:
                    durable_write(self.repair, b"operator_repair_required\n")
                finally:
                    self.guard.indicate_repair()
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
