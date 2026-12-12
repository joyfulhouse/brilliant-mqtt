"""Detached kiosk mailbox for the independent recovery service, outside the bridge tree."""

from __future__ import annotations

import fcntl
import json
import shutil
import signal
import time
from pathlib import Path
from types import FrameType
from uuid import UUID

from .helper import MONITOR_SECONDS, KioskHelper, durable_write, require


def _expired(signum: int, frame: FrameType | None) -> None:
    raise TimeoutError("kiosk_worker_deadline")


def _arm(seconds: float) -> None:
    signal.setitimer(signal.ITIMER_REAL, seconds)


class KioskService:
    """The reviewed launcher supplies the private root and firmware-specific helper."""

    def __init__(self, root: Path, helper: KioskHelper) -> None:
        self.root = root
        self.helper = helper
        self.jobs = root / "jobs"
        self.jobs.mkdir(mode=0o700, exist_ok=True)
        require(not self.jobs.is_symlink() and not self.jobs.stat().st_mode & 0o077)

    def command(self, operation: str, transaction: str = "") -> dict[str, object]:
        """SSH entry point. The submitter cannot execute or cancel a mutation."""
        if operation == "probe":
            return self.helper.probe()
        require(str(UUID(transaction)) == transaction)
        job = self.jobs / transaction
        if operation == "prepare":
            job.mkdir(mode=0o700)
            return {"prepared": transaction}
        require(job.is_dir() and not job.is_symlink())
        if operation == "submit":
            require((job / "request").stat().st_size <= 4096)
            with (self.root / "submit.lock").open("ab") as guard:
                fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
                pending = self.root / "pending"
                require(not pending.exists() and not (job / "result").exists())
                durable_write(pending, transaction.encode())
            return {"submitted": transaction}
        require(operation == "result")
        try:
            data: dict[str, object] = json.loads((job / "result").read_bytes())
        except FileNotFoundError:
            return {"pending": transaction}
        return data

    def tick(self, *, startup: bool = False) -> None:
        """Never restart a queued takeover after a worker crash or power loss."""
        self.helper.monitor(interrupted=startup)
        pending = self.root / "pending"
        if not pending.exists():
            return
        transaction = pending.read_text()
        require(str(UUID(transaction)) == transaction)
        job = self.jobs / transaction
        try:
            require(not startup and not (job / "result").exists())
            request = json.loads((job / "request").read_bytes())
            require(request["transaction_id"] == transaction)
            tree = job / "tree"
            result = self.helper.apply(request, tree if tree.exists() else None)
        except Exception:
            result = {"failed": transaction}
        if self.helper.arm_timer is not None:
            self.helper.arm_timer(MONITOR_SECONDS)
        if not (job / "result").exists():
            durable_write(job / "result", json.dumps(result).encode())
        pending.unlink()
        if (job / "tree").is_dir():
            shutil.rmtree(job / "tree")
        (job / "request").unlink(missing_ok=True)
        # A job may spend its whole staging budget while a kiosk lease is live.
        # Sample again now, not after the loop sleep, or the lease gap expires.
        self.helper.monitor()

    def idle(self) -> None:
        """Pump only committed sessions, in the worker's exclusive writer loop."""
        display = self.helper.display
        if display is None or not display.active:
            time.sleep(1)
            return
        try:
            record = self.helper.read()
            require(bool(record.active))
            display.check(record)
            display.pump(1, committed=True)
        except Exception:
            try:
                self.helper.monitor(interrupted=True)
            finally:
                if display.active:
                    display.close()

    def serve(self) -> None:
        """One supervised worker per panel; SSH and HA are not lifetime dependencies."""
        with (self.root / "owner.lock").open("ab") as owner:
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            previous = signal.signal(signal.SIGALRM, _expired)
            self.helper.arm_timer = _arm
            startup = True
            try:
                while True:
                    _arm(MONITOR_SECONDS)
                    self.tick(startup=startup)
                    display = self.helper.display
                    _arm(MONITOR_SECONDS if display is not None and display.active else 0)
                    startup = False
                    self.idle()
            finally:
                _arm(0)
                self.helper.arm_timer = None
                signal.signal(signal.SIGALRM, previous)
                if self.helper.display is not None:
                    self.helper.display.close()

    def dispatch(self, args: list[str]) -> None:
        """Entry point for a reviewed profile launcher with a fixed private root."""
        if args == ["serve"]:
            self.serve()
            return
        require(args == ["probe"] or len(args) == 2 and args[0] in {"prepare", "submit", "result"})
        print(json.dumps(self.command(*args)))
