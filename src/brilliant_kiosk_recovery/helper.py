"""Local HA kiosk ownership transaction. Never execute the upstream installer."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import stat
import tempfile
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Protocol
from uuid import UUID

STOCK = frozenset({"disable", "recover", "remove", "purge"})
ACTIVATE = frozenset({"install", "enable", "update", "rollback"})
UNIT = "switch_ui_app.service"
MONITOR_SECONDS = 4
STAGING_SECONDS = 30
HANDOFF_SECONDS = 180
HANDBACK_SECONDS = 180


class KioskError(RuntimeError):
    """An operation could not prove a required invariant."""


def require(ok: bool) -> None:
    if ok is not True:
        raise KioskError("kiosk_evidence_missing")


def _remaining(deadline: float) -> float:
    seconds = deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError("kiosk_worker_deadline")
    return seconds


@dataclass(frozen=True)
class Identity:
    panel_id: str
    firmware_profile: str
    boot_id: str


@dataclass(frozen=True)
class Release:
    """Independent local review, never populated from the submitted tree."""

    manifest_sha256: str
    artifact_sha256: str
    version: str
    inventory: dict[str, tuple[int, str]]

    def verify(self, tree: Path) -> None:
        require(bool(self.inventory) and not tree.is_symlink() and tree.is_dir())
        expected = set(self.inventory)
        parents = {str(parent) for name in expected for parent in Path(name).parents}
        for item in tree.rglob("*"):
            name = item.relative_to(tree).as_posix()
            info = item.lstat()
            if stat.S_ISDIR(info.st_mode):
                require(name in parents)
                continue
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and name in expected)
            size, digest = self.inventory[name]
            require(info.st_size == size and not info.st_mode & 0o022)
            with item.open("rb") as stream:
                checksum = hashlib.sha256()
                while data := stream.read(65536):
                    checksum.update(data)
            require(checksum.hexdigest() == digest)
            expected.remove(name)
        require(not expected)


@dataclass(frozen=True)
class StockImage:
    """Private canonical snapshots including bytes, metadata, links and absences."""

    unit: str
    persistent: str
    runtime: str
    routes: str
    active: bool
    enabled: bool
    bus_pid: int
    bridge_pid: int

    def check(self) -> None:
        require(self.unit == UNIT)
        require(
            all(
                type(item) is str and item.strip()
                for item in (self.persistent, self.runtime, self.routes)
            )
        )
        require(self.active is True and self.enabled is True)
        require(type(self.bus_pid) is int and type(self.bridge_pid) is int)
        require(self.bus_pid > 0 and self.bridge_pid > 0 and self.bus_pid != self.bridge_pid)

    def state(self) -> StockImage:
        """Restorable stock state. Core PIDs are live identity, never restorable values."""
        return replace(self, bus_pid=0, bridge_pid=0)

    def with_core(self, live: StockImage) -> StockImage:
        """Bind this stock state to the core processes running at transaction start."""
        bound = replace(self, bus_pid=live.bus_pid, bridge_pid=live.bridge_pid)
        bound.check()
        return bound


@dataclass(frozen=True)
class Evidence:
    watchdog_safe: bool
    independent_recovery: bool
    stock_boot_policy: bool
    protected_core_unchanged: bool
    resource_caps: bool
    raw_bus_denied: bool
    capture_denied: bool
    direct_mqtt_denied: bool
    scoped_ha_only: bool
    offline_wired_ready: bool
    broker_online: bool

    def verified(self) -> bool:
        return all(value is True for value in asdict(self).values())


@dataclass(frozen=True)
class Cleanup:
    persistent_secrets_gone: bool
    runtime_secrets_gone: bool
    topics_cleared: bool
    releases_removed: bool
    preferences_removed: bool

    def complete(self, purge: bool) -> bool:
        return all(
            value is True
            for key, value in asdict(self).items()
            if purge or key != "preferences_removed"
        )


@dataclass(frozen=True)
class Health:
    generation: int
    frames: int
    sampled_at: float
    local_wired: bool
    broker: bool
    caps_ok: bool
    isolated: bool
    privacy_ok: bool
    ha_connected: bool


class Firmware(Protocol):
    """Trusted, bounded profile primitives. No generic systemd or bus mutation API."""

    def identity(self) -> Identity: ...
    def exclusive_manager(self) -> bool: ...
    def evidence(self) -> Evidence: ...

    def snapshot(self) -> StockImage: ...
    def prove_restore(self, stock: StockImage) -> bool:
        """Independent rescue owner verifies the saved image and offline stock readiness."""
        ...

    def prove_stock_transition(self, origin: Identity, live: Identity, stock: StockImage) -> bool:
        """Authenticate new stock and preserved operator policy, without changing either."""
        ...

    def stage(self, release: Release, tree: Path) -> Path:
        """Seal a private immutable copy; retain prior code/config for rollback."""
        ...

    def self_test(self, release: Release) -> bool: ...
    def fence(self, generation: int) -> None: ...
    def drain(self) -> None: ...
    def drained(self) -> bool: ...
    def stop_stock(self, stock: StockImage) -> None: ...
    def display_free(self) -> bool: ...
    def start(self, release: Release, generation: int) -> None: ...
    def health(self) -> Health: ...
    def core_ok(self, stock: StockImage, *, offline: bool) -> bool: ...
    def route_kiosk(self, generation: int) -> None: ...
    def restore(self, stock: StockImage) -> None: ...
    def restore_persistent(self, persistent: str) -> None: ...
    def stock_ready(self) -> bool: ...
    def route_stock(self, routes: str, generation: int) -> bool:
        """Restore native routes; return False for outstanding retained-topic debt."""
        ...

    def cleanup(self, *, purge: bool) -> Cleanup:
        """Verify secrets, retained topics and releases gone before optional data purge."""
        ...


@dataclass(frozen=True)
class Record:
    identity: Identity
    phase: str = "stock"
    generation: int = 0
    transaction_id: str = ""
    baseline: StockImage | None = None
    current: str = ""
    previous: str = ""
    cleanup_pending: bool = False
    removal_pending: str = ""
    retired_origin: Identity | None = None

    @property
    def active(self) -> str:
        return self.current if self.phase == "active" else ""


class LocalDisplay(Protocol):
    @property
    def active(self) -> bool: ...
    def preflight(self, record: Record, release: Release) -> None: ...
    def start(self, record: Record, release: Release) -> None: ...
    def check(self, record: Record) -> None: ...
    def budget(self) -> float: ...
    def pump(self, seconds: float, *, committed: bool) -> None: ...
    def close(self) -> None: ...


def durable_write(path: Path, payload: bytes) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(stream.name, path)
    directory = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
    require(path.read_bytes() == payload)


class KioskHelper:
    """Run under the independent rescue worker's exclusive lock, not an SSH session."""

    def __init__(
        self,
        root: Path,
        firmware: Firmware,
        releases: dict[tuple[str, str, str], Release],
        *,
        stock_transitions: frozenset[tuple[str, str, str]] = frozenset(),
    ) -> None:
        self.path = root / "kiosk-v1.json"
        self.fw = firmware
        self.releases = releases
        self.stock_transitions = stock_transitions
        self.frames = -1
        self.arm_timer: Callable[[float], None] | None = None
        self.last_health: float | None = None
        self.display: LocalDisplay | None = None

    def _deadline(self, seconds: int) -> float:
        deadline = time.monotonic() + seconds
        if self.arm_timer is not None:
            self.arm_timer(_remaining(deadline))
        return deadline

    def read(self) -> Record:
        try:
            checksum, data = self.path.read_bytes().split(b"\n", 1)
        except FileNotFoundError:
            return Record(self.fw.identity())
        require(hashlib.sha256(data).hexdigest().encode() == checksum)
        fields = json.loads(data)
        fields["identity"] = Identity(**fields["identity"])
        if fields.get("retired_origin") is not None:
            fields["retired_origin"] = Identity(**fields["retired_origin"])
        if fields["baseline"] is not None:
            fields["baseline"] = StockImage(**fields["baseline"])
            fields["baseline"].check()
        return Record(**fields)

    def save(self, record: Record) -> Record:
        data = json.dumps(asdict(record), sort_keys=True).encode()
        durable_write(self.path, hashlib.sha256(data).hexdigest().encode() + b"\n" + data)
        require(self.read() == record)
        return record

    def eligible(self, record: Record) -> bool:
        identity = self.fw.identity()
        return (
            record.identity == identity
            and all(asdict(identity).values())
            and record.phase in {"stock", "active"}
            and not record.cleanup_pending
            and record.retired_origin is None
            and any(
                key[:2] == (identity.panel_id, identity.firmware_profile)
                and (not record.active or key[2] == record.active)
                for key in self.releases
            )
            and self.fw.exclusive_manager() is True
            and self.fw.evidence().verified()
        )

    def probe(self) -> dict[str, object]:
        record = self.read()
        return {
            **asdict(self.fw.identity()),
            "architecture": os.uname().machine,
            "python": ".".join(platform.python_version_tuple()[:2]),
            "generation": record.generation,
            "owner": self._owner(record),
            "manifest_sha256": record.active,
            "eligible": self.eligible(record),
        }

    @staticmethod
    def _owner(record: Record) -> str:
        """Only a committed phase names an owner; anything else is unverified."""
        if record.active:
            return "brilliant-mqtt"
        return "stock" if record.phase == "stock" else "repair_required"

    def _check_health(self, record: Record) -> None:
        stock = record.baseline
        require(stock is not None and record.identity == self.fw.identity())
        assert stock is not None
        if self.display is not None:
            self.display.check(record)
        sample = self.fw.health()
        require(sample.generation == record.generation and sample.frames > self.frames)
        now = time.monotonic()
        require(0 <= now - sample.sampled_at <= 2)
        require(self.last_health is None or 0 <= now - self.last_health <= 5)
        require(
            all(
                value is True
                for value in (
                    sample.local_wired,
                    sample.broker,
                    sample.caps_ok,
                    sample.isolated,
                    sample.privacy_ok,
                    self.fw.core_ok(stock, offline=False),
                )
            )
        )
        self.frames = sample.frames
        self.last_health = now

    def _activate(self, record: Record, release: Release) -> Record:
        stock = record.baseline
        assert stock is not None
        deadline = time.monotonic() + HANDOFF_SECONDS
        ready_by = self._deadline(90)
        require(self.fw.identity() == record.identity and self.fw.evidence().verified())
        require(self.fw.exclusive_manager())
        if self.display is not None:
            self.display.close()
        self.fw.fence(record.generation)
        self.fw.drain()
        require(self.fw.drained())
        self.fw.stop_stock(stock)
        require(self.fw.display_free())
        require(self.fw.core_ok(stock, offline=False))
        record = self.save(replace(record, phase="starting"))
        _remaining(ready_by)
        self.fw.start(release, record.generation)
        if self.display is not None:
            require(self.fw.identity() == record.identity and self.fw.exclusive_manager())
            self.display.start(record, release)
        self.frames = -1
        self.last_health = None
        self._check_health(record)
        ready = time.monotonic()
        _remaining(ready_by)
        if self.arm_timer is not None:
            self.arm_timer(_remaining(deadline))
        record = self.save(replace(record, phase="probation"))
        while time.monotonic() - ready < 60:
            if self.display is None:
                time.sleep(1)
            else:
                self.display.pump(1, committed=False)
            self._check_health(record)
        _remaining(deadline)
        previous = record.previous if record.current == release.manifest_sha256 else record.current
        record = self.save(replace(record, phase="routing"))
        _remaining(deadline)
        self.fw.route_kiosk(record.generation)
        if self.display is not None:
            self.display.check(record)
        _remaining(deadline)
        active = self.save(
            replace(record, phase="active", current=release.manifest_sha256, previous=previous)
        )
        _remaining(deadline)
        return active

    def _restore(self, record: Record, action: str) -> Record:
        deadline = self._deadline(HANDBACK_SECONDS)
        stock = record.baseline
        live = self.fw.identity()
        require(live.panel_id == record.identity.panel_id)
        if stock is None:
            return self._reconcile_stock(record, action, live, deadline)
        # Only an authenticated, different profile is drift. An unreadable identity
        # fences below without permanently retiring a baseline that may still apply.
        if (
            all(asdict(live).values())
            and live.firmware_profile != record.identity.firmware_profile
            and not record.retired_origin
        ):
            record = replace(record, retired_origin=record.identity)
        if action in {"remove", "purge"}:
            removal = "purge" if record.removal_pending == "purge" else action
            record = replace(record, cleanup_pending=True, removal_pending=removal)
        record = self.save(replace(record, phase="restoring"))
        try:
            try:
                self.fw.fence(record.generation)
                self.fw.drain()
            finally:
                if self.display is not None:
                    self.display.close()
            require(self.fw.drained())
            # Another writer: plugin fenced, stock untouched, durable repair (no race).
            require(self.fw.exclusive_manager())
            require(all(asdict(live).values()) and self.fw.identity() == live)
            _remaining(deadline)
            if record.retired_origin:
                origin = record.retired_origin
                transition = (live.panel_id, origin.firmware_profile, live.firmware_profile)
                require(transition in self.stock_transitions)
                stock = self.fw.snapshot()
                stock.check()
                require(self.fw.prove_stock_transition(origin, live, stock))
            elif live.boot_id == record.identity.boot_id:
                # Core may legitimately have restarted since the baseline was taken; it
                # must not restart during this handback (checked by exact equality).
                stock = stock.with_core(self.fw.snapshot())
                self.fw.restore(stock)
                require(self.fw.snapshot() == stock)
            else:
                self.fw.restore_persistent(stock.persistent)
                fresh = self.fw.snapshot()
                fresh.check()
                require(fresh.persistent == stock.persistent)
                stock = fresh
            require(self.fw.stock_ready())
            require(self.fw.core_ok(stock, offline=True))
            require(self.fw.snapshot() == stock and self.fw.exclusive_manager())
            require(live == self.fw.identity())
            _remaining(deadline)
            clean = self.fw.route_stock(stock.routes, record.generation) is True
            require(self.fw.identity() == live and self.fw.snapshot() == stock)
            require(self.fw.exclusive_manager())
            baseline = record.baseline if record.retired_origin else stock
            record = replace(record, identity=live, baseline=baseline, phase="stock")
            if action in {"remove", "purge"}:
                _remaining(deadline)
                record = self.save(replace(record, phase="cleanup"))
                purge = record.removal_pending == "purge"
                clean = self.fw.cleanup(purge=purge).complete(purge) and clean
                _remaining(deadline)
                require(self.fw.identity() == live and self.fw.snapshot() == stock)
                if clean:
                    record = replace(
                        record,
                        current="",
                        previous="",
                        baseline=None,
                        removal_pending="",
                        retired_origin=None,
                    )
            pending = not clean or bool(record.removal_pending) or record.retired_origin is not None
            _remaining(deadline)
            return self.save(replace(record, phase="stock", cleanup_pending=pending))
        except Exception:
            self.save(replace(record, phase="recovery_required"))
            raise KioskError("kiosk_recovery_required") from None

    def _reconcile_stock(
        self, record: Record, action: str, live: Identity, deadline: float
    ) -> Record:
        """Verify untouched stock before settling an HA-only intent or deleting retained data."""
        require(action in {"recover", "remove", "purge"} and self.fw.exclusive_manager())
        # Interrupted or failed data cleanup must stay retryable: nothing is suppressed.
        require(record.phase in {"stock", "cleanup", "recovery_required"})
        require(not record.current and not record.previous)
        require(record.retired_origin is None)
        if action == "recover":
            if record.cleanup_pending:
                require(record.removal_pending in {"remove", "purge"})
            else:
                require(record.phase != "cleanup" and not record.removal_pending)
        purge = action == "purge" or record.removal_pending == "purge"
        if action != "recover":
            record = self.save(
                replace(
                    record,
                    identity=live,
                    phase="cleanup",
                    cleanup_pending=True,
                    removal_pending="purge" if purge else "remove",
                )
            )
        try:
            require(self.fw.drained())
            stock = self.fw.snapshot()
            stock.check()
            require(self.fw.prove_restore(stock))
            require(self.fw.stock_ready())
            require(self.fw.core_ok(stock, offline=True))
            require(self.fw.snapshot() == stock and self.fw.identity() == live)
            require(self.fw.exclusive_manager())
            _remaining(deadline)
            if action == "recover":
                return self.save(replace(record, phase="stock", identity=live))
            clean = self.fw.cleanup(purge=purge).complete(purge)
            _remaining(deadline)
        except Exception:
            self.save(replace(record, phase="recovery_required"))
            raise KioskError("kiosk_recovery_required") from None
        return self.save(
            replace(
                record,
                phase="stock",
                cleanup_pending=not clean,
                removal_pending="" if clean else record.removal_pending,
            )
        )

    def monitor(self, *, interrupted: bool = False) -> None:
        """Called at startup and at least once per second by the rescue owner."""
        record = self.read()
        if record.phase == "recovery_required":
            return
        if record.baseline is None:
            # No stock suppression is owned: follow reboots/OTA without any mutation.
            live = self.fw.identity()
            if (
                record.phase == "stock"
                and record.identity != live
                and record.identity.panel_id == live.panel_id
                and all(asdict(live).values())
            ):
                self.save(replace(record, identity=live))
            return
        if record.phase == "stock" and record.identity == self.fw.identity():
            return
        if record.phase == "active" and not interrupted:
            try:
                require(self.eligible(record))
                self._check_health(record)
                return
            except Exception:
                pass
        self.recover_interrupted(record)

    def recover_interrupted(self, record: Record) -> Record:
        """Restore only the record checked under exclusive ownership, never a new selection."""
        require(record.baseline is not None and record.phase != "recovery_required")
        require(self.read() == record)
        return self._restore(replace(record, generation=record.generation + 1), "recover")

    def apply(self, request: dict[str, object], tree: Path | None) -> dict[str, object]:
        record = self.read()
        identity = self.fw.identity()
        action = str(request["action"])
        transaction = str(request["transaction_id"])
        require(str(UUID(transaction)) == transaction and transaction != record.transaction_id)
        require(request["plugin_id"] == "ha_kiosk" and action in STOCK | ACTIVATE)
        require(all(value and request[key] == value for key, value in asdict(identity).items()))
        require(identity.panel_id == record.identity.panel_id and self.fw.exclusive_manager())
        require(type(request["generation"]) is int and request["generation"] == record.generation)
        require(request["previous_manifest_sha256"] == record.active)
        intent = replace(record, generation=record.generation + 1, transaction_id=transaction)
        recovered = False
        if action in STOCK:
            require(
                tree is None
                and all(
                    request[key] == "" for key in ("manifest_sha256", "artifact_sha256", "version")
                )
            )
            result = self._restore(intent, action)
        else:
            stage_by = self._deadline(MONITOR_SECONDS if record.active else STAGING_SECONDS)
            if record.active and self.display is not None and self.display.active:
                # A committed display is not pumped while staging. Yield before its
                # stream or peer acknowledgement window ends, or a refused update
                # tears down the healthy session.
                stage_by = min(stage_by, time.monotonic() + self.display.budget())
                if self.arm_timer is not None:
                    self.arm_timer(_remaining(stage_by))
            require(self.eligible(record) and tree is not None)
            assert tree is not None
            target = str(request["manifest_sha256"])
            require(
                {
                    "install": not record.current,
                    "enable": not record.active and record.current == target,
                    "update": bool(record.active) and record.current != target,
                    "rollback": bool(record.previous) and target == record.previous,
                }[action]
            )
            release = self.releases.get((identity.panel_id, identity.firmware_profile, target))
            if release is None:
                raise KioskError("kiosk_release_unreviewed")
            require(release.manifest_sha256 == target and release.version == request["version"])
            require(release.artifact_sha256 == request["artifact_sha256"])
            release.verify(tree)
            release.verify(self.fw.stage(release, tree))
            require(self.fw.self_test(release))
            live_stock = self.fw.snapshot()
            stock = record.baseline.with_core(live_stock) if record.baseline else live_stock
            stock.check()
            if not record.active:
                require(self.fw.snapshot() == stock)
            require(self.fw.prove_restore(stock))
            require(self.fw.core_ok(stock, offline=False))
            if not record.active:
                require(self.fw.stock_ready())
                require(self.fw.snapshot() == stock)
            if self.display is not None:
                self.display.preflight(intent, release)
            require(self.eligible(record))
            _remaining(stage_by)
            intent = self.save(replace(intent, baseline=stock, phase="handoff"))
            try:
                result = self._activate(intent, release)
            except Exception:
                recovered = True
                result = self._restore(replace(intent, generation=intent.generation + 1), "recover")
        return {
            **asdict(result.identity),
            "transaction_id": transaction,
            "generation": result.generation,
            "owner": self._owner(result),
            "manifest_sha256": result.active,
            "healthy": True,
            "recovered": recovered,
            "cleanup_complete": not result.cleanup_pending,
        }
