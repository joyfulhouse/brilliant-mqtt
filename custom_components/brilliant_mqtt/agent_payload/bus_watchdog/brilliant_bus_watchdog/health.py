"""Watchdog health reads: fail closed and never raise."""

from __future__ import annotations

import fcntl
import os
import time
from dataclasses import dataclass

from . import phase_veto
from .phase_record import (
    DEAD_WRITER_RETENTION_S,
    PhaseRecord,
    current_boot_id,
    process_generation,
    process_is_absent,
)


@dataclass
class _StorageFence:
    """Dead evidence must be at least as new as a post-unsafe live write."""

    writer: tuple[str, int, str]
    unsafe_at: float
    rearmed_at: float | None = None


@dataclass
class BusFailureObserver:
    """One watchdog's bounded evidence of revoked writer attribution."""

    _revoked: PhaseRecord | None = None
    _leased: tuple[PhaseRecord, tuple[int, int]] | None = None
    _storage_fence: _StorageFence | None = None
    _vetoes: tuple[bytes, ...] = ()


def _read_phase_record_and_lease(
    path: str,
) -> tuple[PhaseRecord | None, bool, tuple[int, int] | None, bool]:
    try:
        with open(path, encoding="utf-8") as stream:
            try:
                fcntl.flock(stream.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                leased = True
            else:
                leased = False
            # Keep a successful shared lock through the read: an unleased
            # observation must describe the inode whose record we parsed.
            stat = os.fstat(stream.fileno())
            record = PhaseRecord.parse(stream.read())
            writable = _marker_storage_writable(stream.fileno())
            return record, leased, (stat.st_dev, stat.st_ino), writable
    except (OSError, UnicodeError):
        return None, False, None, False


def _marker_storage_writable(fd: int) -> bool:
    """Whether the filesystem holding the open marker accepts writes.

    A writer on read-only marker storage cannot record a recovered bus, so its
    stale attempt is not dead-writer evidence. False also covers "unknown"
    (``fstatvfs`` failed): that is a deliberate fail-safe toward no reboot.
    """
    try:
        flags = os.fstatvfs(fd).f_flag
    except OSError:
        return False
    return not flags & os.ST_RDONLY


def _writer_start_bound(record: PhaseRecord) -> float | None:
    """Latest CLOCK_MONOTONIC second at which *record*'s writer can have started.

    ``process_generation`` is the writer's own ``/proc`` start tick, which Linux
    counts on the boot-based clock. That clock never runs behind
    CLOCK_MONOTONIC (they differ only by time spent suspended), so the tick plus
    one, in seconds, bounds the start from above on the clock that stamps
    ``failure_started_at``. None when the tick rate is unknown or the tick
    cannot become a float bound (too many digits for ``int`` or too large).
    """
    try:
        ticks_per_second = os.sysconf("SC_CLK_TCK")
    except (OSError, ValueError):
        return None
    if ticks_per_second <= 0:
        return None
    try:
        return (int(record.process_generation) + 1) / ticks_per_second
    except (OverflowError, ValueError):
        return None


def _chain_survived_a_death(record: PhaseRecord, failure_started_at: float) -> bool:
    """Whether a dead writer's failure chain began before that writer started.

    The bridge only carries a chain into a new process by inheriting it from an
    earlier generation that died with a recent bus attempt. A writer that
    stamped its own chain and then died is one death, not the crash loop #133
    must recover; it is also the shape of an unrecordable recovery (#143). Its
    successor inherits the chain and supplies evidence if failure continues.
    Suspend can only make an originator look inherited, and an unknown tick
    rate keeps the earlier decision: neither can suppress crash-loop recovery.
    """
    started_by = _writer_start_bound(record)
    return started_by is None or failure_started_at < started_by


def bus_failure_age(
    path: str,
    *,
    now: float | None = None,
    service_started_at: float | None = None,
    observer: BusFailureObserver | None = None,
) -> float | None:
    """Age of attributable local-bus failure, including bounded crash evidence."""
    sampled_at = time.monotonic() if now is None else now
    record, leased, inode, writable = _read_phase_record_and_lease(path)
    if (
        record is None
        or record.phase != "bus"
        or record.boot_id != current_boot_id()
        or record.failure_started_at is None
        or record.bus_updated_at is None
        or record.bus_read_succeeded is None
        or (service_started_at is not None and record.bus_updated_at < service_started_at)
        or record.failure_started_at > sampled_at
        or record.bus_updated_at > sampled_at
    ):
        return None
    live_generation = process_generation(record.pid)
    if observer is not None:
        writer = (record.boot_id, record.pid, record.process_generation)
        if not writable:
            observer._storage_fence = _StorageFence(writer, sampled_at)
        fence = observer._storage_fence
        if fence is not None and writer == fence.writer:
            if (
                writable
                and live_generation == record.process_generation
                and leased
                and record.bus_updated_at > fence.unsafe_at
                and (fence.rearmed_at is None or record.bus_updated_at > fence.rearmed_at)
            ):
                fence.rearmed_at = record.bus_updated_at
            elif live_generation is None and (
                fence.rearmed_at is None or record.bus_updated_at < fence.rearmed_at
            ):
                return None
        revoked = observer._revoked
        same_writer = revoked is not None and writer == (
            revoked.boot_id,
            revoked.pid,
            revoked.process_generation,
        )
        if live_generation == record.process_generation:
            if not leased and observer._leased == (record, inode):
                observer._revoked = record
                return None
            if leased and inode is not None:
                observer._leased = (record, inode)
        if same_writer:
            if live_generation == record.process_generation and leased and record != revoked:
                observer._revoked = None
            else:
                return None
    if live_generation is not None:
        if live_generation != record.process_generation or not leased:
            return None
    # Without a live release sample, recovered-then-dead and native-crash
    # attempts of an inherited chain still have identical observables.
    # Preserve bounded #133 recovery for them; a lone originator is rejected.
    elif not process_is_absent(record.pid) or (
        leased
        or record.bus_read_succeeded
        or sampled_at > record.bus_updated_at + DEAD_WRITER_RETENTION_S
    ):
        return None
    elif (
        not writable
        or inode is None
        or not _chain_survived_a_death(record, record.failure_started_at)
    ):
        return None
    else:
        attempt = phase_veto.token(path, record)
        if observer is not None and attempt in observer._vetoes:
            return None
        if phase_veto.revoked(inode[0], attempt):
            if observer is not None:
                observer._vetoes = (attempt, *observer._vetoes[: phase_veto.LIMIT - 1])
            return None
    return sampled_at - record.failure_started_at


def heartbeat_age(path: str, *, now: float, started_at: float) -> float:
    """Seconds since the bridge last stamped *path*. If the file is absent or
    unparsable, age is measured from *started_at* (the watchdog's own start) so
    a never-seen heartbeat can't read as infinitely stale right after boot."""
    try:
        with open(path, encoding="utf-8") as f:
            stamped = float(f.read().strip())
    except (OSError, ValueError):
        return now - started_at
    return now - stamped
