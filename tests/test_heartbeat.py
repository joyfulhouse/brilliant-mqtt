"""Tests: bus-liveness heartbeat writer."""

from __future__ import annotations

import errno
import fcntl
import io
import logging
import os
import time
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from brilliant_bus_watchdog import health as health_mod
from brilliant_bus_watchdog import phase_record
from brilliant_bus_watchdog.health import BusFailureObserver, bus_failure_age
from brilliant_bus_watchdog.run import should_reboot
from brilliant_mqtt import heartbeat
from brilliant_mqtt.heartbeat import DEAD_WRITER_RETENTION_S, write_heartbeat, write_phase
from tests.fakes import FakeClock

if TYPE_CHECKING:
    from _typeshed import ReadableBuffer


def test_writer_and_watchdog_phase_contract_constants_match() -> None:
    names = (
        "PHASE_RECORD_VERSION",
        "PHASE_ATTEMPT",
        "PHASE_SUCCESS",
        "PHASE_UNARMED",
        "MAX_PID",
        "DEAD_WRITER_RETENTION_S",
    )

    assert tuple(getattr(heartbeat, name) for name in names) == tuple(
        getattr(phase_record, name) for name in names
    )


def test_dead_writer_retention_exceeds_systemd_restart_delay() -> None:
    service = Path(__file__).parents[1] / "deploy" / "brilliant-mqtt.service"
    restart_line = next(
        line
        for line in service.read_text(encoding="utf-8").splitlines()
        if line.startswith("RestartSec=")
    )

    restart_seconds = float(restart_line.partition("=")[2])
    assert heartbeat.BRIDGE_SERVICE_RESTART_SEC == restart_seconds
    assert DEAD_WRITER_RETENTION_S > restart_seconds


def test_writes_epoch_and_creates_parent(tmp_path: Path) -> None:
    p = tmp_path / "sub" / "bus-heartbeat"
    write_heartbeat(str(p), lambda: 1751630400.5)
    assert p.read_text().strip() == "1751630400.5"


def test_overwrites(tmp_path: Path) -> None:
    p = tmp_path / "hb"
    monotonic = FakeClock()
    write_heartbeat(str(p), lambda: 1.0, monotonic)
    monotonic.advance(10.0)
    write_heartbeat(str(p), lambda: 2.0, monotonic)
    assert p.read_text().strip() == "2.0"


def test_rate_limits_writes_to_once_per_ten_seconds(tmp_path: Path) -> None:
    p = tmp_path / "hb"
    monotonic = FakeClock()

    write_heartbeat(str(p), lambda: 1.0, monotonic)
    write_heartbeat(str(p), lambda: 2.0, monotonic)
    monotonic.advance(9.999)
    write_heartbeat(str(p), lambda: 3.0, monotonic)
    assert p.read_text().strip() == "1.0"

    monotonic.advance(0.001)
    write_heartbeat(str(p), lambda: 4.0, monotonic)
    assert p.read_text().strip() == "4.0"


def test_empty_path_is_noop(tmp_path: Path) -> None:
    write_heartbeat("", lambda: 1.0)  # must not raise, must not create anything


def test_never_raises_on_unwritable(tmp_path: Path) -> None:
    # parent is a file, so mkdir/replace will fail — must be swallowed
    blocker = tmp_path / "blocker"
    blocker.write_text("x")
    write_heartbeat(str(blocker / "hb"), lambda: 1.0)  # no exception


def test_swallows_permission_error(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A genuine PermissionError (e.g. a locked-down /run) must be swallowed —
    it is an OSError subclass, but assert it explicitly rather than relying on
    a real unwritable path to happen to raise the right subclass."""

    def _raise(*args: object, **kwargs: object) -> None:
        raise PermissionError("denied")

    monkeypatch.setattr("brilliant_mqtt.heartbeat.os.makedirs", _raise)
    p = tmp_path / "sub" / "bus-heartbeat"
    write_heartbeat(str(p), lambda: 1.0)  # no exception
    assert not p.exists()


def test_write_phase_atomically_replaces_the_current_phase(tmp_path: Path) -> None:
    phase = tmp_path / "runtime" / "bus-phase"

    write_phase(str(phase), "pre_bus")
    write_phase(str(phase), "bus")

    record = heartbeat.read_phase_record(str(phase))
    assert record is not None
    assert record.phase == "bus"
    assert record.pid == os.getpid()
    assert record.failure_started_at is not None
    assert record.bus_read_succeeded is False


def test_successful_bus_read_resets_preserved_failure_history(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    write_phase(str(phase), "pre_bus", monotonic_clock=lambda: 300.0)
    write_phase(str(phase), "bus", monotonic_clock=lambda: 300.0)
    assert bus_failure_age(str(phase), now=400.0) == 300.0

    write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 400.0,
    )

    assert bus_failure_age(str(phase), now=400.0) == 0.0
    record = heartbeat.read_phase_record(str(phase))
    assert record is not None
    assert record.bus_read_succeeded is True


def test_failure_after_success_starts_fresh_attribution(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 200.0,
    )

    write_phase(str(phase), "pre_bus", monotonic_clock=lambda: 250.0)
    write_phase(str(phase), "bus", monotonic_clock=lambda: 250.0)

    assert bus_failure_age(str(phase), now=250.0) == 0.0


@pytest.mark.parametrize(
    ("spacing", "expected_age"),
    [
        (DEAD_WRITER_RETENTION_S - 1.0, DEAD_WRITER_RETENTION_S - 1.0),
        (DEAD_WRITER_RETENTION_S + 1.0, 0.0),
    ],
)
def test_bus_failure_history_obeys_retry_gap_bound(
    tmp_path: Path, spacing: float, expected_age: float
) -> None:
    phase = tmp_path / f"bus-phase-{spacing}"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    retry_at = 100.0 + spacing

    write_phase(str(phase), "pre_bus", monotonic_clock=lambda: retry_at)
    write_phase(str(phase), "bus", monotonic_clock=lambda: retry_at)

    assert bus_failure_age(str(phase), now=retry_at) == expected_age


def test_phase_lease_retries_a_transient_watchdog_lock_collision(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    real_flock = fcntl.flock
    collisions = 0

    def _flock(fd: int, operation: int) -> None:
        nonlocal collisions
        if operation == fcntl.LOCK_EX | fcntl.LOCK_NB and collisions == 0:
            collisions += 1
            raise BlockingIOError
        real_flock(fd, operation)

    monkeypatch.setattr("brilliant_mqtt.heartbeat.fcntl.flock", _flock)
    write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 100.0,
    )

    assert collisions == 1
    assert bus_failure_age(str(phase), now=100.0) == 0.0


def test_owned_phase_lease_is_updated_without_atomic_replacement(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    atomic_writes = 0

    def _unexpected_atomic_write(path: str, text: str) -> None:
        nonlocal atomic_writes
        del path, text
        atomic_writes += 1
        raise OSError("atomic replacement should not run for an owned lease")

    monkeypatch.setattr(heartbeat, "_atomic_write", _unexpected_atomic_write)

    assert write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 111.0,
    )
    assert atomic_writes == 0
    assert bus_failure_age(str(phase), now=111.0) == 0.0


def test_failed_success_phase_write_attempts_are_rate_limited(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    atomic_writes = 0

    def _failed_atomic_write(path: str, text: str) -> None:
        nonlocal atomic_writes
        del path, text
        atomic_writes += 1
        raise OSError("phase directory is persistently unwritable")

    monkeypatch.setattr(heartbeat, "_atomic_write", _failed_atomic_write)
    monkeypatch.setattr(heartbeat, "_rewrite_phase_lease", lambda path, text: False)

    assert not write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 200.0,
    )
    assert not write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 200.0,
    )
    assert atomic_writes == 1

    assert not write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 211.0,
    )
    assert atomic_writes == 2


def test_write_phase_is_best_effort(tmp_path: Path) -> None:
    blocker = tmp_path / "blocker"
    blocker.write_text("not a directory", encoding="utf-8")

    write_phase("", "pre_bus")
    write_phase(str(blocker / "bus-phase"), "bus")


def test_write_phase_pre_bus_is_best_effort_when_parent_is_file(tmp_path: Path) -> None:
    """A pre_bus stamp whose parent path is a regular file must be swallowed,
    never re-raised. The stamp happens at ``__main__`` *before* the session
    ``try``: a re-raise would make the supervisor back off and retry forever,
    so the bridge would never connect to anything. A missing/failed stamp
    instead reads as unconfirmed (reboot guard disabled), which is fail-safe."""
    blocker = tmp_path / "blocker"
    blocker.write_text("x", encoding="utf-8")

    write_phase(str(blocker / "bus-phase"), "pre_bus")  # must not raise


def test_write_phase_pre_bus_is_best_effort_when_path_is_dir(tmp_path: Path) -> None:
    """A pre_bus stamp whose target path is itself a directory must be
    swallowed (``os.replace`` raises ``IsADirectoryError``) and must not leak
    the ``bus-phase.tmp`` scratch file left behind by the failed replace."""
    phase = tmp_path / "bus-phase"
    phase.mkdir()

    write_phase(str(phase), "pre_bus")  # must not raise

    assert not (tmp_path / "bus-phase.tmp").exists()


def test_failed_pre_bus_replacement_invalidates_live_bus_marker_in_place(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A failed pre_bus replacement must actively invalidate a leftover ``bus``
    marker, not merely swallow the error. ``run()`` retries ``_run_session`` in
    the SAME process while teardown keeps the ``bus`` marker, so a leftover
    ``bus <pid>`` names THIS still-live process — the reader's pid-liveness
    check would read it as confirmed. If the re-stamp fails and the marker is
    left in place, a stale heartbeat during a broker-only outage would reboot a
    healthy panel in a loop (issue #87)."""
    phase = tmp_path / "bus-phase"
    write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 100.0,
    )
    assert bus_failure_age(str(phase), now=100.0) == 0.0

    def _raise(*args: object, **kwargs: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("brilliant_mqtt.heartbeat._atomic_write", _raise)
    assert write_phase(str(phase), "pre_bus")

    record = heartbeat.read_phase_record(str(phase))
    assert record is not None
    assert record.phase == "pre_bus"
    assert bus_failure_age(str(phase), now=100.0) is None


def test_real_atomic_write_failure_invalidates_live_bus_marker_in_place(tmp_path: Path) -> None:
    """The REAL failure -> propagate -> clear chain, with no monkeypatch of
    _atomic_write: a pre-existing ``bus-phase.tmp`` directory makes the real
    ``open(tmp, "w")`` inside _atomic_write raise IsADirectoryError, which must
    propagate out of _atomic_write so write_phase rewrites the already-leased
    inode as a durable pre_bus revocation."""
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", bus_read_succeeded=True)
    (tmp_path / "bus-phase.tmp").mkdir()  # real open() failure, no monkeypatch
    assert bus_failure_age(str(phase), now=time.monotonic()) is not None

    assert write_phase(str(phase), "pre_bus")

    record = heartbeat.read_phase_record(str(phase))
    assert record is not None
    assert record.phase == "pre_bus"
    assert bus_failure_age(str(phase), now=time.monotonic()) is None


def test_write_phase_bus_atomic_failure_updates_leased_marker_in_place(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A failed atomic ``bus`` upgrade must still update the leased inode."""
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", bus_read_succeeded=True)

    def _raise(*args: object, **kwargs: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("brilliant_mqtt.heartbeat._atomic_write", _raise)
    assert write_phase(str(phase), "bus")

    record = heartbeat.read_phase_record(str(phase))
    assert record is not None
    assert record.phase == "bus"
    assert record.bus_read_succeeded is False


def test_failed_stamp_logs_warning_reboot_guard_disabled(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A failed stamp now means the reboot guard is disabled, and the default
    LOG_LEVEL is INFO, so the message must be logged at WARNING (not debug) or
    it is invisible in the journal. Pins the level against a warning->debug
    downgrade mutant."""
    phase = tmp_path / "bus-phase"

    def _raise(*args: object, **kwargs: object) -> None:
        raise OSError(28, "No space left on device")

    monkeypatch.setattr("brilliant_mqtt.heartbeat._atomic_write", _raise)
    with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.heartbeat"):
        write_phase(str(phase), "pre_bus")

    warnings = [
        r
        for r in caplog.records
        if r.levelname == "WARNING" and "reboot guard disabled" in r.getMessage()
    ]
    assert len(warnings) == 1


def test_failed_phase_write_and_failed_unlink_do_not_authorize_reboot(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 100.0,
    )

    def _denied(*args: object, **kwargs: object) -> None:
        raise PermissionError("readable marker in unwritable directory")

    monkeypatch.setattr(heartbeat, "_atomic_write", _denied)
    monkeypatch.setattr("brilliant_mqtt.heartbeat.os.unlink", _denied)
    with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.heartbeat"):
        heartbeat.write_phase(str(phase), "pre_bus")

    failure_age = bus_failure_age(str(phase), now=1900.0)
    assert not should_reboot(
        age=1900.0,
        stale_after=1800.0,
        bridge_active=True,
        gateway_up=True,
        bus_failure_age=failure_age,
    )
    messages = [record.getMessage() for record in caplog.records]
    assert any("marker updated in place" in message for message in messages)
    assert not any("reboot guard disabled" in message for message in messages)


def test_real_unwritable_phase_directory_does_not_leave_reboot_armed(tmp_path: Path) -> None:
    if os.geteuid() == 0:
        pytest.skip("permission reproduction requires an unprivileged process")
    directory = tmp_path / "readonly"
    directory.mkdir()
    phase = directory / "bus-phase"
    write_phase(
        str(phase),
        "bus",
        bus_read_succeeded=True,
        monotonic_clock=lambda: 100.0,
    )
    directory.chmod(0o500)
    try:
        heartbeat.write_phase(str(phase), "pre_bus")
        assert bus_failure_age(str(phase), now=1900.0) is None
        assert not should_reboot(
            age=1900.0,
            stale_after=1800.0,
            bridge_active=True,
            gateway_up=True,
            bus_failure_age=bus_failure_age(str(phase), now=1900.0),
        )
    finally:
        directory.chmod(0o700)


@pytest.mark.parametrize("recovered", [False, True])
def test_readonly_marker_failure_releases_only_recovered_bus_lease(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, recovered: bool
) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    original = phase.read_text()

    def readonly(*args: object, **kwargs: object) -> None:
        raise OSError("read-only filesystem")

    monkeypatch.setattr(heartbeat, "_atomic_write", readonly)
    monkeypatch.setattr(heartbeat, "_rewrite_phase_lease", lambda path, text: False)
    monkeypatch.setattr("brilliant_mqtt.heartbeat.os.unlink", readonly)
    assert not write_phase(
        str(phase), "bus", bus_read_succeeded=recovered, monotonic_clock=lambda: 200.0
    )
    # A recovered writer revokes the stale attempt through its lease descriptor.
    assert phase.read_text() == ("" if recovered else original)
    assert (str(phase) in heartbeat._phase_leases) is not recovered


def test_recovery_releases_retained_attempt_lease_even_when_rate_limited(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    original = phase.read_bytes()

    def readonly(*args: object, **kwargs: object) -> None:
        raise OSError("read-only filesystem")

    monkeypatch.setattr(heartbeat, "_atomic_write", readonly)
    monkeypatch.setattr(heartbeat, "_rewrite_phase_lease", lambda path, text: False)
    monkeypatch.setattr("brilliant_mqtt.heartbeat.os.unlink", readonly)
    assert not write_phase(str(phase), "bus", monotonic_clock=lambda: 200.0)
    assert str(phase) in heartbeat._phase_leases
    assert phase.read_bytes() == original
    assert not write_phase(
        str(phase), "bus", bus_read_succeeded=True, monotonic_clock=lambda: 201.0
    )
    assert str(phase) not in heartbeat._phase_leases
    assert str(phase) not in heartbeat._owned_phase_records
    # The rate-limited recovery attempts no write but still revokes the stale
    # attempt through the retained lease.
    assert phase.read_bytes() == b""
    _simulate_writer_death(monkeypatch, phase)
    assert bus_failure_age(str(phase), now=250.0, observer=BusFailureObserver()) is None


def _deny_path_writes(monkeypatch: pytest.MonkeyPatch, *, rewrite: bool = False) -> None:
    """Make atomic replacement and unlink fail; optionally the in-place rewrite."""

    def readonly(*args: object, **kwargs: object) -> None:
        raise OSError(errno.EROFS, "read-only filesystem")

    monkeypatch.setattr(heartbeat, "_atomic_write", readonly)
    monkeypatch.setattr("brilliant_mqtt.heartbeat.os.unlink", readonly)
    if rewrite:
        monkeypatch.setattr(heartbeat, "_rewrite_phase_lease", lambda path, text: False)


def _simulate_writer_death(monkeypatch: pytest.MonkeyPatch, path: Path) -> None:
    heartbeat._release_phase_lease(str(path))
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
    monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)


def _live_writer_failure_age(path: Path, now: float) -> float | None:
    return bus_failure_age(str(path), now=now, observer=BusFailureObserver())


def test_unrecordable_recovery_is_not_dead_writer_evidence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    assert _live_writer_failure_age(phase, 150.0) == 50.0
    _deny_path_writes(monkeypatch, rewrite=True)

    assert not write_phase(
        str(phase), "bus", bus_read_succeeded=True, monotonic_clock=lambda: 200.0
    )
    _simulate_writer_death(monkeypatch, phase)

    assert phase.read_bytes() == b""
    assert bus_failure_age(str(phase), now=250.0, observer=BusFailureObserver()) is None


def test_unrecordable_pre_bus_transition_is_not_dead_writer_evidence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    _deny_path_writes(monkeypatch, rewrite=True)

    assert not write_phase(str(phase), "pre_bus", monotonic_clock=lambda: 200.0)
    _simulate_writer_death(monkeypatch, phase)

    assert phase.read_bytes() == b""
    assert bus_failure_age(str(phase), now=250.0, observer=BusFailureObserver()) is None


def test_unrecordable_failed_attempt_keeps_its_evidence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    original = phase.read_bytes()
    _deny_path_writes(monkeypatch, rewrite=True)
    truncations: list[int] = []
    real_ftruncate = os.ftruncate

    def _recording_ftruncate(fd: int, length: int) -> None:
        truncations.append(fd)
        real_ftruncate(fd, length)

    monkeypatch.setattr("brilliant_mqtt.heartbeat.os.ftruncate", _recording_ftruncate)

    assert not write_phase(str(phase), "bus", monotonic_clock=lambda: 200.0)
    assert _live_writer_failure_age(phase, 200.0) == 100.0
    _simulate_writer_death(monkeypatch, phase)

    assert truncations == []
    assert phase.read_bytes() == original
    assert bus_failure_age(str(phase), now=250.0, observer=BusFailureObserver()) == 150.0


@pytest.mark.parametrize("transition", ["success", "rate-limited", "pre_bus"])
def test_failed_truncate_invalidates_version_before_unlock(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, transition: str
) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    original = phase.read_bytes()
    _deny_path_writes(monkeypatch, rewrite=True)
    real_pwrite = os.pwrite

    def refuse_truncate(fd: int, length: int) -> None:
        raise OSError(errno.EPERM, "truncate denied")

    def overwrite(fd: int, data: bytes, offset: int) -> int:
        with phase.open("rb") as probe, pytest.raises(BlockingIOError):
            fcntl.flock(probe.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        return real_pwrite(fd, data, offset)

    monkeypatch.setattr(os, "ftruncate", refuse_truncate)
    monkeypatch.setattr(os, "pwrite", overwrite)
    if transition == "rate-limited":
        assert not write_phase(str(phase), "bus", monotonic_clock=lambda: 199.0)
        assert phase.read_bytes() == original
    if transition == "pre_bus":
        assert not write_phase(str(phase), "pre_bus", monotonic_clock=lambda: 200.0)
    else:
        assert not write_phase(
            str(phase), "bus", bus_read_succeeded=True, monotonic_clock=lambda: 200.0
        )
    assert str(phase) not in heartbeat._phase_leases
    assert phase.read_bytes() == b"!" + original[1:]
    assert heartbeat.read_phase_record(str(phase)) is None
    _simulate_writer_death(monkeypatch, phase)
    assert bus_failure_age(str(phase), now=250.0, observer=BusFailureObserver()) is None


@pytest.mark.parametrize("zero_write", [False, True])
def test_refused_revocation_stays_best_effort(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    zero_write: bool,
) -> None:
    monkeypatch.setattr("brilliant_mqtt.phase_veto._DEV", str(tmp_path / "absent"))
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    original = phase.read_bytes()
    _deny_path_writes(monkeypatch, rewrite=True)

    def _refused(fd: int, length: int) -> None:
        raise OSError(errno.EPERM, "append-only inode")

    monkeypatch.setattr("brilliant_mqtt.heartbeat.os.ftruncate", _refused)

    def refuse_overwrite(fd: int, data: bytes, offset: int) -> int:
        if zero_write:
            return 0
        raise OSError(errno.EROFS, "read-only filesystem")

    monkeypatch.setattr(os, "pwrite", refuse_overwrite)
    with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.heartbeat"):
        assert not write_phase(
            str(phase), "bus", bus_read_succeeded=True, monotonic_clock=lambda: 200.0
        )

    assert str(phase) not in heartbeat._phase_leases
    assert phase.read_bytes() == original
    refusals = [r for r in caplog.records if "revocation refused" in r.getMessage()]
    assert [r.levelno for r in refusals] == [logging.WARNING]


class _ShortWriteThenFailFileIO(io.FileIO):
    """A lease stream whose writes, once armed, are short and then fail."""

    def __init__(self, file: str, mode: str) -> None:
        super().__init__(file, mode)
        self.armed = False
        self._short_written = False

    def write(self, b: ReadableBuffer, /) -> int:
        if not self.armed:
            return super().write(b)
        if self._short_written:
            raise OSError(errno.EIO, "Input/output error")
        self._short_written = True
        half = len(memoryview(b).cast("B")) // 2
        return super().write(b"X" * half)


class _CloseFailsFileIO(io.FileIO):
    """A lease stream that closes its descriptor but reports a close error."""

    def __init__(self, file: str, mode: str) -> None:
        super().__init__(file, mode)
        self.close_attempts = 0

    def close(self) -> None:
        already_closed = self.closed
        super().close()
        if not already_closed:
            self.close_attempts += 1
            raise OSError(errno.EIO, "close failed")


def _install_lease_stream(
    monkeypatch: pytest.MonkeyPatch,
    path: Path,
    factory: Callable[[str, str], io.FileIO],
) -> list[io.FileIO]:
    """Open the marker's lease stream through *factory*; returns created streams."""
    created: list[io.FileIO] = []
    real_open = open

    def _open(file: str, mode: str = "r", *args: Any, **kwargs: Any) -> Any:
        if str(file) == str(path) and mode == "r+b":
            assert kwargs.get("buffering", args[0] if args else None) == 0
            stream = factory(str(file), mode)
            created.append(stream)
            return stream
        return real_open(file, mode, *args, **kwargs)

    monkeypatch.setattr("brilliant_mqtt.heartbeat.open", _open, raising=False)
    return created


def test_revocation_empties_marker_after_partly_failed_rewrite(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    streams = _install_lease_stream(monkeypatch, phase, _ShortWriteThenFailFileIO)
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    [stream] = streams
    assert isinstance(stream, _ShortWriteThenFailFileIO)
    original = phase.read_bytes()
    _deny_path_writes(monkeypatch)
    rewrites: list[bool] = []
    real_rewrite = heartbeat._rewrite_phase_lease

    def _observed_rewrite(path: str, text: str) -> bool:
        rewritten = real_rewrite(path, text)
        rewrites.append(rewritten)
        # The failed attempt left a mixed new-prefix/old-tail record behind.
        assert phase.read_bytes() != original
        assert phase.read_bytes().startswith(b"X")
        return rewritten

    monkeypatch.setattr(heartbeat, "_rewrite_phase_lease", _observed_rewrite)
    stream.armed = True

    assert not write_phase(
        str(phase), "bus", bus_read_succeeded=True, monotonic_clock=lambda: 200.0
    )

    # The owned in-place update and the post-replacement fallback both failed.
    assert rewrites == [False, False]
    assert phase.read_bytes() == b""
    assert stream.closed


def test_lease_stream_never_buffers(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    stream = heartbeat._phase_leases[str(phase)].stream

    assert type(stream) is io.FileIO
    assert heartbeat._rewrite_phase_lease(str(phase), "rewritten")
    # No flush: an unbuffered stream has already handed every byte to the kernel.
    assert phase.read_bytes() == b"rewritten"


def test_unencodable_rewrite_returns_false_and_leaves_marker_unchanged(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    original = phase.read_bytes()

    assert not heartbeat._rewrite_phase_lease(str(phase), "unencodable \udcff")
    assert phase.read_bytes() == original


def test_lease_is_held_while_revocation_truncates(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    _deny_path_writes(monkeypatch, rewrite=True)
    lease_held: list[bool] = []
    real_ftruncate = os.ftruncate

    def _probing_ftruncate(fd: int, length: int) -> None:
        with open(phase, "rb") as probe:
            try:
                fcntl.flock(probe.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                lease_held.append(True)
            else:
                lease_held.append(False)
        real_ftruncate(fd, length)

    monkeypatch.setattr("brilliant_mqtt.heartbeat.os.ftruncate", _probing_ftruncate)

    assert not write_phase(
        str(phase), "bus", bus_read_succeeded=True, monotonic_clock=lambda: 200.0
    )
    assert lease_held == [True]
    assert phase.read_bytes() == b""


def test_lease_close_error_is_swallowed(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    streams = _install_lease_stream(monkeypatch, phase, _CloseFailsFileIO)
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    [stream] = streams
    assert isinstance(stream, _CloseFailsFileIO)

    assert write_phase(str(phase), "pre_bus", monotonic_clock=lambda: 200.0)

    assert stream.close_attempts == 1
    assert stream.closed
    assert str(phase) not in heartbeat._phase_leases
    record = heartbeat.read_phase_record(str(phase))
    assert record is not None
    assert record.phase == "pre_bus"


def test_unexpected_error_during_recovery_revokes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    _deny_path_writes(monkeypatch)
    monkeypatch.setattr(heartbeat, "current_boot_id", lambda: None)

    assert not write_phase(
        str(phase), "bus", bus_read_succeeded=True, monotonic_clock=lambda: 200.0
    )
    _simulate_writer_death(monkeypatch, phase)

    assert phase.read_bytes() == b""
    assert bus_failure_age(str(phase), now=250.0, observer=BusFailureObserver()) is None


def test_revoking_an_already_closed_lease_is_a_noop(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    original = phase.read_bytes()
    heartbeat._phase_leases[str(phase)].stream.close()

    heartbeat._release_phase_lease(str(phase), revoke=True)

    assert str(phase) not in heartbeat._phase_leases
    assert phase.read_bytes() == original
