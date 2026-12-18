"""Independent negative evidence for an unrecordable bus recovery."""

from __future__ import annotations

import fcntl
import io
import os
import signal
import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from brilliant_bus_watchdog import health
from brilliant_bus_watchdog import phase_veto as reader
from brilliant_bus_watchdog.phase_record import PhaseRecord
from brilliant_mqtt import heartbeat
from brilliant_mqtt import phase_veto as writer

pytestmark = pytest.mark.skipif(not sys.platform.startswith("linux"), reason="Linux tmpfs")

_SETUP = """
import os, sys
path, root, action = sys.argv[1:]
def configure(veto):
    veto._DEV = root
    veto._ROOT = os.geteuid()
    veto._independent_tmpfs = lambda fd, marker_device: True
"""

_WRITER = (
    _SETUP
    + """
import signal
from brilliant_mqtt import heartbeat
configure(heartbeat.phase_veto)
# The fake monotonic clock starts the failure chain at 100 s. The watchdog's
# origin gate (#351) only treats a dead writer's chain as inherited when it
# began before the writer's /proc start tick, so pin this writer's tick far
# after it. Otherwise a host booted less than ~100 s ago fails [crash].
real_generation = heartbeat.process_generation
heartbeat.process_generation = (
    lambda pid: '1000000000' if pid == os.getpid() else real_generation(pid)
)
for tick in range(100, 1901, 300):
    assert heartbeat.write_phase(path, 'bus', monotonic_clock=lambda: float(tick))
original = open(path, 'rb').read()
def denied(*args, **kwargs):
    raise OSError(30, 'read-only marker')
heartbeat._atomic_write = denied
heartbeat._rewrite_phase_lease = lambda *args: False
unlink = os.unlink
os.unlink = lambda name, **kwargs: denied() if name == path else unlink(name, **kwargs)
os.ftruncate = os.pwrite = denied
if action == 'rate-limited':
    assert not heartbeat.write_phase(path, 'bus', monotonic_clock=lambda: 1900.5)
assert not heartbeat.write_phase(
    path, 'pre_bus' if action == 'broker' else 'bus',
    bus_read_succeeded=action in ('success', 'rate-limited'), monotonic_clock=lambda: 1901.
)
assert (path in heartbeat._phase_leases) == (action == 'crash')
assert open(path, 'rb').read() == original
os.kill(os.getpid(), signal.SIGKILL)
"""
)

_READER = (
    _SETUP
    + """
from brilliant_bus_watchdog import health
from brilliant_bus_watchdog.run import should_reboot
configure(health.phase_veto)
age = health.bus_failure_age(path, now=1903., service_started_at=90.,
                             observer=health.BusFailureObserver())
assert age == (1803. if action == 'crash' else None), age
assert should_reboot(age=1803., stale_after=1800., bridge_active=True,
                     gateway_up=True, bus_failure_age=age) == (action == 'crash')
"""
)

_SUCCESSOR = (
    _SETUP
    + """
from brilliant_mqtt import heartbeat
configure(heartbeat.phase_veto)
for phase in ('pre_bus', 'bus'):
    assert heartbeat.write_phase(path, phase, monotonic_clock=lambda: 1904.)
assert heartbeat.read_phase_record(path).failure_started_at == (100. if action=='crash' else 1904.)
"""
)


@pytest.mark.parametrize("action", ["success", "broker", "rate-limited", "crash"])
def test_unsampled_death_restart_and_successor_history(tmp_path: Path, action: str) -> None:
    tmp_path.chmod(0o700)
    shared = tmp_path / "shm"
    shared.mkdir()
    shared.chmod(0o1777)
    phase = tmp_path / "phase"
    args = [str(phase), str(tmp_path), action]
    child = subprocess.run([sys.executable, "-c", _WRITER, *args], timeout=10)
    assert child.returncode == -signal.SIGKILL
    for script in (_READER, _READER, _SUCCESSOR):
        subprocess.run([sys.executable, "-c", script, *args], check=True, timeout=10)


@pytest.fixture
def shared(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    tmp_path.chmod(0o700)
    directory = tmp_path / "shm"
    directory.mkdir()
    directory.chmod(0o1777)
    for module in (reader, writer):
        monkeypatch.setattr(module, "_DEV", str(tmp_path))
        monkeypatch.setattr(module, "_ROOT", os.geteuid())
        monkeypatch.setattr(module, "_independent_tmpfs", lambda fd, device: True)
    return directory


def test_mount_gate_matches_pinned_device_not_mount_name(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    device = tmp_path.stat().st_dev
    number = f"{os.major(device)}:{os.minor(device)}"

    def mounts(*args: object) -> io.BytesIO:
        return io.BytesIO(contents)

    with (tmp_path / "probe").open("wb") as probe:
        for module in (reader, writer):
            contents = f"1 0 {number} / /elsewhere rw - tmpfs tmpfs rw\n".encode()
            monkeypatch.setattr(module, "open", mounts, raising=False)
            assert not module._independent_tmpfs(probe.fileno(), device)
            assert module._independent_tmpfs(probe.fileno(), device + 1)
            contents = (
                f"1 0 {number} / /dev/shm rw - ext4 disk rw\n"
                "2 0 123:456 / /dev/shm rw - tmpfs tmpfs rw\n"
            ).encode()
            assert not module._independent_tmpfs(probe.fileno(), device + 1)


def test_exact_attempt_only_across_replay_and_lost_store(shared: Path, tmp_path: Path) -> None:
    path = str(tmp_path / "phase")
    boot = heartbeat.current_boot_id()
    assert boot is not None
    record = heartbeat.PhaseRecord("bus", 2**31 - 1, "42", boot, 100.0, 1900.0, False)
    original = writer.token(path, record)
    assert writer.publish(1, original)
    for different in (
        replace(record, pid=record.pid - 1),
        replace(record, boot_id="previous"),
        replace(record, process_generation="43"),
        replace(record, failure_started_at=101.0),
        replace(record, bus_updated_at=1901.0),
    ):
        parsed = PhaseRecord.parse(different.encode())
        assert parsed is not None
        assert not reader.revoked(1, reader.token(path, parsed))
    assert not reader.revoked(1, writer.token(path + ".other", record))
    observer = health.BusFailureObserver()
    Path(path).write_text(record.encode())
    assert health.bus_failure_age(path, now=1902.0, observer=observer) is None
    (shared / writer._PRIVATE / writer._CURRENT).unlink()
    assert health.bus_failure_age(path, now=1903.0, observer=observer) is None
    Path(path).write_text(replace(record, bus_updated_at=1904.0).encode())
    assert health.bus_failure_age(path, now=1905.0, observer=observer) == 1805.0


@pytest.mark.parametrize(
    "fault", ["link", "mode", "owner", "sticky", "file-link", "fifo", "hardlink", "short", "broad"]
)
def test_untrusted_store_is_not_used_or_repaired(
    shared: Path, tmp_path: Path, fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    private = shared / writer._PRIVATE
    current = private / writer._CURRENT
    outside = tmp_path / "outside"
    data = b"a" * 32
    outside.write_bytes(data)
    outside.chmod(0o600)
    if fault == "link":
        private.symlink_to(tmp_path)
    else:
        private.mkdir(mode=0o700)
        if fault == "file-link":
            current.symlink_to(outside)
        elif fault == "fifo":
            os.mkfifo(current, mode=0o600)
        elif fault == "hardlink":
            os.link(outside, current)
        else:
            current.write_bytes(data[:-1] if fault == "short" else data)
            current.chmod(0o644 if fault == "broad" else 0o600)
            if fault == "mode":
                private.chmod(0o755)
            if fault == "sticky":
                shared.chmod(0o777)
            if fault == "owner":
                for module in (reader, writer):
                    monkeypatch.setattr(module, "_ROOT", os.geteuid() + 1)
    assert not reader.revoked(1, data)
    assert not writer.publish(1, b"b" * 32)
    assert outside.read_bytes() == data
    assert not (tmp_path / writer._CURRENT).exists()


def test_interrupted_and_contended_updates_preserve_prior_veto(
    shared: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    prior = b"a" * 32
    later = b"b" * 32
    assert writer.publish(1, prior)
    private = shared / writer._PRIVATE
    with monkeypatch.context() as patch:
        patch.setattr(os, "write", lambda fd, data: 1)
        assert not writer.publish(1, later)
    directory = os.open(private, os.O_RDONLY | os.O_DIRECTORY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        assert not writer.publish(1, later)
        assert reader.revoked(1, prior)
        assert not reader.revoked(1, later)
    finally:
        os.close(directory)
    assert writer.publish(1, later)
    assert writer.publish(1, later)
    assert reader.revoked(1, prior)
    assert reader.revoked(1, later)
    assert (private / writer._CURRENT).stat().st_size == 64
    for index in range(100):
        assert writer.publish(1, bytes([index]) * 32)
    assert list(private.iterdir()) == [private / writer._CURRENT]
    assert (private / writer._CURRENT).stat().st_size == writer.LIMIT * 32
    assert reader.revoked(1, bytes([99]) * 32)


def test_no_fallback_writes_on_same_or_readonly_storage(
    shared: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as patch:
        patch.setattr(writer, "_independent_tmpfs", lambda fd, device: False)
        assert not writer.publish(1, b"a" * 32)
    fields = list(os.statvfs(shared))
    fields[8] |= os.ST_RDONLY
    monkeypatch.setattr(os, "fstatvfs", lambda fd: os.statvfs_result(fields))
    assert not writer.publish(1, b"b" * 32)
    assert not list(shared.iterdir())


def test_veto_uses_leased_inode_not_replacement_path(shared: Path, tmp_path: Path) -> None:
    path = tmp_path / "phase"
    assert heartbeat.write_phase(str(path), "bus", monotonic_clock=lambda: 100.0)
    try:
        lease = heartbeat._phase_leases[str(path)].stream
        record = heartbeat.read_phase_record(str(path))
        assert record is not None
        path.rename(tmp_path / "original")
        other = replace(record, bus_updated_at=101.0)
        path.write_text(other.encode())
        assert heartbeat._publish_veto(str(path), lease.fileno())
        assert reader.revoked(1, writer.token(str(path), record))
        assert not reader.revoked(1, writer.token(str(path), other))
        assert health.bus_failure_age(str(tmp_path / "original"), now=110.0) == 10.0
    finally:
        heartbeat._release_phase_lease(str(path))
