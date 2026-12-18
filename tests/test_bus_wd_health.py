from __future__ import annotations

import functools
import math
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

import brilliant_bus_watchdog.health as health_mod
from brilliant_bus_watchdog.health import bus_failure_age, heartbeat_age
from brilliant_bus_watchdog.phase_record import PhaseRecord
from brilliant_bus_watchdog.run import _service_active, should_reboot
from brilliant_mqtt import heartbeat
from brilliant_mqtt.heartbeat import DEAD_WRITER_RETENTION_S, write_phase

# Child-process writers stamp the marker with the real /proc boot id and start
# tick; the tests/conftest.py stand-in cannot reach a separate interpreter.
_requires_linux_proc = pytest.mark.skipif(
    not os.path.exists("/proc/sys/kernel/random/boot_id"),
    reason="child phase writers need the Linux /proc boot/process attribution",
)

_CHILD_PHASE_WRITER = """
import sys
from brilliant_mqtt.heartbeat import write_phase

path, phase, raw_now = sys.argv[1:]
now = float(raw_now)
if phase == "bus":
    write_phase(path, "pre_bus", monotonic_clock=lambda: now)
write_phase(path, phase, monotonic_clock=lambda: now)
"""

_HELD_PHASE_WRITER = """
import sys
import time
from brilliant_mqtt.heartbeat import write_phase

path, raw_now = sys.argv[1:]
now = float(raw_now)
write_phase(path, "pre_bus", monotonic_clock=lambda: now)
write_phase(path, "bus", monotonic_clock=lambda: now)
print("ready", flush=True)
time.sleep(60.0)
"""

_ATTEMPT_HISTORY_WRITER = """
import sys
from brilliant_mqtt.heartbeat import write_phase

path = sys.argv[1]
for now in range(100, 1901, 300):
    write_phase(path, "bus", monotonic_clock=lambda: float(now))
"""

_UNARMED_PHASE_WRITER = """
import sys
from brilliant_mqtt import heartbeat

path, raw_now = sys.argv[1:]
now = float(raw_now)
heartbeat._acquire_phase_lease = lambda path, last_success_write: (_ for _ in ()).throw(
    BlockingIOError("lease unavailable")
)
assert heartbeat.write_phase(path, "pre_bus", monotonic_clock=lambda: now)
assert not heartbeat.write_phase(path, "bus", monotonic_clock=lambda: now)
"""

_FAILED_INVALIDATION_WRITER = """
import asyncio
import builtins
import os
import signal
import sys
from brilliant_mqtt import __main__ as main_mod, heartbeat
from brilliant_mqtt.config import Settings

class RecoveredBus:
    capture_generation = 0
    def on_mesh_inventory(self, callback, *, tracked_ids, want_device, can_write):
        pass
    def on_reconnect(self, callback):
        pass
    def on_change(self, callback, **kwargs):
        pass
    async def start(self):
        pass
    async def shutdown(self):
        pass

class BrokerFailure:
    def on_command(self, callback):
        pass
    def on_message(self, callback):
        pass
    async def connect(self):
        raise ConnectionError("broker refused")
    async def disconnect(self):
        pass

path = sys.argv[1]
def denied(*args, **kwargs):
    raise PermissionError("read-only phase directory")
real_open = builtins.open
def denied_update(file, mode="r", *args, **kwargs):
    if str(file) == path and mode == "r+b":
        raise PermissionError("read-only phase marker")
    return real_open(file, mode, *args, **kwargs)
def write_phase(path, phase, *, bus_read_succeeded=False):
    return heartbeat.write_phase(
        path,
        phase,
        bus_read_succeeded=bus_read_succeeded,
        monotonic_clock=lambda: 1901.0,
    )
heartbeat._atomic_write = denied
heartbeat.os.unlink = denied
heartbeat.open = denied_update
main_mod.write_phase = write_phase
main_mod.RpcBusAdapter = lambda **kwargs: RecoveredBus()
main_mod.AioMqttAdapter = lambda settings, **kwargs: BrokerFailure()
settings = Settings(
    panel="office",
    mqtt_host="broker",
    mqtt_username="user",
    mqtt_password="password",
    retained_topics_file=f"{path}.owned.json",
    bus_phase_file=path,
)
try:
    asyncio.run(main_mod._run_session(settings, None, None))
except main_mod.MqttConnectError as error:
    assert isinstance(error.__cause__, ConnectionError)
    assert str(error.__cause__) == "broker refused"
else:
    raise AssertionError("broker failure was not reached")
os.kill(os.getpid(), signal.SIGKILL)
"""


def _write_phase_in_short_lived_process(path: Path, phase: str, now: float) -> None:
    subprocess.run(
        [sys.executable, "-c", _CHILD_PHASE_WRITER, str(path), phase, str(now)],
        check=True,
    )


def _start_phase_writer(path: Path, now: float) -> subprocess.Popen[str]:
    process = subprocess.Popen(
        [sys.executable, "-c", _HELD_PHASE_WRITER, str(path), str(now)],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert process.stdout is not None
    assert process.stdout.readline().strip() == "ready"
    return process


def _service_is(state: str) -> bool:
    return _service_active(
        "brilliant-mqtt",
        run=lambda argv: SimpleNamespace(stdout=state),
    )


def test_watchdog_imports_with_only_its_deployment_tree(tmp_path: Path) -> None:
    package_root = tmp_path / "watchdog-only"
    shutil.copytree(
        Path(__file__).parents[1] / "src" / "brilliant_bus_watchdog",
        package_root / "brilliant_bus_watchdog",
    )
    script = """
import pathlib
import sys

root = pathlib.Path(sys.argv[1]).resolve()
stdlib = pathlib.Path(sys.base_prefix)
sys.path = [
    str(root),
    *(entry for entry in sys.path if entry and pathlib.Path(entry).is_relative_to(stdlib)),
]
import brilliant_bus_watchdog.health as health
import brilliant_bus_watchdog.run as run
assert pathlib.Path(health.__file__).is_relative_to(root)
assert pathlib.Path(run.__file__).is_relative_to(root)
"""

    subprocess.run(
        [sys.executable, "-I", "-c", script, str(package_root)],
        check=True,
        cwd=tmp_path,
    )


def test_fresh(tmp_path: Path) -> None:
    p = tmp_path / "hb"
    p.write_text("100.0")
    assert heartbeat_age(str(p), now=130.0, started_at=0.0) == 30.0


def test_stale(tmp_path: Path) -> None:
    p = tmp_path / "hb"
    p.write_text("100.0")
    assert heartbeat_age(str(p), now=2000.0, started_at=0.0) == 1900.0


def test_missing_file_measures_from_start(tmp_path: Path) -> None:
    # no file: age is now - started_at, so a never-seen heartbeat only ages
    # relative to the watchdog's own start (not epoch 0)
    assert heartbeat_age(str(tmp_path / "nope"), now=500.0, started_at=200.0) == 300.0


def test_unparsable_measures_from_start(tmp_path: Path) -> None:
    p = tmp_path / "hb"
    p.write_text("garbage")
    assert heartbeat_age(str(p), now=500.0, started_at=200.0) == 300.0


@pytest.mark.parametrize(
    ("contents", "directory"),
    [
        (None, False),
        (None, True),
        ("pre_bus", False),
        (f"pre_bus {os.getpid()}", False),
        ("bus", False),
        ("bus unavailable", False),
        ("bus 0", False),
        (f" bus {os.getpid()}\n", False),
    ],
)
def test_bus_failure_age_fails_closed(
    tmp_path: Path,
    contents: str | None,
    directory: bool,
) -> None:
    phase = tmp_path / "bus-phase"
    if directory:
        phase.mkdir()
    elif contents is not None:
        phase.write_text(contents, encoding="utf-8")

    assert bus_failure_age(str(phase), now=100.0) is None


def test_bus_failure_age_accepts_live_generation_with_active_lease(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)

    assert bus_failure_age(str(phase), now=100.0) == 0.0


@_requires_linux_proc
def test_killed_bus_writers_qualify_during_service_restart_backoff(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    samples = [100.0 + 299.0 * index for index in range(8)]

    decisions: list[bool] = []
    for now in samples:
        process = _start_phase_writer(phase, now)
        try:
            service_started_at = now - 1.0
            assert (
                bus_failure_age(
                    str(phase),
                    now=now,
                    service_started_at=service_started_at,
                )
                == now - samples[0]
            )
            process.kill()
            assert process.wait(timeout=5.0) == -signal.SIGKILL
            failure_age = bus_failure_age(
                str(phase),
                now=now,
                service_started_at=service_started_at,
            )
            decisions.append(
                should_reboot(
                    age=2200.0,
                    stale_after=1800.0,
                    bridge_active=_service_is("activating"),
                    gateway_up=True,
                    bus_failure_age=failure_age,
                )
            )
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5.0)

    assert decisions[:-1] == [False] * 7
    assert (
        bus_failure_age(
            str(phase),
            now=samples[-1],
            service_started_at=samples[-1] - 1.0,
        )
        == samples[-1] - samples[0]
    )
    assert decisions[-1] is True
    assert not should_reboot(
        age=2200.0,
        stale_after=1800.0,
        bridge_active=_service_is("inactive"),
        gateway_up=True,
        bus_failure_age=bus_failure_age(
            str(phase),
            now=samples[-1],
            service_started_at=samples[-1] - 1.0,
        ),
    )


def test_dead_pre_bus_writers_never_attribute_broker_only_startup(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    _write_phase_in_short_lived_process(phase, "bus", 100.0)
    for now in (200.0, 300.0, 400.0):
        _write_phase_in_short_lived_process(phase, "pre_bus", now)

    failure_age = bus_failure_age(str(phase), now=400.0)
    assert failure_age is None
    assert not should_reboot(
        age=1900.0,
        stale_after=1800.0,
        bridge_active=_service_is("activating"),
        gateway_up=True,
        bus_failure_age=failure_age,
    )


@_requires_linux_proc
def test_dead_unarmed_writers_do_not_pass_history_to_a_healthy_handshake(
    tmp_path: Path,
) -> None:
    phase = tmp_path / "bus-phase"
    for now in (100.0, 400.0, 700.0, 1000.0, 1300.0, 1600.0):
        subprocess.run(
            [sys.executable, "-c", _UNARMED_PHASE_WRITER, str(phase), str(now)],
            check=True,
        )

    write_phase(str(phase), "pre_bus", monotonic_clock=lambda: 1900.0)
    assert write_phase(str(phase), "bus", monotonic_clock=lambda: 1900.0)
    failure_age = bus_failure_age(str(phase), now=1900.0)

    assert failure_age == 0.0
    assert not should_reboot(
        age=1900.0,
        stale_after=1800.0,
        bridge_active=True,
        gateway_up=True,
        bus_failure_age=failure_age,
    )


@_requires_linux_proc
def test_dead_bus_record_expires_after_its_service_generation_window(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    _write_phase_in_short_lived_process(phase, "bus", 100.0)

    inside = DEAD_WRITER_RETENTION_S - 1.0
    outside = DEAD_WRITER_RETENTION_S + 1.0
    assert bus_failure_age(str(phase), now=100.0 + inside) == inside
    assert bus_failure_age(str(phase), now=100.0 + outside) is None


def test_bus_record_from_an_earlier_boot_is_rejected(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    parts = phase.read_text(encoding="utf-8").split()
    parts[4] = "earlier-boot"
    phase.write_text(" ".join(parts), encoding="utf-8")

    assert bus_failure_age(str(phase), now=1900.0) is None


def test_bus_record_from_an_earlier_process_generation_is_rejected(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    parts = phase.read_text(encoding="utf-8").split()
    parts[3] = str(int(parts[3]) + 1)
    phase.write_text(" ".join(parts), encoding="utf-8")

    assert bus_failure_age(str(phase), now=200.0) is None

    write_phase(str(phase), "pre_bus", monotonic_clock=lambda: 200.0)
    write_phase(str(phase), "bus", monotonic_clock=lambda: 200.0)
    failure_age = bus_failure_age(str(phase), now=200.0)
    assert failure_age == 0.0
    assert not should_reboot(
        age=100.0,
        stale_after=50.0,
        bridge_active=True,
        gateway_up=True,
        bus_failure_age=failure_age,
    )


def test_failed_invalidation_stays_revoked_after_writer_death(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    subprocess.run(
        [sys.executable, "-c", _ATTEMPT_HISTORY_WRITER, str(phase)],
        check=True,
    )
    process = subprocess.run(
        [sys.executable, "-c", _FAILED_INVALIDATION_WRITER, str(phase)],
        check=False,
    )
    assert process.returncode == -signal.SIGKILL

    failure_age = bus_failure_age(
        str(phase),
        now=1901.0,
        service_started_at=1901.0,
    )
    assert failure_age is None
    assert not should_reboot(
        age=1801.0,
        stale_after=1800.0,
        bridge_active=_service_is("activating"),
        gateway_up=True,
        bus_failure_age=failure_age,
    )


def test_unknown_live_process_generation_does_not_count_as_writer_death(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    phase = tmp_path / "bus-phase"
    boot_id = heartbeat.current_boot_id()
    generation = heartbeat.process_generation(os.getpid())
    assert boot_id is not None
    assert generation is not None
    phase.write_text(
        f"v2 bus {os.getpid()} {generation} {boot_id} 100.0 100.0 attempt",
        encoding="utf-8",
    )
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)

    assert bus_failure_age(str(phase), now=200.0) is None


def test_live_writer_with_unknown_generation_is_not_inherited(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    phase = tmp_path / "bus-phase"
    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        boot_id = heartbeat.current_boot_id()
        generation = heartbeat.process_generation(process.pid)
        assert boot_id is not None
        assert generation is not None
        phase.write_text(
            f"v2 bus {process.pid} {generation} {boot_id} 100.0 100.0 attempt",
            encoding="utf-8",
        )
        real_process_generation = heartbeat.process_generation

        def _generation(pid: int) -> str | None:
            return None if pid == process.pid else real_process_generation(pid)

        monkeypatch.setattr(heartbeat, "process_generation", _generation)
        write_phase(str(phase), "pre_bus", monotonic_clock=lambda: 200.0)
        write_phase(str(phase), "bus", monotonic_clock=lambda: 200.0)

        assert bus_failure_age(str(phase), now=200.0) == 0.0
    finally:
        process.kill()
        process.wait(timeout=5.0)


@pytest.mark.parametrize("pid", [1, 0, -1])
def test_bus_failure_age_fails_closed_on_pid_le_one(tmp_path: Path, pid: int) -> None:
    """A marker naming pid <= 1 must read as unconfirmed. pid 1 (init) always
    exists, so a torn/truncated ``bus 1`` marker would otherwise read as
    confirmed forever and suppress reboots indefinitely (fail-open). pid 0 and
    negative pids would target a process group rather than an individual
    writer, so they are rejected too."""
    phase = tmp_path / "bus-phase"
    phase.write_text(f"bus {pid}", encoding="utf-8")

    assert bus_failure_age(str(phase), now=100.0) is None


def test_legacy_dead_writer_marker_fails_closed(tmp_path: Path) -> None:
    """A leftover ``bus <pid>`` whose pid is no live process (a dead or reverted
    writer, whose tmpfs marker survives until the next reboot) must read as
    unconfirmed — not as a live confirmed bus."""
    phase = tmp_path / "bus-phase"
    dead_pid = 2**31 - 1  # far beyond /proc/sys/kernel/pid_max: no such process
    phase.write_text(f"bus {dead_pid}", encoding="utf-8")

    assert bus_failure_age(str(phase), now=100.0) is None


@pytest.mark.parametrize("pid", [2**31, 2**64])
def test_bus_failure_age_fails_closed_on_out_of_range_pid(tmp_path: Path, pid: int) -> None:
    """A pid outside Linux's signed ``pid_t`` range cannot identify a writer."""
    phase = tmp_path / "bus-phase"
    boot_id = heartbeat.current_boot_id()
    assert boot_id is not None
    phase.write_text(f"v2 bus {pid} 1 {boot_id} 100.0 100.0 attempt", encoding="utf-8")

    assert bus_failure_age(str(phase), now=100.0) is None


def test_bus_failure_age_fails_closed_on_invalid_utf8(tmp_path: Path) -> None:
    """Invalid UTF-8 bytes raise UnicodeDecodeError (a UnicodeError, NOT an
    OSError). bus_failure_age must fail closed rather than let that kill the
    watchdog run.py loop."""
    phase = tmp_path / "bus-phase"
    phase.write_bytes(b"\xff\xfe bus")  # not decodable as UTF-8

    assert bus_failure_age(str(phase), now=100.0) is None


def test_observed_live_release_remains_revoked_after_death(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    observer = health_mod.BusFailureObserver()
    assert bus_failure_age(str(phase), now=150.0, observer=observer) == 50.0
    heartbeat._release_phase_lease(str(phase))
    assert bus_failure_age(str(phase), now=200.0, observer=observer) is None
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
    monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)
    assert bus_failure_age(str(phase), now=250.0, observer=observer) is None


def test_revoked_generation_requires_observed_fresh_lease_to_rearm(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    assert bus_failure_age(str(phase), now=125.0, observer=observer) == 25.0
    heartbeat._release_phase_lease(str(phase))
    assert bus_failure_age(str(phase), now=150.0, observer=observer) is None
    write_phase(str(phase), "bus", monotonic_clock=lambda: 200.0)
    assert bus_failure_age(str(phase), now=210.0, observer=observer) == 110.0
    heartbeat._release_phase_lease(str(phase))
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
    monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)
    assert bus_failure_age(str(phase), now=250.0, observer=observer) == 150.0


def test_unobserved_release_is_indistinguishable_from_native_crash(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    assert bus_failure_age(str(phase), now=150.0, observer=observer) == 50.0
    heartbeat._release_phase_lease(str(phase))
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
    monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)
    assert bus_failure_age(str(phase), now=250.0, observer=observer) == 150.0


def test_replacement_inode_does_not_prove_original_lease_release(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    assert bus_failure_age(str(phase), now=150.0, observer=observer) == 50.0
    replacement = tmp_path / "replacement"
    replacement.write_text(phase.read_text())
    replacement.replace(phase)
    assert bus_failure_age(str(phase), now=200.0, observer=observer) is None
    heartbeat._release_phase_lease(str(phase))
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
    monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)
    assert bus_failure_age(str(phase), now=250.0, observer=observer) == 150.0


def test_first_unleased_observation_does_not_prove_a_lease_release(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    heartbeat._release_phase_lease(str(phase))
    assert bus_failure_age(str(phase), now=200.0, observer=observer) is None
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
    monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)
    assert bus_failure_age(str(phase), now=250.0, observer=observer) == 150.0


@_requires_linux_proc
@pytest.mark.parametrize("revocation", ["truncate", "overwrite", "refused"])
@pytest.mark.parametrize("recovered", [False, True])
@pytest.mark.parametrize("sample_release", [True, False], ids=["sampled", "unsampled"])
@pytest.mark.parametrize("chain", ["inherited", "originated"])
def test_readonly_writer_release_sample_distinguishes_recovery_from_crashloop(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    recovered: bool,
    revocation: str,
    sample_release: bool,
    chain: str,
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    if chain == "originated":
        # The writer started (at 50) before its own chain (at 100): no
        # earlier generation died during this failure.
        monkeypatch.setattr(health_mod, "_writer_start_bound", lambda record: 50.0)
    writer = """
import sys
from brilliant_mqtt import heartbeat
path = sys.argv[1]
recovered = sys.argv[2] == "True"
revocation = sys.argv[3]
heartbeat.phase_veto._DEV = "/nonexistent"
for now in range(100, 1901, 300):
    assert heartbeat.write_phase(path, "bus", monotonic_clock=lambda: float(now))
print("leased", flush=True)
input()
def readonly(*args, **kwargs):
    raise OSError("read-only filesystem")
heartbeat._atomic_write = readonly
heartbeat._rewrite_phase_lease = lambda path, text: False
heartbeat.os.unlink = readonly
if revocation != "truncate":
    heartbeat.os.ftruncate = readonly
if revocation == "refused":
    heartbeat.os.pwrite = readonly
assert not heartbeat.write_phase(
    path, "bus", bus_read_succeeded=recovered, monotonic_clock=lambda: 1901.0
)
print("failed-write", flush=True)
input()
"""
    with subprocess.Popen(
        [sys.executable, "-c", writer, str(phase), str(recovered), revocation],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        try:
            assert process.stdout.readline().strip() == "leased"
            assert bus_failure_age(str(phase), now=1900.0, observer=observer) == 1800.0
            original = phase.read_bytes()
            process.stdin.write("recover\n")
            process.stdin.flush()
            assert process.stdout.readline().strip() == "failed-write"
            revoked = recovered and revocation != "refused"
            if revoked:
                assert heartbeat.read_phase_record(str(phase)) is None
            else:
                assert phase.read_bytes() == original
            if sample_release:
                age = bus_failure_age(str(phase), now=1901.0, observer=observer)
                assert age == (None if recovered else 1801.0)
                process.stdin.write("exit\n")
                process.stdin.flush()
                assert process.wait(timeout=10) == 0
            else:
                # No poll between the failed update and death in either history.
                process.kill()
                assert process.wait(timeout=10) == -signal.SIGKILL
            if not revoked:
                assert phase.read_bytes() == original

            # A watchdog starting while storage is still read-only rejects
            # both histories and remembers that observation across a remount.
            saw_read_only = health_mod.BusFailureObserver()
            with monkeypatch.context() as storage_patch:
                _report_marker_storage_read_only(storage_patch)
                assert bus_failure_age(str(phase), now=1902.0, observer=saw_read_only) is None
            assert bus_failure_age(str(phase), now=1903.0, observer=saw_read_only) is None

            # On writable storage, without either form of revocation, an
            # inherited chain leaves exactly the evidence required by #133.
            # A writer that originated its chain died once: not a crash loop.
            rejected = chain == "originated" or revoked or (sample_release and recovered)
            age = bus_failure_age(
                str(phase), now=1903.0, service_started_at=90.0, observer=observer
            )
            assert age == (None if rejected else 1803.0)
            assert (
                should_reboot(
                    age=1803.0,
                    stale_after=1800.0,
                    bridge_active=True,
                    gateway_up=True,
                    bus_failure_age=age,
                )
                is not rejected
            )
            # A restart after the remount loses both in-memory observations;
            # the originated-chain rejection needs no memory.
            assert bus_failure_age(
                str(phase), now=1903.0, observer=health_mod.BusFailureObserver()
            ) == (None if revoked or chain == "originated" else 1803.0)
            assert (
                bus_failure_age(
                    str(phase), now=1900.0 + DEAD_WRITER_RETENTION_S + 1.0, observer=observer
                )
                is None
            )
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)


@pytest.mark.parametrize("intermediate", ["missing", "malformed", "changed-dead-record"])
def test_revocation_survives_gaps_and_unobserved_record_changes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, intermediate: str
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    assert bus_failure_age(str(phase), now=150.0, observer=observer) == 50.0
    heartbeat._release_phase_lease(str(phase))
    assert bus_failure_age(str(phase), now=200.0, observer=observer) is None
    original = phase.read_text()
    if intermediate == "missing":
        phase.unlink()
    elif intermediate == "malformed":
        phase.write_text("broken")
    else:
        parts = original.split()
        parts[6] = "210.0"
        original = " ".join(parts)
    if intermediate != "changed-dead-record":
        assert bus_failure_age(str(phase), now=210.0, observer=observer) is None
    phase.write_text(original)
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
    monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)
    assert bus_failure_age(str(phase), now=250.0, observer=observer) is None


def test_writer_dying_after_unleased_read_cannot_prove_live_release(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    assert bus_failure_age(str(phase), now=150.0, observer=observer) == 50.0
    heartbeat._release_phase_lease(str(phase))
    real_read = health_mod._read_phase_record_and_lease

    def read_then_die(
        path: str,
    ) -> tuple[PhaseRecord | None, bool, tuple[int, int] | None, bool]:
        sample = real_read(path)
        monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
        monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)
        return sample

    monkeypatch.setattr(health_mod, "_read_phase_record_and_lease", read_then_die)
    assert bus_failure_age(str(phase), now=200.0, observer=observer) == 100.0


@_requires_linux_proc
def test_zombie_writer_cannot_be_mistaken_for_live_lease_revocation(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    process = _start_phase_writer(phase, 100.0)
    try:
        assert bus_failure_age(str(phase), now=150.0, observer=observer) == 50.0
        process.kill()
        # Wait for death without reaping: /proc still exposes the old generation
        # while the kernel has already released its flock.
        os.waitid(os.P_PID, process.pid, os.WEXITED | os.WNOWAIT)
        assert bus_failure_age(str(phase), now=200.0, observer=observer) is None
        process.wait(timeout=10)
        assert bus_failure_age(str(phase), now=250.0, observer=observer) == 150.0
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=10)
        assert process.stdout is not None
        process.stdout.close()


@_requires_linux_proc
def test_exiting_writer_generation_is_not_live_release_evidence(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from io import StringIO

    from brilliant_bus_watchdog.phase_record import process_generation

    stat = Path(f"/proc/{os.getpid()}/stat").read_text()
    command_end = stat.rfind(")")
    fields = stat[command_end + 1 :].split()
    fields[0] = "R"
    # Linux sets PF_EXITING before exit_files releases flock, before state Z.
    fields[6] = str(int(fields[6]) | 0x00000004)
    exiting_stat = stat[: command_end + 1] + " " + " ".join(fields)
    monkeypatch.setattr(
        "brilliant_bus_watchdog.phase_record.open",
        lambda *args, **kwargs: StringIO(exiting_stat),
        raising=False,
    )
    assert process_generation(os.getpid()) is None


def _report_marker_storage_read_only(monkeypatch: pytest.MonkeyPatch) -> None:
    real_fstatvfs = os.fstatvfs

    def _read_only_fstatvfs(fd: int) -> os.statvfs_result:
        fields = list(real_fstatvfs(fd))
        fields[8] |= os.ST_RDONLY
        return os.statvfs_result(fields)

    monkeypatch.setattr(os, "fstatvfs", _read_only_fstatvfs)


def _report_marker_storage_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    def _failing_fstatvfs(fd: int) -> os.statvfs_result:
        os.fstat(fd)  # The storage query must use an open descriptor.
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(os, "fstatvfs", _failing_fstatvfs)


@_requires_linux_proc
def test_dead_writer_attempt_on_read_only_marker_storage_is_not_evidence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    _write_phase_in_short_lived_process(phase, "bus", 100.0)
    assert bus_failure_age(str(phase), now=150.0) == 50.0
    assert bus_failure_age(str(phase), now=150.0, observer=health_mod.BusFailureObserver()) == 50.0

    _report_marker_storage_read_only(monkeypatch)

    assert bus_failure_age(str(phase), now=150.0) is None
    assert bus_failure_age(str(phase), now=150.0, observer=health_mod.BusFailureObserver()) is None


@_requires_linux_proc
def test_unknown_marker_storage_writability_rejects_dead_writer_evidence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    _write_phase_in_short_lived_process(phase, "bus", 100.0)
    assert bus_failure_age(str(phase), now=150.0) == 50.0

    _report_marker_storage_unknown(monkeypatch)

    assert bus_failure_age(str(phase), now=150.0) is None


@pytest.mark.parametrize("storage", ["read-only", "unknown"])
def test_live_leased_writer_on_unwritable_marker_storage_still_counts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, storage: str
) -> None:
    phase = tmp_path / "bus-phase"
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    if storage == "read-only":
        _report_marker_storage_read_only(monkeypatch)
    else:
        _report_marker_storage_unknown(monkeypatch)

    assert bus_failure_age(str(phase), now=150.0) == 50.0
    assert bus_failure_age(str(phase), now=150.0, observer=health_mod.BusFailureObserver()) == 50.0


@pytest.mark.parametrize("swap", ["path", "symlink"])
def test_storage_sample_follows_record_descriptor_despite_swap_before_pid_check(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, swap: str
) -> None:
    original = tmp_path / "original"
    replacement = tmp_path / "replacement"
    phase = tmp_path / "bus-phase"
    boot_id = heartbeat.current_boot_id()
    assert boot_id is not None
    original.write_text(f"v2 bus {2**31 - 1} 1 {boot_id} 100.0 1910.0 attempt")
    replacement.write_text("not a phase marker")
    if swap == "symlink":
        phase.symlink_to(original)
    else:
        original.replace(phase)
    original_stat = phase.stat()
    real_fstatvfs = os.fstatvfs

    def storage_flags(fd: int) -> os.statvfs_result:
        stat = os.fstat(fd)
        fields = list(real_fstatvfs(fd))
        if (stat.st_dev, stat.st_ino) == (original_stat.st_dev, original_stat.st_ino):
            fields[8] |= os.ST_RDONLY
        return os.statvfs_result(fields)

    def swap_before_pid_check(pid: int) -> str | None:
        assert pid == 2**31 - 1
        if swap == "symlink":
            phase.unlink()
            phase.symlink_to(replacement)
        else:
            replacement.replace(phase)
        return None

    monkeypatch.setattr(os, "fstatvfs", storage_flags)
    monkeypatch.setattr(health_mod, "process_generation", swap_before_pid_check)
    age = bus_failure_age(
        str(phase), now=1911.0, service_started_at=500.0, observer=health_mod.BusFailureObserver()
    )
    assert phase.read_text() == "not a phase marker"
    assert age is None
    assert not should_reboot(
        age=1900.0, bridge_active=True, gateway_up=True, bus_failure_age=age, stale_after=1800.0
    )


@pytest.mark.parametrize("storage", ["read-only", "unknown"])
@pytest.mark.parametrize("intermediate", ["unchanged", "missing", "malformed", "copied", "changed"])
def test_disqualified_dead_record_stays_rejected_after_storage_becomes_writable(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, storage: str, intermediate: str
) -> None:
    phase = tmp_path / "bus-phase"
    boot_id = heartbeat.current_boot_id()
    assert boot_id is not None
    original = f"v2 bus {2**31 - 1} 1 {boot_id} 100.0 1910.0 attempt"
    phase.write_text(original)
    observer = health_mod.BusFailureObserver()
    assert bus_failure_age(str(phase), now=1911.0, observer=observer) == 1811.0
    with monkeypatch.context() as storage_patch:
        if storage == "read-only":
            _report_marker_storage_read_only(storage_patch)
        else:
            _report_marker_storage_unknown(storage_patch)
        assert bus_failure_age(str(phase), now=1911.0, observer=observer) is None

    if intermediate == "missing":
        phase.unlink()
    elif intermediate == "malformed":
        phase.write_text("broken")
    elif intermediate == "copied":
        replacement = tmp_path / "replacement"
        replacement.write_text(original)
        replacement.replace(phase)
    elif intermediate == "changed":
        original = original.replace("1910.0", "1912.0")
        phase.write_text(original)
    if intermediate in ("missing", "malformed"):
        assert bus_failure_age(str(phase), now=1912.0, observer=observer) is None
        phase.write_text(original)

    age = bus_failure_age(str(phase), now=1913.0, observer=observer)
    assert age is None
    assert not should_reboot(
        age=1900.0, bridge_active=True, gateway_up=True, bus_failure_age=age, stale_after=1800.0
    )


@_requires_linux_proc
@pytest.mark.parametrize("storage", ["read-only", "unknown"])
def test_fresh_rw_crash_evidence_survives_prior_storage_disqualification(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, storage: str
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    _write_phase_in_short_lived_process(phase, "bus", 100.0)
    with monkeypatch.context() as storage_patch:
        if storage == "read-only":
            _report_marker_storage_read_only(storage_patch)
        else:
            _report_marker_storage_unknown(storage_patch)
        assert bus_failure_age(str(phase), now=150.0, observer=observer) is None

    _write_phase_in_short_lived_process(phase, "bus", 200.0)
    assert bus_failure_age(str(phase), now=250.0, observer=observer) == 150.0


@pytest.mark.parametrize("storage", ["read-only", "unknown"])
def test_fresh_live_lease_rearms_storage_disqualified_generation(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, storage: str
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    write_phase(str(phase), "bus", monotonic_clock=lambda: 100.0)
    heartbeat._release_phase_lease(str(phase))
    with monkeypatch.context() as dead_patch:
        dead_patch.setattr(health_mod, "process_generation", lambda pid: None)
        dead_patch.setattr(health_mod, "process_is_absent", lambda pid: True)
        if storage == "read-only":
            _report_marker_storage_read_only(dead_patch)
        else:
            _report_marker_storage_unknown(dead_patch)
        assert bus_failure_age(str(phase), now=150.0, observer=observer) is None

    write_phase(str(phase), "bus", monotonic_clock=lambda: 200.0)
    assert bus_failure_age(str(phase), now=210.0, observer=observer) == 110.0
    heartbeat._release_phase_lease(str(phase))
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
    monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)
    assert bus_failure_age(str(phase), now=250.0, observer=observer) == 150.0


@_requires_linux_proc
@pytest.mark.parametrize("storage", ["writable", "read-only", "unknown"])
@pytest.mark.parametrize(
    "fresh_evidence",
    [
        "none",
        "unchanged-live-rw",
        "changed-live-unsafe",
        "changed-live-rw",
        "changed-dead-rw",
        "older-copy-then-unchanged-live-rw",
        "changed-live-rw-then-rollback",
    ],
)
def test_live_storage_sample_controls_later_dead_attribution(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, storage: str, fresh_evidence: str
) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    writer = """
import shutil
import sys
from brilliant_mqtt import heartbeat

path = sys.argv[1]
heartbeat.phase_veto._DEV = "/nonexistent"
for now in (100., 400., 700., 1000., 1300., 1600., 1898.):
    assert heartbeat.write_phase(path, "bus", monotonic_clock=lambda: now)
    if now == 1600.:
        shutil.copyfile(path, path + ".older")
print("ready", flush=True)
if input() == "refresh":
    assert heartbeat.write_phase(path, "bus", monotonic_clock=lambda: 1899.25)
    print("refreshed", flush=True)
    input()
def readonly(*args, **kwargs):
    raise OSError(30, "read-only filesystem")
heartbeat._atomic_write = readonly
heartbeat._rewrite_phase_lease = lambda path, text: False
heartbeat.os.unlink = readonly
heartbeat.os.ftruncate = readonly
heartbeat.os.pwrite = readonly
assert not heartbeat.write_phase(
    path, "bus", bus_read_succeeded=True, monotonic_clock=lambda: 1899.5
)
"""
    with subprocess.Popen(
        [sys.executable, "-c", writer, str(phase)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        assert process.stdin is not None
        assert process.stdout is not None
        try:
            assert process.stdout.readline().strip() == "ready"
            with monkeypatch.context() as storage_patch:
                if storage == "read-only":
                    _report_marker_storage_read_only(storage_patch)
                elif storage == "unknown":
                    _report_marker_storage_unknown(storage_patch)
                for now in (1899.0, 1899.1):
                    assert bus_failure_age(
                        str(phase), now=now, service_started_at=90.0, observer=observer
                    ) == pytest.approx(now - 100.0)
                if fresh_evidence == "older-copy-then-unchanged-live-rw":
                    leased = phase.rename(tmp_path / "leased")
                    phase.with_suffix(".older").replace(phase)
                    assert bus_failure_age(str(phase), now=1899.2, observer=observer) is None
                    leased.replace(phase)
                if fresh_evidence == "changed-live-unsafe":
                    process.stdin.write("refresh\n")
                    process.stdin.flush()
                    assert process.stdout.readline().strip() == "refreshed"
                    assert bus_failure_age(str(phase), now=1899.25, observer=observer) == 1799.25
            unsafe_record = phase.read_bytes()
            if fresh_evidence in ("changed-live-rw", "changed-live-rw-then-rollback"):
                process.stdin.write("refresh\n")
                process.stdin.flush()
                assert process.stdout.readline().strip() == "refreshed"
            if fresh_evidence in (
                "changed-live-rw",
                "changed-live-rw-then-rollback",
                "unchanged-live-rw",
                "older-copy-then-unchanged-live-rw",
            ):
                assert bus_failure_age(str(phase), now=1899.25, observer=observer) == 1799.25
            original = phase.read_bytes()
            process.communicate("recover\n", timeout=10)
            assert process.returncode == 0
            assert phase.read_bytes() == original
            if fresh_evidence == "changed-dead-rw":
                phase.write_bytes(original.replace(b"1898.0", b"1899.25"))
            if fresh_evidence == "changed-live-rw-then-rollback":
                assert unsafe_record != original
                phase.write_bytes(unsafe_record)
            age = bus_failure_age(
                str(phase), now=1901.0, service_started_at=90.0, observer=observer
            )
            qualifies = storage == "writable" or fresh_evidence == "changed-live-rw"
            assert age == (1801.0 if qualifies else None)
            assert (
                should_reboot(
                    age=1801.0,
                    bridge_active=True,
                    gateway_up=True,
                    bus_failure_age=age,
                    stale_after=1800.0,
                )
                is qualifies
            )
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


@_requires_linux_proc
def test_observed_live_writable_writer_still_qualifies_after_genuine_crash(tmp_path: Path) -> None:
    phase = tmp_path / "bus-phase"
    observer = health_mod.BusFailureObserver()
    process = _start_phase_writer(phase, 100.0)
    try:
        assert bus_failure_age(str(phase), now=150.0, observer=observer) == 50.0
        process.kill()
        assert process.wait(timeout=10) == -signal.SIGKILL
        assert bus_failure_age(str(phase), now=200.0, observer=observer) == 100.0
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(timeout=10)
        assert process.stdout is not None
        process.stdout.close()


# --- #143: dead-writer evidence must come from a crash loop ------------------

_REAL_CLOCK_ATTEMPT_WRITER = """
import sys
from brilliant_mqtt.heartbeat import write_phase

path = sys.argv[1]
assert write_phase(path, "pre_bus")
assert write_phase(path, "bus")
"""


def _writers_started_at_their_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fake-clock records: read each writer generation as its start second."""
    monkeypatch.setattr(
        health_mod, "_writer_start_bound", lambda record: float(record.process_generation)
    )


@_requires_linux_proc
@pytest.mark.real_writer_start
def test_dead_writer_qualifies_only_after_inheriting_its_failure_chain(tmp_path: Path) -> None:
    """Real start ticks and CLOCK_MONOTONIC: one death is not a loop; two are."""
    phase = tmp_path / "bus-phase"
    subprocess.run([sys.executable, "-c", _REAL_CLOCK_ATTEMPT_WRITER, str(phase)], check=True)
    originated = heartbeat.read_phase_record(str(phase))
    assert originated is not None
    assert originated.failure_started_at is not None
    now = time.monotonic()
    assert bus_failure_age(str(phase), now=now) is None
    assert bus_failure_age(str(phase), now=now, observer=health_mod.BusFailureObserver()) is None

    subprocess.run([sys.executable, "-c", _REAL_CLOCK_ATTEMPT_WRITER, str(phase)], check=True)
    inherited = heartbeat.read_phase_record(str(phase))
    assert inherited is not None
    assert (inherited.pid, inherited.process_generation) != (
        originated.pid,
        originated.process_generation,
    )
    assert inherited.failure_started_at == originated.failure_started_at
    now = time.monotonic()
    expected = now - originated.failure_started_at
    assert bus_failure_age(str(phase), now=now) == pytest.approx(expected)
    assert bus_failure_age(
        str(phase), now=now, observer=health_mod.BusFailureObserver()
    ) == pytest.approx(expected)


def test_crash_loop_seen_only_in_restart_gaps_still_qualifies(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    boot_id = heartbeat.current_boot_id()
    assert boot_id is not None
    _writers_started_at_their_generation(monkeypatch)
    observer = health_mod.BusFailureObserver()

    # The chain's originator started at 50, failed from 100 and died at 1890.
    phase.write_text(f"v2 bus {2**31 - 1} 50 {boot_id} 100.0 1890.0 attempt")
    age = bus_failure_age(str(phase), now=1893.0, service_started_at=40.0, observer=observer)
    assert age is None
    assert not should_reboot(
        age=1893.0, bridge_active=True, gateway_up=True, bus_failure_age=age, stale_after=1800.0
    )

    # Its successor started at 1895, inside the chain, so it inherited the
    # chain; it died during its own bus attempt. That is the #133 loop.
    phase.write_text(f"v2 bus {2**31 - 2} 1895 {boot_id} 100.0 1898.0 attempt")
    for sample_observer in (observer, health_mod.BusFailureObserver(), None):
        age = bus_failure_age(
            str(phase), now=1901.0, service_started_at=1895.0, observer=sample_observer
        )
        assert age == 1801.0
    assert should_reboot(
        age=1901.0, bridge_active=True, gateway_up=True, bus_failure_age=age, stale_after=1800.0
    )


@pytest.mark.parametrize(
    ("chain", "writer_started_at"),
    [("originated", 50.0), ("inherited", math.inf)],
)
def test_unsampled_recovered_writer_rejected_only_when_it_originated_the_chain(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, chain: str, writer_started_at: float
) -> None:
    """The #143 shape: leased attempt, unrecorded recovery, unsampled release, death."""
    phase = tmp_path / "bus-phase"
    monkeypatch.setattr(health_mod, "_writer_start_bound", lambda record: writer_started_at)
    observer = health_mod.BusFailureObserver()
    for attempt_at in (100.0, 400.0, 700.0, 1000.0, 1300.0, 1600.0, 1898.0):
        assert write_phase(str(phase), "bus", monotonic_clock=functools.partial(float, attempt_at))
    # A live leased writer counts whichever generation started its chain.
    assert bus_failure_age(str(phase), now=1900.0, observer=observer) == 1800.0
    # Recovery could not rewrite, unlink, truncate, overwrite or veto the marker.
    heartbeat._release_phase_lease(str(phase))
    monkeypatch.setattr(health_mod, "process_generation", lambda pid: None)
    monkeypatch.setattr(health_mod, "process_is_absent", lambda pid: True)
    age = bus_failure_age(str(phase), now=1901.0, observer=observer)
    restarted = bus_failure_age(str(phase), now=1901.0, observer=health_mod.BusFailureObserver())
    expected = None if chain == "originated" else 1801.0
    assert (age, restarted) == (expected, expected)
    assert should_reboot(
        age=1901.0, bridge_active=True, gateway_up=True, bus_failure_age=age, stale_after=1800.0
    ) is (chain == "inherited")


@pytest.mark.real_writer_start
def test_unknown_clock_tick_rate_preserves_dead_writer_evidence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    phase = tmp_path / "bus-phase"
    boot_id = heartbeat.current_boot_id()
    assert boot_id is not None
    # Start tick 1 is a writer that started at boot, long before its chain.
    phase.write_text(f"v2 bus {2**31 - 1} 1 {boot_id} 100.0 1890.0 attempt")
    assert bus_failure_age(str(phase), now=1893.0) is None

    def no_tick_rate(name: str | int) -> int:
        raise ValueError(name)

    monkeypatch.setattr(os, "sysconf", no_tick_rate)
    # Unknown cannot prove a single death; the pre-narrowing decision stands.
    assert bus_failure_age(str(phase), now=1893.0) == 1793.0


@pytest.mark.real_writer_start
@pytest.mark.parametrize("digits", [400, 4301], ids=["float-overflow", "int-digit-limit"])
def test_oversized_writer_generation_never_raises(tmp_path: Path, digits: int) -> None:
    phase = tmp_path / "bus-phase"
    boot_id = heartbeat.current_boot_id()
    assert boot_id is not None
    phase.write_text(f"v2 bus {2**31 - 1} {'9' * digits} {boot_id} 100.0 1890.0 attempt")
    # No float can hold that start bound; unknown keeps the earlier decision.
    assert bus_failure_age(str(phase), now=1893.0) == 1793.0
