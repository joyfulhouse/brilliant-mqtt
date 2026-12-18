"""Offline launcher and independent recovery rehearsal; no firmware or systemd calls."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import zipfile
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from brilliant_kiosk_recovery import helper, launcher_supervision
from brilliant_kiosk_recovery.helper import Firmware, KioskError
from brilliant_kiosk_recovery.launcher import qualify
from brilliant_kiosk_recovery.launcher_build import assemble, verify
from brilliant_kiosk_recovery.launcher_supervision import Rescue, SupervisedHelper, _lock
from brilliant_kiosk_recovery.rescue_proof import OFFICE_STOCK, StockObservation
from tests.test_kiosk_helper import BASELINE, FIRST, IDENTITY, RELEASES, Clock, Panel, Rig

DEPLOY = Path(__file__).resolve().parents[1] / "deploy/kiosk"
EXAMPLE = (DEPLOY / "office-abi.example.json").read_bytes()


def test_office_snapshot_is_not_a_grant() -> None:
    result = qualify(EXAMPLE)
    assert result["abi_match"] is True and result["eligible"] is False
    assert result["missing"]
    original = json.loads(EXAMPLE)
    for key, value in original.items():
        changed = original | {key: False if isinstance(value, int) else "unknown"}
        mismatch = qualify(json.dumps(changed).encode())
        assert mismatch["mismatch"] == [key] and mismatch["eligible"] is False


@pytest.mark.parametrize("data", [b"{}", b"{" * 2049, b'{"a":0,"a":1}', b"[]"])
def test_qualification_rejects_unknown_duplicate_or_unbounded_records(data: bytes) -> None:
    with pytest.raises(KioskError):
        qualify(data)


@pytest.mark.parametrize("name", ["kiosk", "kiosk-rescue"])
def test_independent_deterministic_seals(tmp_path: Path, name: str) -> None:
    pins = assemble(tmp_path / "one")
    assert pins == assemble(tmp_path / "two") and pins["kiosk"] != pins["kiosk-rescue"]
    path = tmp_path / "one" / name
    verify(path, pins[name])
    with zipfile.ZipFile(path) as archive:
        assert ("brilliant_kiosk_recovery/service.py" in archive.namelist()) == (name == "kiosk")
        assert not any("brilliant_mqtt" in member for member in archive.namelist())
    other = "kiosk-rescue" if name == "kiosk" else "kiosk"
    (path.parent / other).unlink()
    shadow = tmp_path / "brilliant_kiosk_recovery"
    shadow.mkdir()
    (shadow / "__init__.py").write_text("raise RuntimeError('imported external code')")
    for command in ("qualify", "serve", "watch", "prepare", "probe"):
        proc = subprocess.run(
            [sys.executable, "-IS", str(path), command],
            input=EXAMPLE,
            cwd=tmp_path,
            env={"PYTHONPATH": str(tmp_path)},
            capture_output=True,
            timeout=15,
        )
        if command == "qualify":
            assert proc.returncode == 0 and json.loads(proc.stdout) == qualify(EXAMPLE)
        else:
            assert proc.returncode == 1 and not proc.stdout
            assert proc.stderr == b"kiosk_unqualified_or_unavailable\n"
    path.chmod(0o700)
    with pytest.raises(KioskError):
        verify(path, pins[name])
    path.write_bytes(path.read_bytes() + b"changed")
    path.chmod(0o500)
    with pytest.raises(KioskError):
        verify(path, pins[name])


def test_seal_rejects_linked_images_and_reusing_directory(tmp_path: Path) -> None:
    root = tmp_path / "build"
    pins = assemble(root)
    with pytest.raises(FileExistsError):
        assemble(root)
    link = tmp_path / "linked"
    link.symlink_to(root / "kiosk")
    with pytest.raises(OSError):
        verify(link, pins["kiosk"])
    os.link(root / "kiosk", tmp_path / "copy")
    with pytest.raises(KioskError):
        verify(root / "kiosk", pins["kiosk"])


def test_templates_are_inert_and_have_distinct_bounded_services() -> None:
    for role in ("helper", "rescue"):
        template = (DEPLOY / f"brilliant-kiosk-{role}.service.in").read_text()
        assert "[Install]" not in template and "StartLimitBurst=2" in template
        assert "PrivateDevices=yes" in template and "PrivateNetwork=yes" in template
        assert "message_bus" not in template and "switch_ui_app" not in template
        assert "KillMode=control-group" in template
        assert "AssertPathIsDirectory=/var/lib/brilliant-plugin-recovery/rescue-only" in template
        if role == "helper":
            assert "InaccessiblePaths=/var/lib/brilliant-plugin-recovery/rescue-only" in template
            assert "CapabilityBoundingSet=\n" in template and "SystemCallFilter=~@mount" in template
        executable = "kiosk serve" if role == "helper" else "kiosk-rescue watch"
        assert f"ExecStart=/var/lib/brilliant-plugin-recovery/system/{executable}" in template


@pytest.mark.parametrize(
    ("role", "ceilings"),
    [
        # docs/design/component-plugins.md section 8: independent manager reserves.
        ("rescue", {"MemoryMax": "16M", "CPUQuota": "1%", "TasksMax": "8", "Nice": "10"}),
        ("helper", {"MemoryMax": "24M", "CPUQuota": "2%", "TasksMax": "12", "Nice": "10"}),
    ],
)
def test_templates_carry_section_8_ceilings(role: str, ceilings: dict[str, str]) -> None:
    template = (DEPLOY / f"brilliant-kiosk-{role}.service.in").read_text()
    service = template.split("[Service]\n", 1)[1]
    assert "\n[" not in service, "limits must stay in the final [Service] section"
    lines = service.splitlines()
    for key, value in ceilings.items():
        assigned = [line for line in lines if line.startswith(f"{key}=")]
        assert assigned == [f"{key}={value}"]
    # Rendering a cap is not enforcement; the template still installs nothing.
    assert "[Install]" not in template and "WantedBy" not in template


class SimulatedGuard:
    alive = True
    quiescent = True

    def __init__(self, panel: Panel) -> None:
        self.firmware: Firmware = panel
        self.panel = panel
        self.events: list[str] = []

    def observe_stock(self) -> StockObservation:
        fixture = json.loads(EXAMPLE)
        return StockObservation(
            self.panel.live,
            self.panel.stock,
            {key: fixture[key] for key in OFFICE_STOCK},
            self.panel.wired,
            self.panel.stock_ready(),
            self.panel.clock.monotonic(),
        )

    def worker_alive(self) -> bool:
        return self.alive

    def deny_devices(self) -> None:
        self.events.append("deny")

    def stop_worker(self) -> None:
        self.events.append("stop")
        self.alive = False

    def worker_quiescent(self) -> bool:
        self.events.append("verify")
        return self.quiescent and not self.alive

    def indicate_repair(self) -> None:
        self.events.append("repair")


class Supervision(Clock):
    polling = True

    def __init__(self, root: Path) -> None:
        root.chmod(0o700)
        self.runtime = root / "runtime"
        self.runtime.mkdir(mode=0o700)
        (root / "rescue-only").mkdir(mode=0o700)
        self.rig = Rig(root, self)
        self.guard = SimulatedGuard(self.rig.panel)
        self.rescue = Rescue(root, self.runtime, self.guard)
        self.worker = SupervisedHelper(root, self.runtime, self.rig.panel)
        self.rig.helper = self.worker
        self.worker.releases = RELEASES.copy()

    def sleep(self, seconds: float) -> None:
        super().sleep(seconds)
        if self.polling:
            self.rescue.tick()

    def install(self) -> None:
        self.rescue.tick()
        assert self.rig.run("install", FIRST)["owner"] == "brilliant-mqtt"
        self.rescue.tick()


@pytest.fixture
def sim(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Supervision:
    simulation = Supervision(tmp_path)
    monkeypatch.setattr(helper, "time", simulation)
    monkeypatch.setattr(launcher_supervision, "time", simulation)
    return simulation


def test_no_independent_ack_no_handoff(sim: Supervision) -> None:
    sim.rescue.tick()
    sim.polling = False
    with pytest.raises(KioskError, match="ack_missing"):
        sim.rig.run("install", FIRST)
    assert sim.rig.panel.stock == BASELINE and "stop_stock" not in sim.rig.panel.events


def test_old_ack_cannot_be_reused_for_update(sim: Supervision) -> None:
    sim.install()
    sim.rig.run("disable")
    sim.rescue.tick()
    sim.polling = False
    with pytest.raises(KioskError, match="ack_missing"):
        sim.rig.run("enable", FIRST)
    assert sim.rig.panel.events.count("stop_stock") == 1
    assert sim.rig.panel.stock == BASELINE


def test_interrupted_cleanup_never_reactivates_or_restarts_stock(sim: Supervision) -> None:
    sim.install()
    sim.rig.run("remove")
    record = replace(
        sim.worker.read(), phase="cleanup", cleanup_pending=True, removal_pending="purge"
    )
    sim.worker.save(record)
    sim.guard.alive = False
    assert sim.rescue.tick()
    assert not sim.guard.events
    assert sim.worker.read() == record
    assert sim.rig.panel.events.count("restore") == 1


@pytest.mark.parametrize("failure", ["exit", "hang", "lost_interpreter", "rescue_restart"])
def test_exclusive_recovery_succeeds_after_worker_loss(sim: Supervision, failure: str) -> None:
    sim.install()
    assert sim.rig.panel.events.count("prove_restore") == 2
    if failure == "hang":
        sim.now += 5.0
    elif failure == "rescue_restart":
        sim.rescue = Rescue(sim.rig.root, sim.runtime, sim.guard)
    else:
        sim.guard.alive = False
        if failure == "lost_interpreter":
            (sim.runtime / "ready").unlink()
    assert not sim.rescue.tick()
    assert sim.guard.events == ["deny", "stop", "verify", "verify"]
    assert sim.rig.panel.stock == BASELINE and sim.rig.panel.routes == "stock"
    assert sim.worker.read().generation == 2 and not sim.rescue.repair.exists()


@pytest.mark.parametrize("failure", ["writer", "lock", "corrupt", "bad_restore"])
def test_failed_rescue_is_durable_and_never_retries(sim: Supervision, failure: str) -> None:
    sim.install()
    sim.guard.alive = False
    if failure == "writer":
        sim.guard.quiescent = False
    elif failure == "corrupt":
        sim.worker.path.write_bytes(b"damaged")
    elif failure == "bad_restore":
        sim.rig.panel.corrupt_restore = True
    if failure == "lock":
        with _lock(sim.rig.root / "owner.lock"), pytest.raises(KioskError):
            sim.rescue.tick()
    else:
        with pytest.raises(KioskError):
            sim.rescue.tick()
    assert sim.rescue.repair.read_text() == "operator_repair_required\n"
    assert sim.guard.events[0] == "deny" and sim.guard.events[-1] == "repair"
    assert sim.rig.panel.events.count("restore") == int(failure == "bad_restore")
    with pytest.raises(KioskError):
        Rescue(sim.rig.root, sim.runtime, sim.guard).tick()
    assert sim.guard.events.count("stop") == 1


def test_missing_rescue_heartbeat_does_not_block_stock_handback(sim: Supervision) -> None:
    sim.install()
    (sim.runtime / "ready").unlink()
    sim.worker.monitor()
    assert sim.rig.panel.stock == BASELINE and not sim.rig.panel.running


def test_private_directories_are_mandatory(sim: Supervision) -> None:
    sim.runtime.chmod(0o755)
    with pytest.raises(KioskError):
        Rescue(sim.rig.root, sim.runtime, sim.guard)


def test_lease_cannot_extend_absolute_handoff_deadline(sim: Supervision) -> None:
    sim.install()
    record = replace(sim.worker.read(), phase="handoff", generation=3)
    sim.worker.save(record)
    sim.now = sim.rescue.deadline
    launcher_supervision._publish(sim.runtime / "lease-1", sim.rescue.token, sim.now + 5.0)
    assert not sim.rescue.tick()
    assert sim.rig.panel.stock == BASELINE


def test_reboot_handback_is_observed_not_rescued(
    sim: Supervision, monkeypatch: pytest.MonkeyPatch
) -> None:
    sim.install()
    sim.rig.run("disable")
    for item in sim.runtime.iterdir():
        item.unlink()
    sim.rig.panel.live = replace(IDENTITY, boot_id=str(uuid4()))
    sim.rescue = Rescue(sim.rig.root, sim.runtime, sim.guard)
    assert sim.rescue.tick()
    sim.worker = SupervisedHelper(sim.rig.root, sim.runtime, sim.rig.panel)
    sim.worker.check_admission()
    observed: list[bool] = []
    persistent = sim.rig.panel.restore_persistent

    def concurrent_poll(value: str) -> None:
        assert sim.worker.read().phase == "restoring"
        observed.append(sim.rescue.tick())
        persistent(value)

    monkeypatch.setattr(sim.rig.panel, "restore_persistent", concurrent_poll)
    sim.worker.monitor(interrupted=True)
    assert observed == [True] and sim.worker.read().phase == "stock"
    assert sim.rescue.tick() and not sim.guard.events and not sim.rescue.repair.exists()


@pytest.mark.parametrize("history", ["never_installed", "disabled"])
def test_unready_stock_without_kiosk_ownership_only_withholds_admission(
    sim: Supervision, history: str
) -> None:
    if history == "disabled":
        sim.install()
        sim.rig.run("disable")
    sim.rescue.tick()
    stock = sim.rig.panel.stock
    sim.rig.panel.stock = replace(stock, active=False)
    assert sim.rescue.tick() and not (sim.runtime / "ready").exists()
    with pytest.raises(FileNotFoundError):
        sim.worker.check_admission()
    sim.rig.panel.stock = stock
    assert sim.rescue.tick() and (sim.runtime / "ready").exists()
    assert not sim.guard.events and not sim.rescue.repair.exists()
    sim.rig.panel.running = True
    with pytest.raises(KioskError):
        sim.rescue.tick()
    assert sim.rescue.repair.read_text() == "operator_repair_required\n"
