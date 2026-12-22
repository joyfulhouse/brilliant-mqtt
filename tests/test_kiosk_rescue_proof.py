"""Independent stock verification, including failure of the normal journal owner."""

from __future__ import annotations

import select
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from brilliant_kiosk_recovery import helper, launcher_supervision
from brilliant_kiosk_recovery.helper import KioskError
from brilliant_kiosk_recovery.launcher_supervision import Rescue, _lock
from brilliant_kiosk_recovery.rescue_proof import StockObservation
from tests.test_kiosk_helper import BASELINE, FIRST, IDENTITY, NEW_STOCK, TRANSITIONS
from tests.test_kiosk_launcher import Supervision


@pytest.fixture
def lab(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Supervision:
    simulation = Supervision(tmp_path)
    monkeypatch.setattr(helper, "time", simulation)
    monkeypatch.setattr(launcher_supervision, "time", simulation)
    simulation.install()
    simulation.guard.alive = False
    return simulation


@pytest.mark.parametrize("field", ["runtime", "persistent", "routes", "transaction", "generation"])
def test_rechecksummed_worker_journal_cannot_replace_accepted_intent(
    lab: Supervision, field: str
) -> None:
    record = lab.worker.read()
    if field == "transaction":
        record = replace(record, transaction_id=str(uuid4()))
    elif field == "generation":
        record = replace(record, generation=record.generation + 5)
    else:
        change: dict[str, Any] = {field: "substitution"}
        stock = replace(BASELINE, **change)
        record = replace(record, baseline=stock)
    lab.worker.save(record)
    rescue = Rescue(lab.rig.root, lab.runtime, lab.guard)
    with pytest.raises(KioskError, match="rescue_failed"):
        rescue.tick()
    assert "restore" not in lab.rig.panel.events
    assert lab.guard.events[0] == "deny" and lab.guard.events[-1] == "repair"
    assert rescue.repair.exists()


def test_offline_restarted_rescue_recovers_from_independently_accepted_image(
    lab: Supervision,
) -> None:
    lab.rig.panel.broker = False
    lab.rig.panel.stock = replace(lab.rig.panel.stock, bridge_pid=823)
    for path in lab.runtime.iterdir():
        path.unlink()
    rescue = Rescue(lab.rig.root, lab.runtime, lab.guard)
    assert not rescue.tick()
    assert lab.rig.panel.stock == replace(BASELINE, bridge_pid=823)
    assert lab.rig.panel.routes == "stock" and not lab.rig.panel.running
    assert lab.worker.read().generation == 2
    assert not rescue.repair.exists()


def test_unknown_firmware_cannot_replay_stock(lab: Supervision) -> None:
    lab.rig.panel.live = replace(IDENTITY, firmware_profile="unknown")
    with pytest.raises(KioskError, match="rescue_failed"):
        lab.rescue.tick()
    assert not {"restore", "restore_persistent"}.intersection(lab.rig.panel.events)
    assert lab.rescue.repair.exists()


@pytest.mark.parametrize("reboot", [True, False])
def test_disabled_baseline_survives_later_interrupted_restore(
    lab: Supervision, reboot: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    lab.guard.alive = True
    lab.rig.run("disable")
    assert lab.rescue.tick() and lab.rescue.receipt.exists()

    def crash(value: object) -> None:
        raise SystemExit

    with monkeypatch.context() as patch, pytest.raises(SystemExit):
        if reboot:
            lab.rig.panel.live = replace(IDENTITY, boot_id=str(uuid4()))
            patch.setattr(lab.rig.panel, "restore_persistent", crash)
            lab.worker.monitor()
        else:
            patch.setattr(lab.rig.panel, "restore", crash)
            lab.rig.run("remove")
    assert lab.worker.read().phase == "restoring" and lab.rig.panel.routes == "none"
    lab.guard.alive = False
    assert not Rescue(lab.rig.root, lab.runtime, lab.guard).tick()
    assert lab.rig.panel.routes == "stock" and lab.rig.panel.stock_ready()
    assert lab.worker.read().cleanup_pending is not reboot
    if reboot:
        assert lab.rig.panel.stock.runtime == "new boot"
    else:
        assert lab.rig.panel.stock == BASELINE


def test_receipt_retired_only_after_verified_remove(lab: Supervision) -> None:
    lab.guard.alive = True
    lab.rig.run("disable")
    assert lab.rescue.tick() and lab.rescue.receipt.exists()
    lab.rig.run("remove")
    assert lab.rescue.tick() and not lab.rescue.receipt.exists()


def test_ota_requires_independent_transition_review(lab: Supervision) -> None:
    lab.guard.alive = True
    lab.worker.stock_transitions = TRANSITIONS
    lab.rig.panel.live = replace(IDENTITY, boot_id=str(uuid4()), firmware_profile="verified_stock")
    lab.rig.panel.stock = NEW_STOCK
    lab.worker.monitor()
    assert lab.rescue.tick() and not (lab.runtime / "ready").exists()
    rescue = Rescue(lab.rig.root, lab.runtime, lab.guard, stock_transitions=TRANSITIONS)
    assert rescue.tick() and (lab.runtime / "ready").exists()
    assert rescue.receipt.exists() and lab.rig.panel.stock == NEW_STOCK
    assert not {"restore", "restore_persistent"}.intersection(lab.rig.panel.events)
    assert not lab.guard.events


@pytest.mark.parametrize("fault", ["changed", "transient", "restart"])
def test_idle_readback_withholds_admission_without_taking_over(
    lab: Supervision, fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    lab.guard.alive = True
    lab.rig.run("disable")
    prior = lab.worker.read()
    original = lab.guard.observe_stock

    def race() -> StockObservation:
        sample = original()
        if fault == "changed":
            lab.worker.save(replace(prior, generation=prior.generation + 1))
        if fault == "transient":
            return replace(sample, offline_wired=False)
        if fault == "restart":
            return replace(sample, service=sample.service | {"NRestarts": 1})
        return sample

    with monkeypatch.context() as patch:
        patch.setattr(lab.guard, "observe_stock", race)
        assert lab.rescue.tick() and not (lab.runtime / "ready").exists()
    assert not lab.guard.events and not lab.rescue.repair.exists()
    assert lab.rescue.tick() and (lab.runtime / "ready").exists()


def test_legacy_record_cannot_bootstrap_authority_from_worker(lab: Supervision) -> None:
    lab.guard.alive = True
    lab.rig.run("disable")
    lab.rescue.receipt.unlink()
    assert lab.rescue.tick() and not (lab.runtime / "ready").exists()
    assert not lab.guard.events and not lab.rescue.receipt.exists()


@pytest.mark.parametrize("fault", ["missing", "damaged", "alias", "linked", "permissions"])
def test_receipt_is_mandatory_private_and_separate(lab: Supervision, fault: str) -> None:
    path = lab.rescue.receipt
    assert path.parent != lab.worker.path.parent
    assert BASELINE.persistent.encode() not in path.read_bytes()
    if fault == "missing":
        path.unlink()
    elif fault == "damaged":
        path.write_bytes(b"incomplete")
    elif fault == "permissions":
        path.chmod(0o644)
    elif fault == "linked":
        (path.parent / "copy").hardlink_to(path)
    else:
        target = path.rename(path.parent / "other")
        path.symlink_to(target)
    with pytest.raises(KioskError, match="rescue_failed"):
        lab.rescue.tick()
    assert "restore" not in lab.rig.panel.events
    assert lab.rescue.repair.exists()


@pytest.mark.parametrize("fault", ["boot", "service", "wire", "stock", "time", "ready", "counter"])
def test_independent_verification_rejects_worker_success(
    lab: Supervision, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    sample = lab.guard.observe_stock

    def readback() -> StockObservation:
        evidence = sample()
        if fault == "boot":
            return replace(evidence, identity=replace(IDENTITY, boot_id=str(uuid4())))
        if fault == "service":
            return replace(evidence, service=evidence.service | {"WatchdogUSec": 0})
        if fault == "counter":
            return replace(evidence, service=evidence.service | {"NRestarts": False})
        if fault == "time":
            return replace(evidence, sampled_at=lab.now - 5)
        if fault == "stock":
            return replace(evidence, stock=replace(BASELINE, bus_pid=501))
        if fault == "wire":
            return replace(evidence, offline_wired=False)
        return replace(evidence, ui_ready=False)

    monkeypatch.setattr(lab.guard, "observe_stock", readback)
    with pytest.raises(KioskError, match="rescue_failed"):
        lab.rescue.tick()
    assert lab.rig.panel.events.count("restore") == 1
    assert lab.rescue.receipt.exists() and lab.rescue.repair.exists()
    assert lab.guard.events[-1] == "repair"
    assert not (lab.runtime / "ready").exists()


def test_missing_independent_stock_control_before_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sim = Supervision(tmp_path)
    monkeypatch.setattr(helper, "time", sim)
    monkeypatch.setattr(launcher_supervision, "time", sim)
    sim.rescue.tick()
    sim.rig.panel.wired = False
    with pytest.raises(KioskError):
        sim.rig.run("install", FIRST)
    assert not {"stop_stock", "restore", "start"}.intersection(sim.rig.panel.events)
    assert not sim.rescue.receipt.exists() and not (sim.runtime / "ack").exists()


def test_hung_writer_must_exit_before_rescue_can_restore(
    lab: Supervision, monkeypatch: pytest.MonkeyPatch
) -> None:
    lock = lab.rig.root / "owner.lock"
    child = """
import fcntl, signal, sys
with open(sys.argv[1], 'ab') as owner:
    fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
    print('locked', flush=True)
    signal.pause()
"""
    with subprocess.Popen(
        [sys.executable, "-IS", "-c", child, str(lock)], stdout=subprocess.PIPE
    ) as worker:
        try:
            assert worker.stdout is not None and select.select([worker.stdout], [], [], 10)[0]
            assert worker.stdout.readline() == b"locked\n"
            with pytest.raises(BlockingIOError), _lock(lock):
                pytest.fail("found two simultaneous writers")

            def stop() -> None:
                assert lab.guard.events == ["deny"]
                assert "restore" not in lab.rig.panel.events
                worker.kill()
                worker.wait(timeout=5)

            monkeypatch.setattr(lab.guard, "worker_alive", lambda: worker.poll() is None)
            monkeypatch.setattr(lab.guard, "worker_quiescent", lambda: worker.poll() is not None)
            monkeypatch.setattr(lab.guard, "stop_worker", stop)
            lab.rig.panel.broker = False
            lab.now += 6
            assert not lab.rescue.tick()
            assert worker.returncode is not None and worker.returncode < 0
            assert lab.rig.panel.stock == BASELINE and lab.rig.panel.routes == "stock"
            assert lab.rescue.receipt.exists()
        finally:
            if worker.poll() is None:
                worker.kill()
                worker.wait(timeout=5)
