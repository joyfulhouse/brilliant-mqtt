"""Maintenance consumers share prefetched mesh membership admission."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from brilliant_mqtt.bridge import Bridge, WriteThrottle
from brilliant_mqtt.desired_state import DesiredState
from brilliant_mqtt.model import BrilliantDevice, DeviceKind, Variable
from tests.fakes import FakeBus, FakeClock, FakeMqtt, _RawPeripheral
from tests.test_mesh_capacity_removal import _load, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


def _desired(path: Path, ids: list[str]) -> DesiredState:
    path.write_text(
        json.dumps({pid: {"enable_motion_score": "0", "motion_low_threshold": "20"} for pid in ids})
    )
    desired = DesiredState(path)
    desired.load()
    return desired


async def test_scoped_prefetch_maintenance_caches_do_not_escape_withdrawal(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rig = capacity_rig
    desired_path = tmp_path / "desired.json"
    desired = _desired(desired_path, [f"unreserved-{i}" for i in range(257)])
    persisted = desired_path.read_bytes()
    rig.bridge._desired = desired
    rig.bridge._reconcile_min_write_spacing_s = 0

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral:
        return _load()

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", peripheral, raising=False)
    for index in range(257):
        candidate = await rig.adapter.get_peripheral("ble_mesh", f"unreserved-{index}")
        assert candidate is not None
        await rig.bridge.poll_once([candidate])
    before = {
        "tracked": len(rig.bridge._tracked_mesh_ids()),
        "last_reassert": len(rig.bridge._last_reassert),
        "missing_logged": len(rig.bridge._missing_var_logged),
        "native_starts": len(rig.harness.write_starts),
    }
    await rig.bridge.withdraw()
    assert desired.wanted("unreserved-0") == {
        "enable_motion_score": "0",
        "motion_low_threshold": "20",
    }
    assert not rig.bridge._devices
    assert not rig.bridge._last_reassert, (
        f"orphan maintenance rate entries survive withdrawal: {before}"
    )
    assert not rig.bridge._missing_var_logged, (
        f"orphan missing-variable entries survive withdrawal: {before}"
    )
    assert rig.harness.write_starts == []
    assert desired_path.read_bytes() == persisted


async def test_unreserved_maintenance_stays_bounded_across_257_withdrawals(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rig = capacity_rig
    desired_path = tmp_path / "desired.json"
    desired = _desired(desired_path, [f"unreserved-{i}" for i in range(257)])
    persisted = desired_path.read_bytes()
    rig.bridge._desired = desired
    rig.bridge._reconcile_min_write_spacing_s = 0

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral:
        return _load()

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", peripheral, raising=False)
    for index in range(257):
        await rig.bridge.reconcile()
        candidate = await rig.adapter.get_peripheral("ble_mesh", f"unreserved-{index}")
        assert candidate is not None
        await rig.bridge.poll_once([candidate])
        await rig.bridge.withdraw()
    assert not rig.bridge._devices
    counts = {
        "rate": len(rig.bridge._last_reassert),
        "missing": len(rig.bridge._missing_var_logged),
        "native_starts": len(rig.harness.write_starts),
    }
    assert not rig.bridge._last_reassert, (
        f"unreserved rate cache survived 257 withdrawals: {counts}"
    )
    assert not rig.bridge._missing_var_logged, (
        f"unreserved missing-variable cache survived 257 withdrawals: {counts}"
    )
    assert desired.wanted("unreserved-0") == {
        "enable_motion_score": "0",
        "motion_low_threshold": "20",
    }
    assert rig.harness.write_starts == []
    assert desired_path.read_bytes() == persisted


async def test_unreserved_prefetch_preserves_shared_throttle_and_retry_bookkeeping(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rig = capacity_rig
    rig.bridge._desired = _desired(tmp_path / "desired.json", ["unknown"])
    rig.bridge._reconcile_min_write_spacing_s = 0
    throttle = rig.bridge._throttle
    previous = throttle.last_ts

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral:
        return _load()

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", peripheral, raising=False)
    candidate = await rig.adapter.get_peripheral("ble_mesh", "unknown")
    assert candidate is not None
    await rig.bridge.poll_once([candidate])
    assert throttle.last_ts == previous
    assert not rig.bridge._last_reassert
    assert not rig.bridge._reassert_retry_interval_s
    assert not rig.bridge._missing_var_logged
    assert rig.harness.write_starts == []


@pytest.mark.parametrize("source", ("known_scoped", "complete_prefetched"))
async def test_certified_mesh_maintenance_preserves_intent_and_throttle_after_withdrawal(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, source: str
) -> None:
    rig = capacity_rig
    pid = "load" if source == "known_scoped" else "full-new"
    desired_path = tmp_path / "desired.json"
    desired = _desired(desired_path, [pid])
    persisted = desired_path.read_bytes()
    rig.bridge._desired = desired
    rig.bridge._reconcile_min_write_spacing_s = 0
    assert rig.raw.peripherals is not None

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
        assert rig.raw.peripherals is not None
        return rig.raw.peripherals.get(peripheral_id)

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", peripheral, raising=False)
    if source == "known_scoped":
        candidate = await rig.adapter.get_peripheral("ble_mesh", pid)
        assert candidate is not None
        devices = [candidate]
    else:
        rig.raw.peripherals[pid] = _load()
        devices = await rig.adapter.get_all()
    await rig.bridge.poll_once(devices)
    assert rig.harness.write_starts == ["ble_mesh"]
    assert (pid, "enable_motion_score") in rig.bridge._last_reassert
    assert (pid, "motion_low_threshold") in rig.bridge._missing_var_logged
    throttle = rig.bridge._throttle
    last_write = throttle.last_ts
    assert last_write is not None
    await rig.bridge.withdraw()
    assert not rig.bridge._last_reassert
    assert not rig.bridge._missing_var_logged
    assert rig.bridge._throttle is throttle and throttle.last_ts == last_write
    assert desired_path.read_bytes() == persisted
    assert desired.wanted(pid) == {"enable_motion_score": "0", "motion_low_threshold": "20"}


def _device(device_id: str, pid: str) -> BrilliantDevice:
    return BrilliantDevice(
        device_id=device_id,
        peripheral_id=pid,
        name=pid,
        kind=DeviceKind.LIGHT,
        peripheral_type=27 if device_id == "ble_mesh" else 1,
        variables={
            "on": Variable("on", "1"),
            "enable_motion_score": Variable("enable_motion_score", "1"),
        },
    )


async def test_mesh_prefetch_cannot_borrow_colliding_wired_membership(tmp_path: Path) -> None:
    wired = _device("own-device", "collision")
    mesh = _device("ble_mesh", "settled")
    unreserved = _device("ble_mesh", "collision")
    bus = FakeBus([wired, mesh], scoped_devices=[unreserved])
    mqtt = FakeMqtt()
    bridge = Bridge(bus, mqtt, "mixed")
    await bridge.reconcile()
    bridge._desired = _desired(tmp_path / "desired.json", ["collision"])
    candidate = await bus.get_peripheral("ble_mesh", "collision")
    assert candidate is not None
    before = len(mqtt.published)
    await bridge.poll_once([candidate])
    assert bridge._devices["collision"].device_id == "own-device"
    assert bus.commands == []
    assert not bridge._last_reassert
    assert not bridge._missing_var_logged
    assert len(mqtt.published) == before
    await bridge.shutdown_wired_feedback()
    await bridge.shutdown_mesh_feedback()


async def test_wired_scoped_maintenance_retains_global_throttle_and_desired_intent(
    tmp_path: Path,
) -> None:
    wired = _device("own-device", "wired")
    bus = FakeBus([wired])
    throttle = WriteThrottle()
    bridge = Bridge(bus, FakeMqtt(), "panel", clock=FakeClock(), write_throttle=throttle)
    await bridge.reconcile()
    desired_path = tmp_path / "desired.json"
    desired = _desired(desired_path, ["wired"])
    persisted = desired_path.read_bytes()
    bridge._desired = desired
    candidate = await bus.get_peripheral("own-device", "wired")
    assert candidate is not None
    await bridge.poll_once([candidate])
    assert len(bus.commands) == 1 and bus.commands[0][:2] == ("own-device", "wired")
    last_write = throttle.last_ts
    assert last_write is not None
    await bridge.withdraw()
    assert bridge._throttle is throttle and throttle.last_ts == last_write
    assert not bridge._last_reassert
    assert not bridge._missing_var_logged
    assert desired_path.read_bytes() == persisted
