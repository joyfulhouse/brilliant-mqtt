"""S18 spec regressions using synthetic native notification shapes."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace

import pytest

from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.desired_state import DesiredState
from brilliant_mqtt.write_admission import WriteCancelled
from tests.fakes import _RawDevice, _RawPeripheral, _RawVariable
from tests.test_mesh_capacity_removal import (
    _load,
    _observe_internal_cancel,
    _report,
    _Rig,
    _until,
)
from tests.test_mesh_capacity_removal import (
    capacity_rig as capacity_rig,
)


async def _delete_device(rig: _Rig, *, empty_map: bool = False) -> None:
    await rig.harness.observers[0].handle_notification(
        notification=SimpleNamespace(
            updated_device=_RawDevice("ble_mesh", {} if empty_map else None),
            deleted=True,
            modified_peripherals=[],
        )
    )


@pytest.mark.parametrize("empty_map", (False, True))
async def test_whole_device_deletion_revokes_mesh_commands(
    capacity_rig: _Rig, empty_map: bool
) -> None:
    rig = capacity_rig
    await _delete_device(rig, empty_map=empty_map)
    await rig.drain()
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == []
    assert not rig.bridge._by_cmd_topic
    assert not rig.mqtt.subscriptions
    assert not rig.bridge._devices
    payloads = [p for topic, p, _ in rig.mqtt.published if topic == "brilliant/mesh/load/state"]
    assert payloads[-1] == ""


@pytest.mark.parametrize("contradiction", ("populated", "mixed_reports"))
async def test_contradictory_whole_device_deletion_preserves_commands(
    capacity_rig: _Rig, contradiction: str
) -> None:
    rig = capacity_rig
    await rig.harness.observers[0].handle_notification(
        notification=SimpleNamespace(
            updated_device=rig.raw
            if contradiction == "populated"
            else _RawDevice("ble_mesh", None),
            deleted=True,
            modified_peripherals=[]
            if contradiction == "populated"
            else [_report("load", deleted=True), _report("blocker")],
        )
    )
    await rig.drain()
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]
    assert "load" in rig.bridge._devices
    assert "brilliant/mesh/load/set" in rig.mqtt.subscriptions
    assert rig.availability()[-1] == "online"


@pytest.mark.parametrize("write", ("primary", "auxiliary", "maintenance"))
@pytest.mark.parametrize("gate", ("waiting", "resident"))
async def test_whole_device_deletion_revokes_unissued_writes_keeps_issued_completion(
    capacity_rig: _Rig, tmp_path: Path, write: str, gate: str
) -> None:
    rig = capacity_rig
    rig.harness.write_release.clear()
    issued = asyncio.create_task(
        rig.adapter.set_variables("ble_mesh", "blocker", [VarSet("on", "0")])
    )
    await _until(lambda: rig.harness.writes_in_flight == 1)
    lock = rig.adapter._write_locks["ble_mesh"]
    if gate == "resident":
        rig.harness.write_release.set()
        assert await issued == repr("ok")
        await lock.acquire()
    if write == "maintenance":
        desired = DesiredState(tmp_path / "desired.json")
        desired.record("load", "enable_motion_score", "0")
        rig.bridge._desired = desired
        operation = rig.bridge.poll_once()
    else:
        operation = rig.mqtt.inject(
            "brilliant/mesh/load/set"
            if write == "primary"
            else "brilliant/mesh/load/set_enable_motion_score",
            '{"state":"OFF"}' if write == "primary" else "OFF",
        )
    pending = asyncio.create_task(_observe_internal_cancel(operation))
    try:
        await _until(
            lambda: any(a.peripheral_id == "load" for a in rig.adapter._write_admissions.values())
        )
        await asyncio.sleep(0)
        if gate == "resident":
            assert rig.adapter._write_serving["ble_mesh"].peripheral_id == "load"
        starts = list(rig.harness.write_starts)
        await _delete_device(rig)
        await rig.drain()
        if gate == "waiting":
            assert not issued.done()
            assert rig.harness.writes_in_flight == 1
        else:
            lock.release()
        rig.harness.write_release.set()
        assert await asyncio.wait_for(issued, 2) == repr("ok")
        result = await asyncio.wait_for(pending, 2)
        assert result is None or isinstance(result, WriteCancelled), result
        assert rig.harness.write_starts == starts
        assert "load" not in rig.bridge._mesh.pending_view
        assert "load" not in rig.bridge._mesh.confirm_tasks_view
        assert "blocker" not in rig.bridge._mesh.confirm_tasks_view
    finally:
        if gate == "resident" and lock.locked():
            lock.release()
        rig.harness.write_release.set()
        await asyncio.gather(issued, pending, return_exceptions=True)


async def test_whole_device_deletion_revokes_unseen_active_candidates(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    rig.raw.peripherals["load"].variables["on"].value = "0"
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/load/state" and payload:
            entered.set()
            await release.wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    await rig.harness.observers[0].handle_notification(
        notification=SimpleNamespace(
            updated_device=rig.raw,
            deleted=False,
            modified_peripherals=[_report(pid) for pid in rig.raw.peripherals],
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await _delete_device(rig)
    finally:
        release.set()
    await rig.drain()
    assert "new" not in rig.bridge._devices
    assert "brilliant/mesh/new/set" not in rig.mqtt.subscriptions
    assert not rig.bridge._devices


@pytest.mark.parametrize("revocation", ("overflow",))
@pytest.mark.parametrize("handed_off", (False, True))
async def test_aux_only_late_state_cannot_restore_retired_state(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, revocation: str, handed_off: bool
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    raw = _load()
    raw.peripheral_type = 46
    rig.raw.peripherals["always"] = raw
    await rig.bridge.reconcile()
    assert "always" in rig.bridge._devices
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish
    topic = "brilliant/mesh/always/state"

    async def publish(target: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if target == topic and payload:
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                if not handed_off:
                    raise
                await release.wait()
        await original(target, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    raw.variables["enable_motion_score"].value = "0"
    old = asyncio.create_task(rig.bridge.poll_once())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        if revocation == "deletion":
            rig.raw.peripherals.pop("always")
            report = _report("always", deleted=True)
            report.peripheral_type = 46
            reports = [report]
        else:
            rig.raw.peripherals.update({f"overflow-{i}": _load() for i in range(255)})
            reports = []
        await rig.harness.observers[0].handle_notification(
            notification=SimpleNamespace(
                updated_device=rig.raw, deleted=False, modified_peripherals=reports
            )
        )
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        if not handed_off:
            await rig.drain()
            assert "always" not in rig.bridge._devices
    finally:
        release.set()
        await asyncio.wait_for(old, 2)
    await rig.drain()
    payloads = [p for target, p, _ in rig.mqtt.published if target == topic]
    assert payloads[-1] == ""
    assert "always" not in rig.bridge._last_state_payload
    assert "always" not in rig.bridge._last_state_fields
    assert "always" not in rig.bridge._devices


def _motion_load(score: str) -> _RawPeripheral:
    raw = _load()
    raw.variables.update(
        movement_detected=_RawVariable("0"),
        motion_score=_RawVariable(score),
        motion_high_threshold=_RawVariable("45"),
    )
    return raw
