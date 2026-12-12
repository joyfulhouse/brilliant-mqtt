"""Bounded withdrawal generations and existing native completion contracts."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.desired_state import DesiredState
from brilliant_mqtt.write_admission import CommandAdmission, WriteCancelled, command_admission
from tests.test_mesh_capacity_removal import _load, _observe_internal_cancel, _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


async def test_disjoint_withdrawal_churn_bounds_both_generation_maps(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    for index in range(257):
        await rig.bridge.withdraw()
        pid = f"replacement-{index}"
        rig.raw.peripherals = {pid: _load()}
        await rig.bridge.reconcile()
        await rig.mqtt.inject(f"brilliant/mesh/{pid}/set", '{"state":"OFF"}')
    assert len(rig.bridge._devices) == 1
    counts = (len(rig.bridge._command_generation), len(rig.bridge._mesh.generation_view))
    assert all(count <= 256 for count in counts), counts
    assert set(rig.bridge._command_generation) <= set(rig.bridge._devices)
    assert set(rig.bridge._mesh.generation_view) <= set(rig.bridge._devices)
    assert rig.harness.write_starts == ["ble_mesh"] * 257


async def test_held_issued_completion_cannot_rearm_same_id_after_withdrawal(
    capacity_rig: _Rig,
) -> None:
    rig = capacity_rig
    rig.harness.write_release.clear()
    issued = asyncio.create_task(rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}'))
    try:
        await _until(lambda: rig.harness.writes_in_flight == 1)
        (native,) = rig.adapter._write_tasks
        old_generation = rig.bridge._mesh.generation_view["load"]
        await rig.bridge.withdraw()
        assert not native.done()
        assert not issued.done()
        await rig.bridge.reconcile()
        assert rig.bridge._mesh.generation_view["load"] != old_generation
        assert "brilliant/mesh/load/set" in rig.bridge._by_cmd_topic
        rig.harness.write_release.set()
        assert await asyncio.wait_for(native, 2) == repr("ok")
        await asyncio.wait_for(issued, 2)
        assert rig.harness.write_starts == ["ble_mesh"]
        assert "load" not in rig.bridge._mesh.pending_view
        assert "load" not in rig.bridge._mesh.confirm_tasks_view
        payloads = [p for topic, p, _ in rig.mqtt.published if topic == "brilliant/mesh/load/state"]
        assert json.loads(payloads[-1])["state"] == "ON"
        assert json.loads(payloads[-1])["mesh_write_status"] == "idle"
        await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"ON"}')
        assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]
        assert rig.bridge._mesh.pending_view["load"].targets == {"on": "1"}
    finally:
        rig.harness.write_release.set()
        await asyncio.gather(issued, return_exceptions=True)


async def test_old_supersession_hook_stays_invalid_after_same_id_reacquisition(
    capacity_rig: _Rig,
) -> None:
    rig = capacity_rig
    rig.harness.write_release.clear()
    blocker = asyncio.create_task(
        rig.adapter.set_variables("ble_mesh", "blocker", [VarSet("on", "0")])
    )
    await _until(lambda: rig.harness.writes_in_flight == 1)
    admission = CommandAdmission()

    async def send() -> WriteCancelled | None:
        token = command_admission.set(admission)
        try:
            return await _observe_internal_cancel(
                rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
            )
        finally:
            command_admission.reset(token)

    pending = asyncio.create_task(send())
    try:
        await _until(lambda: admission.ticket in rig.adapter._write_admissions)
        hook = admission.try_supersede
        assert hook is not None
        await rig.bridge.withdraw()
        assert hook('{"state":"ON"}') is False
        await rig.bridge.reconcile()
        assert hook('{"state":"ON"}') is False
        assert "brilliant/mesh/load/set" in rig.bridge._by_cmd_topic
        # Relinquish the old command lane without cancelling its issued blocker.
        admission.ticket.cancel_waiting()
        rig.harness.write_release.set()
        assert await asyncio.wait_for(blocker, 2) == repr("ok")
        result = await asyncio.wait_for(pending, 2)
        assert result is None or isinstance(result, WriteCancelled), result
        assert rig.harness.write_starts == ["ble_mesh"]
        await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"ON"}')
        assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]
    finally:
        admission.ticket.cancel_waiting()
        rig.harness.write_release.set()
        await asyncio.gather(blocker, pending, return_exceptions=True)


@pytest.mark.parametrize("gate", ("waiting", "resident"))
@pytest.mark.parametrize("write", ("primary", "auxiliary", "maintenance"))
async def test_withdrawal_preserves_unissued_gates_and_fresh_command_eligibility(
    capacity_rig: _Rig, tmp_path: Path, gate: str, write: str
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
        await rig.bridge.withdraw()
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
        rig.bridge._desired = None
        await rig.bridge.reconcile()
        await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"ON"}')
        assert rig.harness.write_starts == starts + ["ble_mesh"]
    finally:
        if gate == "resident" and lock.locked():
            lock.release()
        rig.harness.write_release.set()
        await asyncio.gather(issued, pending, return_exceptions=True)
