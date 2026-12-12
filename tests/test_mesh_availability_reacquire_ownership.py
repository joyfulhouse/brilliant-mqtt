"""Pending acquisition and suspended captures across an actual-exit barrier."""

from __future__ import annotations

import asyncio

import pytest

from tests.fakes import _RawVariable
from tests.test_mesh_availability_ownership import _BrokerGate, _closed, _fault, _native, _turns
from tests.test_mesh_capacity_removal import _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


async def test_pending_acquisition_recovers_on_existing_shared_read_after_actual_exit(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    gate = _BrokerGate(rig, monkeypatch, "offline", resistant=True)
    withdrawal: asyncio.Task[None] | None = None
    try:
        await _fault(rig)
        await gate.started()
        withdrawal = asyncio.create_task(rig.bridge.withdraw())
        await _turns()
        assert gate.active == 1 and gate.cancelled.is_set()
        await rig.bridge.reconcile()
        await _closed(rig)
        assert gate.attempts == ["offline"]
        gate.release.set()
        await withdrawal
        await _turns()
        assert not rig.bridge._mesh_feedback_tasks
        assert rig.bridge._mesh_availability is None
        # This is main's existing prefetch and consumer delivery, not an extra
        # acquisition read or a replacement reconcile after the old exit.
        await rig.bridge.poll_once(await rig.adapter.get_all())
        await _turns()
        assert rig.bridge._mesh_availability == "online"
        assert rig.availability()[-1] == "online"
        await _native(rig)
        assert not rig.bridge._mesh_feedback_tasks
    finally:
        gate.release.set()
        if withdrawal is not None:
            await asyncio.gather(withdrawal, return_exceptions=True)
        await _turns()


async def test_withdrawal_fences_old_capture_after_successor_nonempty_proof(
    capacity_rig: _Rig,
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    load = rig.raw.peripherals["load"]
    current = load.variables["on"]
    load.variables["on"] = _RawVariable("0")
    captured = await rig.adapter.get_all()
    older = next(device for device in captured if device.peripheral_id == "load")
    load.variables["on"] = current
    await rig.bridge.withdraw()
    await rig.bridge.reconcile()
    await _turns()
    assert rig.bridge._devices["load"].variables["on"].value == "1"
    offset = len(rig.mqtt.published)
    await rig.bridge._on_change(older)
    await _turns()
    assert rig.bridge._devices["load"].variables["on"].value == "1", (
        "a suspended capture from the old lifecycle replaced successor evidence"
    )
    assert rig.mqtt.published[offset:] == []
    assert rig.bridge._mesh_availability == "online"
    await _native(rig)
