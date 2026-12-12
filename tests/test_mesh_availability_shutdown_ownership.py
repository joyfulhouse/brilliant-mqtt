"""Final feedback shutdown revokes suspended old lifecycle readers."""

from __future__ import annotations

import asyncio

import pytest

from tests.fakes import _RawDevice
from tests.test_mesh_availability_ownership import _closed, _turns
from tests.test_mesh_capacity_removal import _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


async def test_final_feedback_barrier_fences_old_read_without_sweeping_confirm_timers(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    original = rig.harness.observers[0].get_device
    entered, release = asyncio.Event(), asyncio.Event()

    async def read(device_id: str) -> _RawDevice:
        if device_id == "ble_mesh":
            entered.set()
            await release.wait()
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    old = asyncio.create_task(rig.bridge.reconcile())
    try:
        await _turns()
        assert entered.is_set()
        await rig.bridge.shutdown_mesh_feedback()
        offset = len(rig.mqtt.published)
        release.set()
        await old
        await _turns()
        assert rig.availability(offset) == [], "old read restarted a publisher after final shutdown"
        assert rig.bridge._mesh_availability is None
        assert not rig.bridge._mesh_feedback_tasks
        await _closed(rig)
    finally:
        release.set()
        await asyncio.gather(old, return_exceptions=True)
