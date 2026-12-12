"""Repeated caller cancellation must leave at most one stalled state child."""

from __future__ import annotations

import asyncio

import pytest

from tests.test_mesh_availability_ownership import _turns
from tests.test_mesh_capacity_removal import _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


async def test_cancelled_state_publish_stays_owned_until_exit(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    release = asyncio.Event()
    started: list[str] = []
    publish = rig.mqtt.publish

    async def hold(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/load/state":
            started.append(topic)
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", hold)
    try:
        for _ in range(3):
            waiter = asyncio.create_task(rig.bridge.reconcile())
            await _until(lambda: bool(started))
            await _turns()
            assert waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
        assert len(started) == 1
        assert len(rig.bridge._mesh_feedback_tasks) == 1
    finally:
        release.set()
        await asyncio.gather(*tuple(rig.bridge._mesh_feedback_tasks), return_exceptions=True)
    await rig.bridge.reconcile()
    await rig.drain()
    assert len(started) == 2
    assert not rig.bridge._mesh_feedback_tasks
