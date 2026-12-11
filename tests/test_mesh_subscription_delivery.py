"""A reserved command topic is still waiting for broker delivery."""

from __future__ import annotations

import asyncio

import pytest

from brilliant_mqtt.protocols import CommandSubscribeError
from tests.test_mesh_availability_review_corrections import _native_allowed
from tests.test_mesh_capacity_removal import _load, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


@pytest.mark.parametrize("overlap", ["poll", "reconcile"])
@pytest.mark.parametrize("failed", [True, False])
async def test_new_binding_waits_for_actual_subscription(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, overlap: str, failed: bool
) -> None:
    rig = capacity_rig
    await rig.drain()
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    target = "brilliant/mesh/new/set"
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.subscribe
    attempts: list[str] = []

    async def subscribe(topic: str) -> None:
        if topic == target:
            attempts.append(topic)
            if len(attempts) == 1:
                entered.set()
                await release.wait()
                if failed:
                    raise CommandSubscribeError("first subscription fails")
        await original(topic)

    monkeypatch.setattr(rig.mqtt, "subscribe", subscribe)
    first = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        other = rig.bridge.reconcile if overlap == "reconcile" else rig.bridge.poll_once
        await asyncio.wait_for(other(), 2)
        assert attempts == [target]
        assert target not in rig.mqtt.subscriptions
        assert await _native_allowed(rig, "load")
        assert not await _native_allowed(rig, "new")
        release.set()
        if failed:
            with pytest.raises(CommandSubscribeError):
                await first
            await rig.bridge.poll_once()
            assert target not in rig.mqtt.subscriptions
            assert not await _native_allowed(rig, "new")
            await rig.bridge.reconcile()
            assert attempts == [target, target]
        else:
            await first
            await rig.bridge.poll_once()
            assert attempts == [target]
        await rig.drain()
        assert rig.mqtt.subscriptions.count(target) == 1
        assert await _native_allowed(rig, "new")
        assert not rig.bridge._mesh_feedback_tasks
    finally:
        release.set()
        await asyncio.gather(first, return_exceptions=True)
        await rig.drain()
