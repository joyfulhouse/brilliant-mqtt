"""A command on an admitted load can arrive before a renewed SUBACK."""

from __future__ import annotations

import asyncio

import pytest

from tests.test_mesh_capacity_removal import _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


async def test_command_feedback_keeps_pending_subscription_alive(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await rig.drain()
    topic = "brilliant/mesh/load/set"
    rig.bridge._subscribed.discard(topic)
    entered, release, accepted = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original = rig.mqtt.subscribe

    async def subscribe(target: str) -> None:
        await original(target)
        if target == topic:
            entered.set()
            await release.wait()
            accepted.set()

    monkeypatch.setattr(rig.mqtt, "subscribe", subscribe)
    caller = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await rig.mqtt.inject(topic, '{"state":"OFF"}')
        assert rig.harness.write_starts == ["ble_mesh"]
    finally:
        release.set()
        await caller
        await rig.drain()
    assert accepted.is_set()
    assert topic in rig.bridge._subscribed
