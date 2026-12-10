"""A surviving changed binding must retry an uninstalled cancelled subscription."""

from __future__ import annotations

import asyncio

import pytest

from tests.fakes import _RawVariable
from tests.test_mesh_availability_ownership import _turns
from tests.test_mesh_availability_review_corrections import _native_allowed
from tests.test_mesh_capacity_removal import _load, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


async def test_cancelled_subscription_retries_for_surviving_changed_binding_after_actual_exit(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await rig.drain()
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    children: list[asyncio.Task[object]] = []
    attempts: list[str] = []
    target = "brilliant/mesh/new/set"
    original = rig.mqtt.subscribe

    async def subscribe(topic: str) -> None:
        if topic == target:
            attempts.append(topic)
            if len(attempts) == 1:
                child = asyncio.current_task()
                assert child is not None
                children.append(child)
                entered.set()
                while not release.is_set():
                    try:
                        await release.wait()
                    except asyncio.CancelledError:
                        cancelled.set()
                raise asyncio.CancelledError
        await original(topic)

    monkeypatch.setattr(rig.mqtt, "subscribe", subscribe)
    offset = len(rig.mqtt.published)
    callers = [asyncio.create_task(rig.bridge.reconcile())]
    try:
        await _turns(300)
        assert entered.is_set() and not callers[0].done()
        old_generation = rig.bridge._command_generation["new"]
        child = children[0]
        assert target not in rig.mqtt.subscriptions
        assert callers[0].cancel()
        await _turns(300)
        assert callers[0].done() and callers[0].cancelled()
        with pytest.raises(asyncio.CancelledError):
            await callers[0]
        assert cancelled.is_set() and not child.done()
        assert child in rig.bridge._mesh_feedback_tasks
        rig.raw.peripherals["new"].variables["max_intensity_value"] = _RawVariable("500")
        callers.append(asyncio.create_task(rig.bridge.reconcile()))
        await _turns(300)
        assert rig.bridge._command_generation["new"] != old_generation
        assert child in rig.bridge._mesh_feedback_tasks and not child.done()
        assert target in rig.bridge._by_cmd_topic
        assert target in rig.bridge._subscribed
        assert target not in rig.mqtt.subscriptions
        assert target not in rig.mqtt.unsubscriptions
        assert await _native_allowed(rig, "load")
        assert rig.bridge._mesh_availability == "online"
        assert "offline" not in rig.availability(offset)
        release.set()
        await _turns(300)
        assert child.done() and child.cancelled()
        assert child not in rig.bridge._mesh_feedback_tasks
        assert callers[1].done(), "replacement did not resume after actual child exit"
        await callers[1]
        await rig.drain()
        assert target in rig.mqtt.subscriptions, (
            "changed surviving route skipped uninstalled subscription after cancelled child exit"
        )
        assert target in rig.bridge._subscribed
        assert len(attempts) == 2
        starts = len(rig.harness.write_starts)
        await rig.mqtt.inject(target, '{"state":"OFF"}')
        assert rig.harness.write_starts[starts:] == ["ble_mesh"]
        subscriptions = list(rig.mqtt.subscriptions)
        await rig.bridge.reconcile()
        await rig.drain()
        assert len(attempts) == 2
        assert rig.mqtt.subscriptions == subscriptions
        assert "offline" not in rig.availability(offset)
        await rig.bridge.withdraw()
        assert target not in rig.mqtt.subscriptions
        assert not rig.bridge._subscribed
        assert not rig.bridge._mesh_feedback_tasks
    finally:
        release.set()
        await asyncio.gather(*callers, *children, return_exceptions=True)
        await _turns(300)
