"""Caller cancellation preserves subscription retry and bounded child ownership."""

from __future__ import annotations

import asyncio

import pytest

from brilliant_mqtt.mapping import _discovery_object_id
from tests.test_mesh_availability_ownership import AVAILABILITY, _turns
from tests.test_mesh_availability_review_corrections import _native_allowed
from tests.test_mesh_capacity_removal import _load, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


@pytest.mark.parametrize(
    "resistant,successful,installed_before_wait",
    [(False, False, False), (True, True, True), (True, False, False)],
    ids=["cooperative-cancelled", "resistant-successful", "resistant-cancelled"],
)
async def test_cancelled_subscription_surviving_route_retries_after_actual_exit(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    resistant: bool,
    successful: bool,
    installed_before_wait: bool,
) -> None:
    rig = capacity_rig
    await rig.drain()
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    target = "brilliant/mesh/new/set"
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    children: list[asyncio.Task[object]] = []
    attempts: list[str] = []
    subscribe = rig.mqtt.subscribe

    async def gated_subscribe(topic: str) -> None:
        if topic != target:
            await subscribe(topic)
            return
        attempts.append(topic)
        if len(attempts) == 1:
            child = asyncio.current_task()
            assert child is not None
            children.append(child)
            if installed_before_wait:
                await subscribe(topic)
            entered.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
                    if not resistant:
                        raise
            if not successful:
                raise asyncio.CancelledError
            if installed_before_wait:
                return
        await subscribe(topic)

    monkeypatch.setattr(rig.mqtt, "subscribe", gated_subscribe)
    offset = len(rig.mqtt.published)
    caller = asyncio.create_task(rig.bridge.reconcile())
    try:
        await _turns(300)
        assert entered.is_set() and not caller.done(), "subscription gate was not reached"
        child = children[0]
        assert child in rig.bridge._mesh_feedback_tasks
        assert (target in rig.mqtt.subscriptions) == installed_before_wait
        assert await _native_allowed(rig, "load")
        assert not await _native_allowed(rig, "new")
        assert caller.cancel()
        await _turns(300)
        assert caller.done() and caller.cancelled(), "caller cancellation waited for child exit"
        with pytest.raises(asyncio.CancelledError):
            await caller
        assert cancelled.is_set()
        assert target in rig.bridge._by_cmd_topic
        if resistant:
            assert not child.done()
            assert child in rig.bridge._mesh_feedback_tasks
            assert target not in rig.mqtt.unsubscriptions
            if installed_before_wait:
                # This entry also owns cleanup debt until the local operation exits.
                assert target in rig.bridge._subscribed
        else:
            assert child.done() and child.cancelled()
            assert child not in rig.bridge._mesh_feedback_tasks
        assert await _native_allowed(rig, "load")
        assert "offline" not in rig.availability(offset)
        release.set()
        await _turns(300)
        assert child.done() and child.cancelled() == (not successful)
        assert child not in rig.bridge._mesh_feedback_tasks
        await rig.bridge.reconcile()
        await rig.drain()
        assert target in rig.mqtt.subscriptions, (
            "cancelled SUBSCRIBE was cached without installation"
        )
        assert target in rig.bridge._subscribed
        assert target in rig.bridge._by_cmd_topic
        assert len(attempts) == (1 if successful else 2)
        assert rig.mqtt.subscriptions.count(target) == 1
        starts = len(rig.harness.write_starts)
        # FakeMqtt.inject invokes callbacks directly; require installation first.
        await rig.mqtt.inject(target, '{"state":"OFF"}')
        assert rig.harness.write_starts[starts:] == ["ble_mesh"]
        installed = list(rig.mqtt.subscriptions)
        starts = len(rig.harness.write_starts)
        await rig.bridge.reconcile()
        await rig.drain()
        assert len(attempts) == (1 if successful else 2), "settled subscription was replayed"
        assert rig.mqtt.subscriptions == installed
        assert len(rig.harness.write_starts) == starts, "reconcile replayed a completed command"
        assert rig.bridge._mesh_availability == "online"
        assert "offline" not in rig.availability(offset)
        await rig.bridge.withdraw()
        assert target not in rig.mqtt.subscriptions
        assert target not in rig.bridge._subscribed
        assert target not in rig.bridge._by_cmd_topic
        assert not rig.bridge._mesh_feedback_tasks
    finally:
        release.set()
        await asyncio.gather(caller, *children, return_exceptions=True)
        await _turns(300)


@pytest.mark.parametrize("operation", ["discovery", "subscription"])
async def test_serial_cancelled_callers_bound_resistant_binding_work(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    rig = capacity_rig
    await rig.drain()
    pid = "load" if operation == "discovery" else "new"
    if operation == "subscription":
        assert rig.raw.peripherals is not None
        rig.raw.peripherals[pid] = _load()
    target = f"brilliant/mesh/{pid}/set"
    suffix = f"/{_discovery_object_id('mesh', pid)}/config"
    entered, release, cancelled = asyncio.Event(), asyncio.Event(), asyncio.Event()
    children: list[asyncio.Task[object]] = []
    callers: list[asyncio.Task[None]] = []
    entries: list[str] = []
    active = maximum = registered_maximum = 0
    publish, subscribe = rig.mqtt.publish, rig.mqtt.subscribe

    async def pause(stage: str) -> None:
        nonlocal active, maximum
        child = asyncio.current_task()
        assert child is not None
        children.append(child)
        entries.append(stage)
        active += 1
        maximum = max(maximum, active)
        entered.set()
        try:
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
        finally:
            active -= 1

    async def gated_publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic.endswith(suffix) and payload and (operation == "discovery" or entered.is_set()):
            await pause("discovery")
        await publish(topic, payload, retain, qos)

    async def gated_subscribe(topic: str) -> None:
        if topic == target and operation == "subscription":
            await pause("subscription")
        await subscribe(topic)

    monkeypatch.setattr(rig.mqtt, "publish", gated_publish)
    monkeypatch.setattr(rig.mqtt, "subscribe", gated_subscribe)
    offset = len(rig.mqtt.published)
    try:
        for index in range(3):
            # Each producer starts only after the previous caller actually exits.
            caller = asyncio.create_task(rig.bridge.reconcile())
            callers.append(caller)
            await _turns(300)
            assert entered.is_set(), "initial resistant operation was not reached"
            if index == 0:
                assert not caller.done()
            if not caller.done():
                assert caller.cancel()
                await _turns(300)
                assert caller.done() and caller.cancelled(), "cancellation joined a resistant child"
                with pytest.raises(asyncio.CancelledError):
                    await caller
            else:
                await caller
            assert cancelled.is_set()
            assert all(not child.done() for child in children)
            assert all(child in rig.bridge._mesh_feedback_tasks for child in children)
            registered = sum(
                owner == pid and not task.done()
                for task, owner in rig.bridge._mesh_feedback_tasks.items()
            )
            registered_maximum = max(registered_maximum, registered)
            assert await _native_allowed(rig, "blocker")
            assert rig.bridge._mesh_availability == "online"
            assert "offline" not in rig.availability(offset)
        first_entries = tuple(entries)
        release.set()
        await asyncio.gather(*children, return_exceptions=True)
        await _turns(300)
        assert active == 0
        assert all(child not in rig.bridge._mesh_feedback_tasks for child in children)
        await rig.bridge.reconcile()
        await rig.drain()
        assert target in rig.mqtt.subscriptions
        assert target in rig.bridge._subscribed
        assert target in rig.bridge._by_cmd_topic
        assert await _native_allowed(rig, pid), "binding did not recover after actual child exit"
        assert len(entries) > len(first_entries), "ordinary reconcile did not retry discovery"
        retained = {topic: payload for topic, payload, retain in rig.mqtt.published if retain}
        assert retained[AVAILABILITY] == rig.bridge._mesh_availability == "online"
        assert "offline" not in rig.availability(offset)
        await rig.bridge.withdraw()
        assert target not in rig.mqtt.subscriptions
        assert not rig.bridge._by_cmd_topic
        assert not rig.bridge._subscribed
        assert not rig.bridge._mesh_feedback_tasks
        assert maximum <= 1 and registered_maximum <= 1, (
            "serial cancelled callers accumulated resistant binding work: "
            f"operations={maximum}, registered={registered_maximum}, stages={first_entries}"
        )
    finally:
        release.set()
        await asyncio.gather(*callers, *children, return_exceptions=True)
        await _turns(300)
