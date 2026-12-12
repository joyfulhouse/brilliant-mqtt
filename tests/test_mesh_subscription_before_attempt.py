"""A topic skipped before a SUBSCRIBE starts must remain retryable."""

from __future__ import annotations

import asyncio

import pytest

from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.mapping import _discovery_object_id
from tests.fakes import FakeMqtt, _RawDevice, _RawPeripheral, _RawVariable, _StartHarness


async def _turns() -> None:
    for _ in range(300):
        await asyncio.sleep(0)


async def test_rebinding_while_subscription_waits_for_cancelled_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _exercise_subscription_wait(monkeypatch, cancel_waiter=False)


async def test_cancellation_while_subscription_waits_for_cancelled_config(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await _exercise_subscription_wait(monkeypatch, cancel_waiter=True)


async def _exercise_subscription_wait(
    monkeypatch: pytest.MonkeyPatch, *, cancel_waiter: bool
) -> None:
    harness = _StartHarness(monkeypatch)
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    mqtt = FakeMqtt()
    bridge = Bridge(adapter, mqtt, "mesh", include=lambda did: did == "ble_mesh")
    load = _RawPeripheral()
    load.peripheral_type = 27
    raw = _RawDevice("ble_mesh", {"load": load})
    await adapter.start()

    async def read(did: str) -> _RawDevice:
        return raw if did == "ble_mesh" else _RawDevice(did, {})

    monkeypatch.setattr(harness.observers[0], "get_device", read, raising=False)
    await bridge.reconcile()
    await _turns()
    new = _RawPeripheral()
    new.peripheral_type = 27
    assert raw.peripherals is not None
    raw.peripherals["new"] = new
    config = f"/{_discovery_object_id('mesh', 'new')}/config"
    target = "brilliant/mesh/new/set"
    blocked, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    state_entered, finish_state = asyncio.Event(), asyncio.Event()
    publish, subscribe = mqtt.publish, mqtt.subscribe
    attempts: list[str] = []

    async def gated_publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic.endswith(config) and payload and not blocked.is_set():
            blocked.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
            raise asyncio.CancelledError
        if topic == "brilliant/mesh/new/state":
            state_entered.set()
            await finish_state.wait()
        await publish(topic, payload, retain, qos)

    async def count_attempt(topic: str) -> None:
        if topic == target:
            attempts.append(topic)
        await subscribe(topic)

    monkeypatch.setattr(mqtt, "publish", gated_publish)
    monkeypatch.setattr(mqtt, "subscribe", count_attempt)
    callers = [asyncio.create_task(bridge.reconcile())]
    try:
        await _turns()
        assert blocked.is_set() and not callers[0].done()
        callers.append(asyncio.create_task(bridge.reconcile()))
        await _turns()
        assert state_entered.is_set() and not callers[1].done()
        assert callers[0].cancel()
        await _turns()
        assert cancelled.is_set()
        finish_state.set()
        await _turns()
        assert target in bridge._by_cmd_topic
        if cancel_waiter:
            assert not callers[1].done()
            assert not attempts
            children = list(bridge._mesh_feedback_tasks)
            assert len(children) == 1 and not children[0].done()
            assert callers[1].cancel()
            await _turns()
            assert callers[1].done() and callers[1].cancelled()
            assert children[0] in bridge._mesh_feedback_tasks and not children[0].done()
            assert target in bridge._by_cmd_topic
            assert not attempts
        else:
            old_generation = bridge._command_generation["new"]
            new.variables["max_intensity_value"] = _RawVariable("500")
            await bridge.poll_once()
            assert bridge._command_generation["new"] != old_generation
        release.set()
        await _turns()
        assert all(t.done() for t in callers)
        with pytest.raises(asyncio.CancelledError):
            await callers[0]
        if cancel_waiter:
            with pytest.raises(asyncio.CancelledError):
                await callers[1]
        else:
            await callers[1]
        for _ in range(2):
            await bridge.reconcile()
            await _turns()
        assert target in bridge._by_cmd_topic
        assert not bridge._mesh_feedback_tasks
        assert target in mqtt.subscriptions, "surviving topic was never subscribed"
        assert attempts == [target]
        assert mqtt.subscriptions.count(target) == 1
        assert target in bridge._subscribed
    finally:
        release.set()
        finish_state.set()
        await asyncio.gather(*callers, return_exceptions=True)
        await bridge.shutdown_mesh_feedback()
        await bridge.shutdown_wired_feedback()
        await adapter.shutdown()
