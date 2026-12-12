"""Surviving subscription retry after an ordinary error crosses rebinding.

The first schedule also runs unchanged on main.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass

import pytest

from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.protocols import CommandSubscribeError
from tests.fakes import FakeMqtt, _RawDevice, _RawPeripheral, _RawVariable, _StartHarness

_TARGET = "brilliant/mesh/new/set"


async def _turns() -> None:
    for _ in range(300):
        await asyncio.sleep(0)


@dataclass
class _Attempt:
    bridge: Bridge
    mqtt: FakeMqtt
    harness: _StartHarness
    new: _RawPeripheral
    caller: asyncio.Task[None]
    child: asyncio.Task[object]
    cancelled: asyncio.Event
    release: asyncio.Event
    attempts: list[str]

    async def check_installation(self) -> None:
        assert _TARGET in self.mqtt.subscriptions, (
            "failed SUBSCRIBE cached across surviving rebinding"
        )
        assert self.mqtt.subscriptions.count(_TARGET) == 1
        assert self.attempts == [_TARGET, _TARGET]
        assert _TARGET in self.bridge._subscribed
        assert _TARGET in self.bridge._by_cmd_topic
        assert not self.bridge._mesh_feedback_tasks
        installed = list(self.mqtt.subscriptions)
        await self.bridge.reconcile()
        await _turns()
        assert self.mqtt.subscriptions == installed
        assert self.attempts == [_TARGET, _TARGET]


@pytest.fixture
async def attempt(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Attempt]:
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
    cancelled = asyncio.Event()
    entered, release = asyncio.Event(), asyncio.Event()
    subscribe = mqtt.subscribe
    attempts: list[str] = []
    children: list[asyncio.Task[object]] = []

    async def gated_subscribe(topic: str) -> None:
        if topic == _TARGET:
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
                raise CommandSubscribeError("synthetic first SUBACK failure")
        await subscribe(topic)

    monkeypatch.setattr(mqtt, "subscribe", gated_subscribe)
    caller = asyncio.create_task(bridge.reconcile())
    try:
        await _turns()
        assert entered.is_set() and not caller.done()
        assert _TARGET not in mqtt.subscriptions
        yield _Attempt(
            bridge, mqtt, harness, new, caller, children[0], cancelled, release, attempts
        )
    finally:
        release.set()
        await asyncio.gather(caller, *children, return_exceptions=True)
        await bridge.shutdown_mesh_feedback()
        await bridge.shutdown_wired_feedback()
        await adapter.shutdown()


async def test_failed_subscription_retries_when_surviving_binding_changed(
    attempt: _Attempt,
) -> None:
    bridge = attempt.bridge
    old_generation = bridge._command_generation["new"]
    attempt.new.variables["max_intensity_value"] = _RawVariable("500")
    await bridge.reconcile()
    await _turns()
    assert bridge._command_generation["new"] != old_generation
    assert not attempt.caller.done(), "original subscription did not remain in flight"
    assert not attempt.cancelled.is_set()
    attempt.release.set()
    with pytest.raises(CommandSubscribeError):
        await attempt.caller
    await _turns()
    await bridge.reconcile()
    await _turns()
    await attempt.check_installation()


async def test_resistant_subscription_fails_after_caller_cancellation_and_rebinding(
    attempt: _Attempt,
) -> None:
    bridge = attempt.bridge
    old_generation = bridge._command_generation["new"]
    assert attempt.caller.cancel()
    await _turns()
    assert attempt.caller.done() and attempt.caller.cancelled()
    with pytest.raises(asyncio.CancelledError):
        await attempt.caller
    assert attempt.cancelled.is_set() and not attempt.child.done()
    attempt.new.variables["max_intensity_value"] = _RawVariable("500")
    replacement = asyncio.create_task(bridge.reconcile())
    try:
        await _turns()
        assert bridge._command_generation["new"] != old_generation
        assert not replacement.done() and not attempt.child.done()
        assert attempt.child in bridge._mesh_feedback_tasks
        assert _TARGET in bridge._by_cmd_topic
        assert _TARGET in bridge._subscribed
        assert _TARGET not in attempt.mqtt.subscriptions
        assert _TARGET not in attempt.mqtt.unsubscriptions
        assert attempt.attempts == [_TARGET]
        attempt.release.set()
        await _turns()
        assert attempt.child.done()
        assert isinstance(attempt.child.exception(), CommandSubscribeError)
        assert attempt.child not in bridge._mesh_feedback_tasks
        assert replacement.done()
        await replacement
        await attempt.check_installation()
        attempt.harness.gated_writes = True
        attempt.harness.write_release.set()
        await attempt.mqtt.inject(_TARGET, '{"state":"OFF"}')
        assert attempt.harness.write_starts == ["ble_mesh"]
        await bridge.withdraw()
        assert _TARGET not in attempt.mqtt.subscriptions
        assert not bridge._subscribed
        assert not bridge._by_cmd_topic
        assert not bridge._mesh_feedback_tasks
    finally:
        attempt.release.set()
        await asyncio.gather(replacement, return_exceptions=True)
