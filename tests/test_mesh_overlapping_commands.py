"""Delivery of command routes across overlapping current mesh reads."""

from __future__ import annotations

import asyncio

import pytest

from brilliant_mqtt.protocols import CommandSubscribeError
from tests.test_mesh_availability_ownership import _BrokerGate, _fault, _turns
from tests.test_mesh_availability_review_corrections import _native_allowed
from tests.test_mesh_capacity_removal import _load, _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


@pytest.mark.parametrize("stage", ["config", "state", "subscribe"])
async def test_repair_during_poll(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    r.raw.peripherals["new"] = _load()
    primary = "brilliant/mesh/new/set"
    aux = primary + "_enable_motion_score"
    entered, release = asyncio.Event(), asyncio.Event()
    sub, pub = r.mqtt.subscribe, r.mqtt.publish

    async def gate() -> None:
        if not entered.is_set():
            entered.set()
            await release.wait()

    async def subscribe(topic: str) -> None:
        if stage == "subscribe" and topic == primary:
            await gate()
        await sub(topic)

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if (stage == "config" and topic.endswith("/brilliant_mesh_new/config")) or (
            stage == "state" and topic == "brilliant/mesh/new/state"
        ):
            await gate()
        await pub(topic, payload, retain, qos)

    monkeypatch.setattr(r.mqtt, "subscribe", subscribe)
    monkeypatch.setattr(r.mqtt, "publish", publish)
    caller = asyncio.create_task(r.bridge.reconcile())
    try:
        await _until(entered.is_set)
        await r.bridge.poll_once()
        assert not await _native_allowed(r, "new")
    finally:
        release.set()
        await caller
    await r.drain()
    assert primary in r.mqtt.subscriptions and aux in r.mqtt.subscriptions
    assert await _native_allowed(r, "new")
    assert not r.bridge._mesh_feedback_tasks


@pytest.mark.parametrize("overlap", ["poll_once", "reconcile"])
async def test_successful_subscription_opens_binding_without_an_extra_pass(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, overlap: str
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    r.raw.peripherals["new"] = _load()
    target = "brilliant/mesh/new/set"
    entered, release = asyncio.Event(), asyncio.Event()
    sub = r.mqtt.subscribe

    async def subscribe(topic: str) -> None:
        if topic == target:
            entered.set()
            await release.wait()
        await sub(topic)

    monkeypatch.setattr(r.mqtt, "subscribe", subscribe)
    caller = asyncio.create_task(r.bridge.reconcile())
    try:
        await _until(entered.is_set)
        await (r.bridge.poll_once() if overlap == "poll_once" else r.bridge.reconcile())
        assert not await _native_allowed(r, "new")
    finally:
        release.set()
        await caller
    await r.drain()
    assert target in r.mqtt.subscriptions
    assert await _native_allowed(r, "new")


async def test_failed_auxiliary_removed_from_current_binding_does_not_block_primary(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    target = "brilliant/mesh/new/set"
    aux = target + "_enable_motion_score"
    r.raw.peripherals["new"] = _load()
    sub = r.mqtt.subscribe
    attempts: list[str] = []

    async def subscribe(topic: str) -> None:
        attempts.append(topic)
        if topic == aux and attempts.count(topic) == 1:
            raise CommandSubscribeError("failed once")
        await sub(topic)

    monkeypatch.setattr(r.mqtt, "subscribe", subscribe)
    with pytest.raises(CommandSubscribeError):
        await r.bridge.reconcile()
    r.raw.peripherals["new"].variables.pop("enable_motion_score")
    for _ in range(3):
        await r.bridge.reconcile()
        await r.bridge.poll_once()
        await r.drain()
    assert target in r.mqtt.subscriptions
    await r.mqtt.inject(target, '{"state":"OFF"}')
    assert r.harness.write_starts == ["ble_mesh"]


async def test_queued_acquisition_reinstalls_commands(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = capacity_rig
    expected = set(r.mqtt.subscriptions)
    assert len(expected) == 4
    active = True
    r.bridge._include = lambda did: active and did == "ble_mesh"
    gate = _BrokerGate(r, monkeypatch, "offline", resistant=True)
    await _fault(r)
    await gate.started()
    try:
        active = False
        await r.bridge.request_mesh_withdraw()
        await _turns()
        assert gate.cancelled.is_set()
        active = True
        await r.bridge.reconcile()
        assert not r.bridge.mesh_native_ready()
    finally:
        gate.release.set()
        await _turns()
    assert not r.bridge._mesh_feedback_tasks
    for _ in range(3):
        await r.bridge.poll_once(await r.adapter.get_all())
        await r.drain()
    assert r.bridge.mesh_native_ready()
    await r.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert set(r.mqtt.subscriptions) == expected
    assert r.harness.write_starts == ["ble_mesh"]
