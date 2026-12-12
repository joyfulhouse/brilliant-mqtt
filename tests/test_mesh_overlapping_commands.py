"""Delivery of command routes across overlapping current mesh reads."""

from __future__ import annotations

import asyncio

import pytest

from brilliant_mqtt.protocols import CommandSubscribeError
from tests.fakes import _RawDevice, _RawVariable
from tests.test_mesh_availability_ownership import _BrokerGate, _fault, _turns
from tests.test_mesh_availability_review_corrections import _native_allowed
from tests.test_mesh_capacity_removal import _load, _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


@pytest.mark.parametrize("stage", ["config", "state", "subscribe"])
@pytest.mark.parametrize("change", ["unchanged", "reading", "rename", "add_aux"])
async def test_repair_during_poll(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, stage: str, change: str
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    r.raw.peripherals["new"] = _load()
    new = r.raw.peripherals["new"]
    if change == "add_aux":
        new.variables.pop("enable_motion_score")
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
        if change == "rename":
            new.name = "Updated"
        if change == "add_aux":
            new.variables["enable_motion_score"] = _RawVariable("1")
        if change == "reading":
            reading, finish = asyncio.Event(), asyncio.Event()
            observer = r.harness.observers[0]
            get = observer.get_device

            async def read(did: str) -> _RawDevice:
                if did == "ble_mesh":
                    reading.set()
                    await finish.wait()
                result = await get(did)
                assert isinstance(result, _RawDevice)
                return result

            monkeypatch.setattr(observer, "get_device", read)
            poll = asyncio.create_task(r.bridge.poll_once())
            try:
                await _until(reading.is_set)
                release.set()
                await caller
                assert not await _native_allowed(r, "new")
            finally:
                finish.set()
                await poll
        else:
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


@pytest.mark.parametrize("auxiliary", [False, True])
@pytest.mark.parametrize("outcome", ["poll_success", "poll_failure", "reconcile_success"])
async def test_changed_scale_waits_for_current_routes(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, auxiliary: bool, outcome: str
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    new = _load()
    r.raw.peripherals["new"] = new
    new.variables.update(intensity=_RawVariable("40"), max_intensity_value=_RawVariable("1000"))
    primary = "brilliant/mesh/new/set"
    aux = primary + "_enable_motion_score"
    target = aux if auxiliary else primary
    entered, release = asyncio.Event(), asyncio.Event()
    sub = r.mqtt.subscribe

    async def subscribe(topic: str) -> None:
        if topic == target and not entered.is_set():
            entered.set()
            await release.wait()
            if outcome == "poll_failure":
                raise CommandSubscribeError("first SUBACK failed")
        await sub(topic)

    monkeypatch.setattr(r.mqtt, "subscribe", subscribe)
    caller = asyncio.create_task(r.bridge.reconcile())
    try:
        await _until(entered.is_set)
        new.variables["max_intensity_value"].value = "500"
        if outcome == "reconcile_success":
            await r.bridge.reconcile()
        else:
            await r.bridge.poll_once()
        assert r.bridge._devices["new"].max_intensity == 500
        assert not await _native_allowed(r, "new")
        release.set()
        if outcome == "poll_failure":
            with pytest.raises(CommandSubscribeError):
                await caller
            assert not await _native_allowed(r, "new")
            await r.bridge.poll_once()
            assert not await _native_allowed(r, "new")
            await r.bridge.reconcile()
        else:
            await caller
        assert r.mqtt.subscriptions.count(primary) == r.mqtt.subscriptions.count(aux) == 1
        await r.mqtt.inject(primary, '{"brightness":255}')
        assert r.harness.write_starts == ["ble_mesh"]
    finally:
        release.set()
        await asyncio.gather(caller, return_exceptions=True)


@pytest.mark.parametrize("lost_ack", [True, False])
async def test_removed_aux_keeps_cleanup_without_dispatch(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, lost_ack: bool
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    r.raw.peripherals["new"] = _load()
    primary = "brilliant/mesh/new/set"
    aux = primary + "_enable_motion_score"
    sub = r.mqtt.subscribe

    async def subscribe(topic: str) -> None:
        await sub(topic)
        if topic == aux and lost_ack:
            raise CommandSubscribeError("lost SUBACK")

    monkeypatch.setattr(r.mqtt, "subscribe", subscribe)
    if lost_ack:
        with pytest.raises(CommandSubscribeError):
            await r.bridge.reconcile()
    else:
        await r.bridge.reconcile()
    r.raw.peripherals["new"].variables.pop("enable_motion_score")
    await r.bridge.poll_once()
    assert aux in r.mqtt.subscriptions
    await r.mqtt.inject(aux, "OFF")
    assert not r.harness.write_starts
    await r.mqtt.inject(primary, '{"state":"OFF"}')
    assert r.harness.write_starts == ["ble_mesh"]
    await r.bridge.withdraw()
    assert aux in r.mqtt.unsubscriptions and aux not in r.mqtt.subscriptions
