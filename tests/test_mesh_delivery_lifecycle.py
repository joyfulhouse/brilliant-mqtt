"""Mesh delivery, cancellation and lifecycle schedules from the first external review."""

from __future__ import annotations

import asyncio

import pytest

from brilliant_mqtt.commands import VarSet
from tests.fakes import _RawDevice, _RawVariable
from tests.test_mesh_availability_review_corrections import _native_allowed
from tests.test_mesh_capacity_removal import _load, _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig
from tests.test_mesh_retirement_review import _delete_device


async def test_older_reconcile_cannot_restore_obsolete_brightness_scale(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    obs = r.harness.observers[0]
    write = obs.request_set_variables_in_peripheral
    issued: list[dict[str, str]] = []

    async def record(peripheral_id: str, values: dict[str, str], *, device_id: str) -> str:
        issued.append(values.copy())
        result = await write(peripheral_id, values, device_id=device_id)
        assert isinstance(result, str)
        return result

    monkeypatch.setattr(obs, "request_set_variables_in_peripheral", record)
    p = r.raw.peripherals["blocker"]
    p.variables.update(intensity=_RawVariable("40"), max_intensity_value=_RawVariable("1000"))
    enter, release = asyncio.Event(), asyncio.Event()
    publish = r.mqtt.publish

    async def gate(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic.endswith("/brilliant_mesh_load/config") and not enter.is_set():
            enter.set()
            await release.wait()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(r.mqtt, "publish", gate)
    old = asyncio.create_task(r.bridge.reconcile())
    try:
        await _until(enter.is_set)
        assert not r.bridge._mesh_can_write("blocker")
        p.variables["max_intensity_value"].value = "500"
        await r.bridge.poll_once()
        assert r.bridge._devices["blocker"].max_intensity == 500 and r.bridge._mesh_can_write(
            "blocker"
        )
    finally:
        release.set()
        await old
    await r.mqtt.inject("brilliant/mesh/blocker/set", '{"brightness":255}')

    assert issued == [{"intensity": "500"}]


async def test_deletion_does_not_hide_poll_cancellation_during_state_publish(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    enter, release = asyncio.Event(), asyncio.Event()
    publish = r.mqtt.publish

    async def gate(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if payload and topic == "brilliant/mesh/load/state":
            enter.set()
            await release.wait()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(r.mqtt, "publish", gate)
    r.raw.peripherals["load"].variables["on"].value = "0"
    caller = asyncio.create_task(r.bridge.poll_once())
    try:
        await _until(enter.is_set)
        await _delete_device(r)
        assert caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
    finally:
        release.set()
        await r.drain()


async def test_read_begun_during_cleanup_cannot_reopen_mesh(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    start, release, read, finish = [asyncio.Event() for i in range(4)]
    obs = r.harness.observers[0]
    unsubscribe = r.mqtt.unsubscribe
    get = obs.get_device

    async def unsub(topic: str) -> None:
        start.set()
        await release.wait()
        await unsubscribe(topic)

    async def wait(did: str) -> _RawDevice:
        raw = await get(did)
        assert isinstance(raw, _RawDevice)
        if did == "ble_mesh":
            read.set()
            await finish.wait()
        return raw

    monkeypatch.setattr(r.mqtt, "unsubscribe", unsub)
    monkeypatch.setattr(obs, "get_device", wait)
    await _delete_device(r)
    await _until(start.is_set)
    pending = asyncio.create_task(r.bridge.poll_once())
    try:
        await _until(read.is_set)
        assert r.bridge._retiring_mesh_ids()
        release.set()
        await r.drain()
        assert not r.bridge._retiring_mesh_ids()
    finally:
        release.set()
        finish.set()
        await pending
    await r.drain()
    if r.bridge.mesh_native_ready():
        await r.adapter.set_variables("ble_mesh", "load", [VarSet("on", "0")])

    assert not r.bridge.mesh_native_ready()
    assert not r.harness.write_starts
    await r.bridge.poll_once()
    await r.drain()
    assert r.bridge.mesh_native_ready()


async def test_withdrawn_cleanup_stops_before_new_term(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    leader = True
    r.bridge._include = lambda did: leader and did == "ble_mesh"
    start, release, cancelled = [asyncio.Event() for i in range(3)]
    unsub = r.mqtt.unsubscribe

    async def pause(topic: str) -> None:
        if topic == "brilliant/mesh/load/set":
            start.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
        await unsub(topic)

    monkeypatch.setattr(r.mqtt, "unsubscribe", pause)
    try:
        await _delete_device(r)
        await _until(start.is_set)
        leader = False
        await r.bridge.request_mesh_withdraw()
        await _until(cancelled.is_set)
        leader = True
        await r.bridge.reconcile()
        assert r.bridge._mesh_acquire_pending
        barrier = r.bridge._mesh_task("brilliant-mqtt-mesh-withdraw")
        assert barrier
        offset = len(r.mqtt.published)
    finally:
        release.set()
    await barrier

    assert r.mqtt.published[offset:] == []


async def test_pending_reconnect_cannot_reopen_final_shutdown(capacity_rig: _Rig) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    entered, release = asyncio.Event(), asyncio.Event()

    async def callback() -> None:
        entered.set()
        await release.wait()
        await r.bridge.reconcile()

    r.adapter.on_reconnect(callback)
    r.adapter._on_proc_reconnect()
    try:
        await _until(entered.is_set)
        await r.bridge.shutdown_mesh_feedback()
        assert not r.bridge.mesh_native_ready()
        offset = len(r.mqtt.published)
    finally:
        release.set()
    await asyncio.gather(*tuple(r.adapter._pending_tasks))
    await r.drain()

    assert r.availability(offset) == [] and not r.bridge.mesh_native_ready()


async def test_newer_delivery_releases_its_own_binding_after_older_reconcile(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    p = r.raw.peripherals["blocker"]
    p.variables.update(intensity=_RawVariable("40"), max_intensity_value=_RawVariable("1000"))
    await r.bridge.reconcile()
    entered = [asyncio.Event(), asyncio.Event()]
    release = [asyncio.Event(), asyncio.Event()]
    publish = r.mqtt.publish

    async def gate(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic.endswith("/brilliant_mesh_load/config"):
            i = int(entered[0].is_set())
            entered[i].set()
            await release[i].wait()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(r.mqtt, "publish", gate)
    callers = []
    try:
        for i, n in enumerate(("1000", "500")):
            p.variables["max_intensity_value"].value = n
            callers.append(asyncio.create_task(r.bridge.reconcile()))
            await _until(entered[i].is_set)
        release[0].set()
        await callers[0]
        release[1].set()
        await callers[1]
        await r.drain()

        assert await _native_allowed(r, "blocker")
    finally:
        for e in release:
            e.set()
        await asyncio.gather(*callers, return_exceptions=True)


async def test_availability_owner_is_independent_of_peripheral_names(capacity_rig: _Rig) -> None:
    r = capacity_rig
    assert r.raw.peripherals is not None
    r.raw.peripherals["@availability"] = _load()
    await r.bridge.reconcile()
    assert "@availability" in r.bridge._devices
    await _delete_device(r)
    await r.drain()

    assert r.availability()[-1] == "offline"


@pytest.mark.parametrize("new_source", (False, True))
async def test_old_overflow_read_preserves_newer_fitting_authority(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, new_source: bool
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    before = _RawDevice("ble_mesh", {f"previous-{i}": _load() for i in range(257)})
    entered, release = asyncio.Event(), asyncio.Event()

    async def read(device_id: str) -> _RawDevice:
        if device_id != "ble_mesh":
            return _RawDevice(device_id, {})
        if not entered.is_set():
            entered.set()
            await release.wait()
            return before
        return rig.raw

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    old = asyncio.create_task(rig.adapter.get_all())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        if new_source:
            rig.adapter._on_proc_reconnect()
        rig.raw.peripherals["new"] = _load()
        rig.raw.peripherals["load"].variables["on"].value = "0"
        await rig.bridge.reconcile()
        release.set()
        await asyncio.wait_for(old, 2)
    finally:
        release.set()
        await asyncio.gather(old, return_exceptions=True)
    await rig.drain()
    assert "new" in rig.bridge._devices
    assert rig.availability()[-1] == "online"
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]
