"""Differing complete reads cannot settle omitted pending bindings."""

from __future__ import annotations

import asyncio

import pytest

from brilliant_mqtt.mapping import _discovery_object_id
from brilliant_mqtt.virtual_sliders import encode_slider_config
from tests.fakes import _RawVariable
from tests.test_mesh_availability_ownership import AVAILABILITY, INFRASTRUCTURE, _turns
from tests.test_mesh_availability_review_corrections import _native_allowed
from tests.test_mesh_capacity_removal import _load, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


@pytest.mark.parametrize("first_to_finish", ["newer", "older"])
async def test_differing_nonempty_reads_preserve_omitted_pending_bindings(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, first_to_finish: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    infrastructure = _load()
    infrastructure.peripheral_type = 20
    infrastructure.variables = {
        "slider_config": _RawVariable(encode_slider_config("ble_mesh", "abc"))
    }
    rig.raw.peripherals[INFRASTRUCTURE] = infrastructure
    await rig.bridge.reconcile()
    await rig.drain()
    rig.raw.peripherals["new"] = _load()
    new_infrastructure = _load()
    new_infrastructure.peripheral_type = 20
    new_infrastructure.variables = {
        "slider_config": _RawVariable(encode_slider_config("ble_mesh", "new"))
    }
    rig.raw.peripherals["switch_config:new"] = new_infrastructure
    rig.raw.peripherals["blocker"].variables["max_intensity_value"] = _RawVariable("500")
    fitting = dict(rig.raw.peripherals)
    pending = ("new", "switch_config:new", "blocker")
    entered = {name: asyncio.Event() for name in ("older", "newer")}
    release = {name: asyncio.Event() for name in entered}
    original = rig.mqtt.publish
    older_suffix = f"/{_discovery_object_id('mesh', 'new')}/config"
    newer_suffix = f"/{_discovery_object_id('mesh', 'load')}/config"

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        gate = None
        if payload and topic.startswith("homeassistant/"):
            if topic.endswith(older_suffix):
                gate = "older"
            elif entered["older"].is_set() and topic.endswith(newer_suffix):
                gate = "newer"
        if gate is not None:
            entered[gate].set()
            await release[gate].wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    offset = len(rig.mqtt.published)
    callers = {"older": asyncio.create_task(rig.bridge.reconcile())}

    async def healthy() -> None:
        assert rig.bridge._mesh_availability == "online"
        assert await _native_allowed(rig, "load")
        assert await _native_allowed(rig, INFRASTRUCTURE)
        assert "offline" not in rig.availability(offset)

    async def refused() -> None:
        assert set(pending) <= rig.bridge._tracked_mesh_ids()
        allowed = {pid: await _native_allowed(rig, pid) for pid in pending}
        assert not any(allowed.values()), f"omitted pending bindings started native RPCs: {allowed}"

    try:
        await _turns(300)
        assert entered["older"].is_set() and not callers["older"].done()
        await healthy()
        await refused()
        # Absence in this newer NONEMPTY read does not retire A's reservations.
        rig.raw.peripherals = {pid: fitting[pid] for pid in ("load", INFRASTRUCTURE)}
        callers["newer"] = asyncio.create_task(rig.bridge.reconcile())
        await _turns(300)
        assert entered["newer"].is_set() and not callers["newer"].done()
        await healthy()
        await refused()
        release[first_to_finish].set()
        await _turns(300)
        assert callers[first_to_finish].done()
        await callers[first_to_finish]
        other = "older" if first_to_finish == "newer" else "newer"
        assert not callers[other].done(), "overlap did not retain the other delivery"
        await healthy()
        if first_to_finish == "newer":
            await refused()
        release[other].set()
        await asyncio.gather(*callers.values())
        rig.raw.peripherals = fitting
        await rig.bridge.reconcile()
        await rig.drain()
        for pid in pending:
            assert await _native_allowed(rig, pid), (
                f"current delivered binding stayed closed: {pid}"
            )
        await healthy()
        retained = {topic: payload for topic, payload, retain in rig.mqtt.published if retain}
        assert retained[AVAILABILITY] == "online"
        assert not rig.bridge._mesh_feedback_tasks
    finally:
        for event in release.values():
            event.set()
        await asyncio.gather(*callers.values(), return_exceptions=True)
        await rig.drain()
