"""A delivered binding can open while an omitted reservation stays pending."""

from __future__ import annotations

import asyncio

import pytest

from brilliant_mqtt.mapping import _discovery_object_id
from brilliant_mqtt.virtual_sliders import encode_slider_config
from tests.fakes import _RawPeripheral, _RawVariable
from tests.test_mesh_availability_ownership import INFRASTRUCTURE, _turns
from tests.test_mesh_availability_review_corrections import _native_allowed
from tests.test_mesh_capacity_removal import _load, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


def _infrastructure(switch_id: str) -> _RawPeripheral:
    raw = _load()
    raw.peripheral_type = 20
    raw.variables = {"slider_config": _RawVariable(encode_slider_config("ble_mesh", switch_id))}
    return raw


async def test_delivered_new_bindings_open_without_admitting_omitted_reservations(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals[INFRASTRUCTURE] = _infrastructure("abc")
    await rig.bridge.reconcile()
    await rig.drain()
    admitted = dict(rig.raw.peripherals)
    omitted = {"pending": _load(), "switch_config:pending": _infrastructure("pending")}
    delivered = {"delivered": _load(), "switch_config:delivered": _infrastructure("delivered")}
    rig.raw.peripherals = {**admitted, **omitted}
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish
    suffix = f"/{_discovery_object_id('mesh', 'pending')}/config"

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic.endswith(suffix) and payload:
            entered.set()
            await release.wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    offset = len(rig.mqtt.published)
    older = asyncio.create_task(rig.bridge.reconcile())
    try:
        await _turns(300)
        assert entered.is_set() and not older.done()
        assert not await _native_allowed(rig, "pending")
        assert not await _native_allowed(rig, "switch_config:pending")
        rig.raw.peripherals = {**admitted, **delivered}
        await rig.bridge.reconcile()
        await rig.drain()
        assert not older.done()
        assert await _native_allowed(rig, "load")
        assert await _native_allowed(rig, INFRASTRUCTURE)
        allowed = {pid: await _native_allowed(rig, pid) for pid in (*omitted, *delivered)}
        expected = {pid: pid in delivered for pid in allowed}
        assert allowed == expected, f"delivery admission differs from binding settlement: {allowed}"
        assert rig.bridge.mesh_native_ready()
        assert rig.bridge._mesh_availability == "online"
        assert "offline" not in rig.availability(offset)
        release.set()
        await older
        await rig.drain()
        assert rig.bridge.mesh_native_ready(), "exited overlap kept global native readiness closed"
        for pid in delivered:
            assert await _native_allowed(rig, pid)
        rig.raw.peripherals = {**admitted, **omitted, **delivered}
        await rig.bridge.reconcile()
        await rig.drain()
        for pid in (*omitted, *delivered):
            assert await _native_allowed(rig, pid)
        assert "offline" not in rig.availability(offset)
        assert not rig.bridge._mesh_feedback_tasks
    finally:
        release.set()
        await asyncio.gather(older, return_exceptions=True)
        await rig.drain()
