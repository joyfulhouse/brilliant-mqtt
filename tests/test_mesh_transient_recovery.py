"""One odd or interrupted mesh read must not outlive the next good one."""

from __future__ import annotations

import asyncio
import json

import pytest

from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from tests.fakes import FakeMqtt, _RawDevice, _RawVariable, _StartHarness
from tests.test_mesh_capacity_removal import (
    _ModifiedVariable,
    _report,
    _Rig,
    _until,
    _WireVariable,
    capacity_rig,
)

__all__ = ["capacity_rig"]

_AVAILABILITY = "brilliant/mesh/availability"
_LOAD_SET = "brilliant/mesh/load/set"
_LIGHT_CONFIG = "homeassistant/light/brilliant_mesh_load/config"
_STATUS_CONFIG = "homeassistant/sensor/brilliant_mesh_load_mesh_write_status/config"


def _retained(mqtt: FakeMqtt) -> dict[str, str]:
    return {topic: payload for topic, payload, retain in mqtt.published if retain}


def _load_variables(rig: _Rig) -> dict[str, _RawVariable]:
    assert rig.raw.peripherals is not None
    return rig.raw.peripherals["load"].variables


@pytest.mark.parametrize("odd", ["none", "absent", "read_only"])
@pytest.mark.parametrize("pass_kind", ["poll", "reconcile"])
async def test_next_good_poll_restores_a_withdrawn_load(
    capacity_rig: _Rig, odd: str, pass_kind: str
) -> None:
    rig = capacity_rig
    await rig.drain()
    variables = _load_variables(rig)
    good = variables["on"]
    if odd == "none":
        variables["on"] = _RawVariable(None)
    elif odd == "absent":
        del variables["on"]
    else:
        variables["on"] = _RawVariable("1")
        variables["on"].externally_settable = False
    await (rig.bridge.poll_once() if pass_kind == "poll" else rig.bridge.reconcile())
    await rig.drain()
    # Losing the evidence still closes the control immediately.
    assert _retained(rig.mqtt)[_LIGHT_CONFIG] == ""
    assert _LOAD_SET not in rig.mqtt.subscriptions

    variables["on"] = good
    await rig.bridge.poll_once()
    await rig.drain()
    retained = _retained(rig.mqtt)
    assert retained[_LIGHT_CONFIG]
    assert retained[_STATUS_CONFIG]
    assert rig.mqtt.subscriptions.count(_LOAD_SET) == 1
    await rig.mqtt.inject(_LOAD_SET, '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]

    # Recovery is one rebuild, not a rebuild on every later poll.
    offset = len(rig.mqtt.published)
    await rig.bridge.poll_once()
    await rig.drain()
    assert not [t for t, _, _ in rig.mqtt.published[offset:] if t.endswith("/config")]


async def test_resync_repairs_retained_mesh_availability(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await rig.drain()
    offset = len(rig.mqtt.published)
    await rig.bridge.poll_once()
    await rig.drain()
    assert rig.availability(offset) == []

    entered, release = asyncio.Event(), asyncio.Event()
    publish = rig.mqtt.publish

    async def hold(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == _AVAILABILITY:
            entered.set()
            await release.wait()
        await publish(topic, payload, retain=retain, qos=qos)

    monkeypatch.setattr(rig.mqtt, "publish", hold)
    await rig.bridge.reconcile()
    await asyncio.wait_for(entered.wait(), 2)
    # The refresh repeats a value already in force, so commands stay open.
    assert rig.bridge.mesh_native_ready()
    release.set()
    await rig.drain()
    assert rig.availability(offset) == ["online"]


async def test_foreign_offline_is_corrected_before_the_next_resync(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    await rig.drain()
    offset = len(rig.mqtt.published)
    rig.bridge.repair_mesh_availability()
    assert rig.bridge.mesh_native_ready()
    await rig.drain()
    assert rig.availability(offset) == ["online"]


async def test_offline_is_not_contradicted_while_the_mesh_is_unusable(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    await rig.drain()
    rig.raw.peripherals = None
    await rig.bridge.poll_once()
    await rig.drain()
    assert rig.availability()[-1] == "offline"
    offset = len(rig.mqtt.published)
    # The echo of this bridge's own offline must not turn into an online.
    rig.bridge.repair_mesh_availability()
    await rig.drain()
    assert rig.availability(offset) == []


async def test_missing_mesh_device_reports_offline_once(monkeypatch: pytest.MonkeyPatch) -> None:
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    mqtt = FakeMqtt()
    bridge = Bridge(adapter, mqtt, "mesh", include=lambda device_id: device_id == "ble_mesh")
    await adapter.start()

    async def get_device(device_id: str) -> _RawDevice | None:
        return None if device_id == "ble_mesh" else _RawDevice(device_id, {})

    monkeypatch.setattr(harness.observers[0], "get_device", get_device, raising=False)
    try:
        await bridge.reconcile()
        for _ in range(5):
            await bridge.poll_once()
            await asyncio.sleep(0)
        assert [p for t, p, _ in mqtt.published if t == _AVAILABILITY] == ["offline"]
    finally:
        await bridge.shutdown_mesh_feedback()
        await bridge.shutdown_wired_feedback()
        await adapter.shutdown()


async def test_write_from_an_old_session_does_not_cancel_the_poll(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await rig.drain()
    harness = rig.harness
    harness.write_release.clear()
    command = asyncio.create_task(rig.mqtt.inject(_LOAD_SET, '{"state":"OFF"}'))
    await _until(lambda: len(harness.write_starts) == 1)
    harness.procs[0].reconnect_cbs[0]()
    for _ in range(60):
        await asyncio.sleep(0)
    await rig.drain()

    entered, release = asyncio.Event(), asyncio.Event()
    publish = rig.mqtt.publish

    async def hold(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/load/state" and not entered.is_set():
            entered.set()
            await release.wait()
        await publish(topic, payload, retain=retain, qos=qos)

    monkeypatch.setattr(rig.mqtt, "publish", hold)
    _load_variables(rig)["motion_score"] = _RawVariable("99")
    poll = asyncio.create_task(rig.bridge.poll_once())
    await asyncio.wait_for(entered.wait(), 2)
    harness.write_release.set()
    await asyncio.wait({poll}, timeout=2)
    release.set()
    assert poll.done()
    # An escaped cancellation would end the agent's main loop.
    assert not poll.cancelled()
    poll.result()
    await asyncio.gather(command, return_exceptions=True)
    # The interrupted publish is not cached as sent, so the state still arrives.
    await rig.bridge.poll_once()
    await rig.drain()
    states = [p for t, p, _ in rig.mqtt.published if t == "brilliant/mesh/load/state"]
    assert json.loads(states[-1])["motion_score"] == 99


@pytest.mark.parametrize("held", ["config", "unsubscribe"])
async def test_good_poll_during_a_withdrawal_still_restores_the_load(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, held: str
) -> None:
    rig = capacity_rig
    await rig.drain()
    variables = _load_variables(rig)
    good = variables["on"]
    entered, release = asyncio.Event(), asyncio.Event()
    publish, unsubscribe = rig.mqtt.publish, rig.mqtt.unsubscribe

    async def hold_publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        await publish(topic, payload, retain=retain, qos=qos)
        if held == "config" and (topic, payload) == (_LIGHT_CONFIG, "") and not entered.is_set():
            entered.set()
            await release.wait()

    async def hold_unsubscribe(topic: str) -> None:
        await unsubscribe(topic)
        if held == "unsubscribe" and topic == _LOAD_SET and not entered.is_set():
            entered.set()
            await release.wait()

    monkeypatch.setattr(rig.mqtt, "publish", hold_publish)
    monkeypatch.setattr(rig.mqtt, "unsubscribe", hold_unsubscribe)
    variables["on"] = _RawVariable("1")
    variables["on"].externally_settable = False
    report = _report("load")
    report.modified_variables = [
        _ModifiedVariable("on", _WireVariable("on", "1", externally_settable=False))
    ]
    push = asyncio.create_task(rig.notify([report]))
    await asyncio.wait_for(entered.wait(), 2)

    # The good read lands before the withdrawal has finished its cleanup.
    variables["on"] = good
    poll = asyncio.create_task(rig.bridge.poll_once())
    for _ in range(100):
        await asyncio.sleep(0)
    release.set()
    await asyncio.gather(poll, push)
    await rig.drain()
    await rig.bridge.poll_once()
    await rig.drain()
    assert _retained(rig.mqtt)[_LIGHT_CONFIG]
    assert _LOAD_SET in rig.mqtt.subscriptions
