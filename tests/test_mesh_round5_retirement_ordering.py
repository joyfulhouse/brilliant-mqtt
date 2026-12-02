"""Finite foreign reconnect schedules at the capacity and absence seams."""

from __future__ import annotations

import asyncio
import copy
import json
import threading

import pytest

from tests.fakes import _RawDevice
from tests.mesh_regression_support import turns
from tests.test_mesh_bridge_integration import Connected
from tests.test_mesh_bridge_integration import connected as connected
from tests.test_mesh_review_corrections import assert_routing_indexes, states
from tests.test_mesh_round5_corrections import availability


def foreign_reconnect(rig: Connected) -> None:
    published = threading.Event()

    def hook() -> None:
        rig.harness.procs[0].reconnect_cbs[0]()
        published.set()

    thread = threading.Thread(target=hook)
    thread.start()
    assert published.wait(2)
    thread.join(2)
    assert not thread.is_alive()


@pytest.mark.parametrize("hooks", [1, 2, 3])
@pytest.mark.parametrize("present", [False, True], ids=["removed", "reappeared"])
async def test_capacity_null_acceptance_precedes_cleanup_and_online(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, hooks: int, present: bool
) -> None:
    rig = connected
    registry, driver = rig.bridge.mesh_registry, rig.bridge.mesh_driver
    assert registry is not None and driver is not None and rig.raw.peripherals is not None
    original = rig.owner()
    retained = copy.deepcopy(rig.raw.peripherals)
    rig.raw.peripherals.update(
        {f"overflow-{i}": copy.deepcopy(retained["blocker"]) for i in range(255)}
    )
    reads: list[str] = []
    native = rig.harness.observers[0].get_device

    async def read(device_id: str) -> _RawDevice:
        reads.append(device_id)
        result = await native(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    revoke = rig.adapter.revoke_mesh_waiting
    calls = 0

    def interrupt() -> None:
        nonlocal calls
        calls += 1
        revoke()
        if calls <= hooks:
            foreign_reconnect(rig)

    accepted: list[str] = []
    entered, release = asyncio.Event(), asyncio.Event()
    publish = rig.mqtt.publish
    cfg = "homeassistant/light/brilliant_mesh_load/config"

    async def gated(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/load/state" and json.loads(payload)["state"] is None:
            entered.set()
            await release.wait()
            accepted.append("null")
        if topic == cfg and payload == "":
            assert "null" in accepted
            accepted.append("tombstone")
        if topic == "brilliant/mesh/availability" and payload == "online":
            assert not registry.retired
            if not present:
                assert "null" in accepted
                assert "tombstone" in accepted
                assert "brilliant/mesh/load/set" in rig.mqtt.unsubscriptions
                assert "load" not in driver.peripheral_ids
            accepted.append("online")
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", gated)
    repair: asyncio.Task[None] | None = None
    try:
        with monkeypatch.context() as scope:
            scope.setattr(rig.adapter, "revoke_mesh_waiting", interrupt)
            await rig.adapter.get_all()
            await turns(100)
        assert calls == hooks + 1
        assert registry.disabled and not registry.owners
        assert registry.retired
        assert all(
            owner.retired and owner.generation == rig.adapter.capture_generation
            for owner in registry.retired.values()
        )
        await asyncio.wait_for(entered.wait(), 2)
        assert availability(rig) == "offline"
        assert "load" in driver.peripheral_ids and "tombstone" not in accepted
        rig.raw.peripherals = retained if present else {"blocker": retained["blocker"]}
        repair = asyncio.create_task(rig.bridge.poll_once())
        await turns(100)
        if not present:
            assert availability(rig) == "offline" and "online" not in accepted
        release.set()
        await asyncio.wait_for(repair, 2)
        for _ in range(2):
            await rig.bridge.poll_once()
        assert not registry.disabled and registry.inventory_ready and not registry.retired
        if not present:
            assert accepted.index("null") < accepted.index("online")
        assert availability(rig) == "online"
        if present:
            successor = rig.owner()
            assert (
                successor is not original and successor.generation == rig.adapter.capture_generation
            )
            assert rig.bridge._resolve_mesh_owner("brilliant/mesh/load/set") is successor
        else:
            assert states(rig)[-1]["state"] is None
            assert "load" not in driver.peripheral_ids
            assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
        assert reads == ["own-device", "ble_mesh"] * 4
        assert not rig.harness.write_starts and not rig.adapter.consume_mesh_fatal()
        assert_routing_indexes(rig)
    finally:
        release.set()
        if repair is not None:
            await asyncio.wait_for(repair, 2)


@pytest.mark.parametrize("capacity", [False, True], ids=["removed", "capacity"])
async def test_reconnect_keeps_already_retired_unaccepted_absence(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, capacity: bool
) -> None:
    rig = connected
    registry, driver = rig.bridge.mesh_registry, rig.bridge.mesh_driver
    assert registry is not None and driver is not None and rig.raw.peripherals is not None
    old = rig.owner()
    publish = rig.mqtt.publish
    attempts: list[int] = []

    async def reject_null(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/load/state" and json.loads(payload)["state"] is None:
            attempts.append(rig.adapter.capture_generation)
            raise RuntimeError("hold absence until reconnect")
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", reject_null)
    if capacity:
        rig.raw.peripherals.update(
            {f"overflow-{i}": copy.deepcopy(rig.raw.peripherals["blocker"]) for i in range(255)}
        )
    else:
        rig.raw.peripherals.pop("load")
    await rig.adapter.get_all()
    await turns(100)
    assert registry.retired.get("load") is old and old.retired and attempts
    assert states(rig)[-1]["state"] == "ON"
    foreign_reconnect(rig)
    await turns(100)
    monkeypatch.setattr(rig.mqtt, "publish", publish)
    rig.raw.peripherals = {"blocker": rig.raw.peripherals["blocker"]}
    for _ in range(3):
        await rig.bridge.poll_once()
    assert states(rig)[-1]["state"] is None
    assert not registry.retired and "load" not in driver.peripheral_ids
    assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
    assert availability(rig) == "online"
    assert not rig.harness.write_starts and not rig.adapter.consume_mesh_fatal()
    assert_routing_indexes(rig)


@pytest.mark.parametrize("present", [False, True], ids=["removed", "reappeared"])
async def test_nested_capacity_reconnect_keeps_exact_outstanding_ticket(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, present: bool
) -> None:
    rig = connected
    registry, driver = rig.bridge.mesh_registry, rig.bridge.mesh_driver
    assert registry is not None and driver is not None and rig.raw.peripherals is not None
    original = rig.owner()
    command = asyncio.create_task(rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}'))
    await turns(100)
    ticket = rig.adapter.outstanding_mesh_ticket("load")
    assert ticket is not None and ticket.issued_at is not None
    retained = copy.deepcopy(rig.raw.peripherals)
    rig.raw.peripherals.update(
        {f"overflow-{i}": copy.deepcopy(retained["blocker"]) for i in range(255)}
    )
    revoke = rig.adapter.revoke_mesh_waiting
    calls = 0

    def interrupt() -> None:
        nonlocal calls
        calls += 1
        revoke()
        if calls <= 2:
            foreign_reconnect(rig)

    try:
        with monkeypatch.context() as scope:
            scope.setattr(rig.adapter, "revoke_mesh_waiting", interrupt)
            await rig.adapter.get_all()
            await turns(100)
        assert calls == 3 and registry.disabled and not registry.owners
        assert rig.adapter.outstanding_mesh_ticket("load") is ticket and not ticket.settled
        rig.raw.peripherals = retained if present else {"blocker": retained["blocker"]}
        await rig.bridge.poll_once()
        if present:
            successor = rig.owner()
            assert successor is not original and successor.view.completion_hold is not None
            assert successor.view.completion_hold.ticket is ticket
            assert successor.render(rig.clock())["state"] is None
        else:
            assert registry.current("load") is None and "load" not in driver.peripheral_ids
        assert rig.adapter.outstanding_mesh_ticket("load") is ticket
        rig.harness.write_release.set()
        await asyncio.wait_for(command, 2)
        await turns(100)
        assert ticket.settled and ticket.returned_at is not None
        assert original.view.window is None
        if present:
            assert successor.view.completion_hold is None and successor.view.window is None
            assert successor.render(rig.clock())["state"] is None
            await rig.notify(on="0")
            assert successor.render(rig.clock())["state"] == "OFF"
        else:
            assert registry.current("load") is None and "load" not in driver.peripheral_ids
        assert rig.harness.write_starts == ["ble_mesh"]
        assert rig.harness.max_writes_in_flight == 1
        assert not rig.adapter.consume_mesh_fatal()
        assert_routing_indexes(rig)
    finally:
        rig.harness.write_release.set()
        await asyncio.wait_for(command, 2)
