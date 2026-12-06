"""Retained availability ordering and lifecycle controls for reduced A2."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from typing import Literal

import pytest

from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.model import MeshInventory
from brilliant_mqtt.write_admission import WriteCancelled
from tests.fakes import _RawDevice
from tests.test_mesh_capacity_removal import _inventory, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


async def _cancel_scoped_read_caller(rig: _Rig, monkeypatch: pytest.MonkeyPatch) -> None:
    original = rig.harness.observers[0].get_device
    entered, release = asyncio.Event(), asyncio.Event()

    async def read(device_id: str) -> _RawDevice:
        entered.set()
        await release.wait()
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    caller = asyncio.create_task(rig.bridge.poll_once())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
    finally:
        release.set()
        monkeypatch.setattr(rig.harness.observers[0], "get_device", original)
        await asyncio.gather(caller, return_exceptions=True)


@pytest.mark.parametrize("fault", ["missing_sequence", "overflow"])
@pytest.mark.parametrize("delay", [False, True])
async def test_recovered_online_survives_old_offline(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, fault: str, delay: bool
) -> None:
    rig = capacity_rig
    fitting = dict(rig.raw.peripherals or {})
    entered, release = asyncio.Event(), asyncio.Event()
    publish = rig.mqtt.publish
    if not delay:
        release.set()

    async def gated(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == "offline":
            entered.set()
            await release.wait()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", gated)
    if fault == "missing_sequence":
        rig.bridge._on_mesh_inventory(MeshInventory(0))
    else:
        rig.raw.peripherals = _inventory(257)
        rig.adapter._dispatch_raw_device(rig.raw)
    try:
        await asyncio.wait_for(entered.wait(), 2)
        retirements = [
            task
            for task in rig.bridge._mesh_feedback_tasks
            if task.get_name().startswith("brilliant-mqtt-mesh-retire-")
        ]
        await asyncio.wait_for(asyncio.gather(*retirements), 2)
        if not delay:
            await rig.drain()
        rig.raw.peripherals = fitting
        await rig.bridge.reconcile()
        if delay:
            assert not rig.bridge._mesh_can_write("load")
        else:
            assert rig.bridge._mesh_can_write("load")
            assert rig.availability()[-1] == "online"
    finally:
        release.set()
        await rig.drain()
    assert rig.availability()[-1] == "online", (
        f"fault={fault}, delayed={delay}: {rig.availability()}, "
        f"cache={rig.bridge._mesh_availability}, eligible={rig.bridge._mesh_can_write('load')}"
    )
    assert rig.bridge._mesh_availability == "online"


@pytest.mark.parametrize("delay", [False, True])
async def test_new_term_online_survives_exleader_inline_offline(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, delay: bool
) -> None:
    rig = capacity_rig
    entered, release = asyncio.Event(), asyncio.Event()
    publish = rig.mqtt.publish
    active = True
    rig.bridge._include = lambda device_id: active and device_id == "ble_mesh"
    await rig.bridge.withdraw()
    rig.raw.peripherals = {}
    if not delay:
        release.set()

    async def gated(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == "offline":
            entered.set()
            await release.wait()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", gated)
    old = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        if not delay:
            await asyncio.wait_for(old, 2)
        active = False
        await asyncio.wait_for(rig.bridge.withdraw(), 2)
        await publish("brilliant/mesh/availability", "online", True)
        release.set()
        await asyncio.wait_for(old, 2)
        assert rig.availability()[-1] == "online", (
            f"delayed={delay}: ex-leader wrote after withdrawal: "
            f"{rig.availability()}, cache={rig.bridge._mesh_availability}"
        )
        assert rig.bridge._mesh_availability is None
    finally:
        release.set()
        await asyncio.gather(old, return_exceptions=True)


@pytest.mark.parametrize("fault", ["missing_sequence", "overflow"])
async def test_cancellation_resistant_offline_keeps_recovery_closed_without_joining(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    rig = capacity_rig
    fitting = dict(rig.raw.peripherals or {})
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    publish = rig.mqtt.publish

    async def gated(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == "offline":
            entered.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", gated)
    if fault == "missing_sequence":
        rig.bridge._on_mesh_inventory(MeshInventory(0))
    else:
        rig.raw.peripherals = _inventory(257)
        rig.adapter._dispatch_raw_device(rig.raw)
    try:
        await asyncio.wait_for(entered.wait(), 2)
        retirements = [
            task
            for task in rig.bridge._mesh_feedback_tasks
            if task.get_name().startswith("brilliant-mqtt-mesh-retire-")
        ]
        await asyncio.wait_for(asyncio.gather(*retirements), 2)
        rig.raw.peripherals = fitting
        online_count = rig.availability().count("online")
        # This pass must return so the shared panel/election loop can progress.
        await asyncio.wait_for(rig.bridge.reconcile(), 2)
        assert not cancelled.is_set(), "recovery cancelled the sole availability owner"
        assert not rig.bridge._mesh_can_write("load")
        assert rig.availability().count("online") == online_count
        with pytest.raises(WriteCancelled):
            await rig.adapter.set_variables("ble_mesh", "switch_config:1", [VarSet("on", "0")])
        assert rig.harness.write_starts == []
        release.set()
        await rig.drain()
        assert rig.availability()[-1] == "online"
        assert rig.bridge._mesh_availability == "online"
        assert rig.bridge._mesh_can_write("load")
    finally:
        release.set()
        await rig.drain()


@pytest.mark.parametrize("origin", ["inline", "worker"])
async def test_withdraw_joins_cancellation_resistant_offline_before_next_term(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, origin: str
) -> None:
    rig = capacity_rig
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    publish = rig.mqtt.publish
    active = True
    rig.bridge._include = lambda device_id: active and device_id == "ble_mesh"
    await rig.bridge.withdraw()
    rig.raw.peripherals = {}

    async def gated(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == "offline":
            entered.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", gated)
    old: asyncio.Task[None] | None = None
    if origin == "inline":
        old = asyncio.create_task(rig.bridge.reconcile())
    else:
        rig.bridge._on_mesh_inventory(MeshInventory(0))
    withdrawal: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(entered.wait(), 2)
        active = False
        withdrawal = asyncio.create_task(rig.bridge.withdraw())
        for _ in range(1000):
            if cancelled.is_set() or withdrawal.done():
                break
            await asyncio.sleep(0)
        assert cancelled.is_set(), "withdrawal did not reach the owned offline operation"
        assert not withdrawal.done(), "withdrawal returned with an old publication still live"
        assert not rig.bridge._mesh_can_write("load")
        release.set()
        await asyncio.wait_for(withdrawal, 2)
        if old is not None:
            await asyncio.wait_for(old, 2)
        assert rig.bridge._mesh_availability is None
        await publish("brilliant/mesh/availability", "online", True)
        await rig.drain()
        assert rig.availability()[-1] == "online"
        assert rig.bridge._mesh_availability is None
    finally:
        release.set()
        tasks = [task for task in (old, withdrawal) if task is not None]
        await asyncio.gather(*tasks, return_exceptions=True)
        await rig.drain()


@pytest.mark.parametrize("phase", ["online", "offline", "online_fault"])
async def test_real_caller_cancellation_propagates_from_availability(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    phase: Literal["online", "offline", "online_fault"],
) -> None:
    rig = capacity_rig
    entered, release = asyncio.Event(), asyncio.Event()
    publish = rig.mqtt.publish
    target = "offline" if phase == "offline" else "online"
    if phase == "offline":
        await rig.bridge.withdraw()
        rig.raw.peripherals = {}
    else:
        await rig.bridge._on_change(replace(rig.bridge._devices["load"], capture_provenance=None))
        await rig.drain()

    async def gated(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == target:
            entered.set()
            await release.wait()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", gated)
    old = asyncio.create_task(rig.bridge.reconcile())
    caller: asyncio.Task[None] | None = None
    read_entered, read_release = asyncio.Event(), asyncio.Event()
    try:
        await asyncio.wait_for(entered.wait(), 2)
        if phase == "online_fault":
            rig.bridge._on_mesh_inventory(MeshInventory(0))
        original = rig.harness.observers[0].get_device

        async def read(device_id: str) -> _RawDevice:
            read_entered.set()
            await read_release.wait()
            result = await original(device_id)
            assert isinstance(result, _RawDevice)
            return result

        monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
        caller = asyncio.create_task(rig.bridge.poll_once())
        await asyncio.wait_for(read_entered.wait(), 2)
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
        assert any(
            task.get_name() == "brilliant-mqtt-mesh-availability" and not task.done()
            for task in rig.bridge._mesh_feedback_tasks
        )
    finally:
        read_release.set()
        release.set()
        await asyncio.gather(old, return_exceptions=True)
        if caller is not None:
            await asyncio.gather(caller, return_exceptions=True)
        await rig.drain()


async def test_caller_cancellation_retains_resistant_online_only_until_completion(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await rig.bridge._on_change(replace(rig.bridge._devices["load"], capture_provenance=None))
    await rig.drain()
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    publish = rig.mqtt.publish

    async def gated(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == "online":
            entered.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", gated)
    old = asyncio.create_task(rig.bridge.reconcile())
    retry: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(entered.wait(), 2)
        online = [
            task
            for task in rig.bridge._mesh_feedback_tasks
            if task.get_name() == "brilliant-mqtt-mesh-availability"
        ]
        assert len(online) == 1
        await _cancel_scoped_read_caller(rig, monkeypatch)
        assert old.done(), "availability request joined its broker operation"
        await old
        assert not cancelled.is_set()
        assert online[0] in rig.bridge._mesh_feedback_tasks
        assert not rig.bridge._mesh_can_write("load")
        retry = asyncio.create_task(rig.bridge.reconcile())
        for _ in range(1000):
            if retry.done() or len(rig.bridge._mesh_feedback_tasks) > 1:
                break
            await asyncio.sleep(0)
        assert len(rig.bridge._mesh_feedback_tasks) == 1
        assert retry.done(), "a shared-loop pass joined an unsettled availability operation"
        await retry
        assert not rig.bridge._mesh_can_write("load")
        release.set()
        await asyncio.wait_for(online[0], 2)
        await asyncio.sleep(0)
        assert online[0] not in rig.bridge._mesh_feedback_tasks
        assert rig.bridge._mesh_can_write("load")
        assert rig.bridge._mesh_availability == "online"
    finally:
        release.set()
        await asyncio.gather(old, return_exceptions=True)
        if retry is not None:
            await asyncio.gather(retry, return_exceptions=True)
        await rig.drain()


async def test_hot_poll_cannot_cancel_only_recovery_online_without_replacement(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await rig.bridge._on_change(replace(rig.bridge._devices["load"], capture_provenance=None))
    await rig.drain()
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == "online":
            entered.set()
            await release.wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    recovering = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await asyncio.wait_for(rig.bridge.poll_once(), 2)
    finally:
        release.set()
        await asyncio.wait_for(recovering, 2)
        await rig.drain()
    assert rig.availability()[-1] == "online", (
        f"completed recovery and hot poll left wire offline: {rig.availability()}, "
        f"cache={getattr(rig.bridge, '_mesh_availability', None)}"
    )


@pytest.mark.parametrize("resistant", [False, True])
async def test_repeated_hot_polls_preserve_owned_online_and_keep_admission_closed(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, resistant: bool
) -> None:
    rig = capacity_rig
    await rig.bridge._on_change(replace(rig.bridge._devices["load"], capture_provenance=None))
    await rig.drain()
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == "online":
            entered.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
                    if not resistant:
                        raise
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    recovering = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        for _ in range(3):
            await asyncio.wait_for(rig.bridge.poll_once(), 2)
            assert not cancelled.is_set(), "poll cancelled the publication it cannot replace"
            assert not rig.bridge._mesh_can_write("load")
            assert rig.availability()[-1] == "offline"
            assert rig.bridge._mesh_availability is None
            assert len(rig.bridge._mesh_feedback_tasks) == 1
        release.set()
        await asyncio.wait_for(recovering, 2)
        await rig.drain()
        assert rig.availability()[-1] == "online"
        assert rig.bridge._mesh_availability == "online"
        assert rig.bridge._mesh_can_write("load")
        assert rig.bridge._mesh_feedback_tasks == {}
    finally:
        release.set()
        await asyncio.gather(recovering, return_exceptions=True)


@pytest.mark.parametrize("overlapping_poll", [False, True])
async def test_reconcile_replaces_online_with_owned_successor(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, overlapping_poll: bool
) -> None:
    rig = capacity_rig
    await rig.bridge._on_change(replace(rig.bridge._devices["load"], capture_provenance=None))
    await rig.drain()
    first, successor, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    cancelled = asyncio.Event()
    original = rig.mqtt.publish
    calls = 0

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        nonlocal calls
        if topic == "brilliant/mesh/availability" and payload == "online":
            calls += 1
            if calls == 1:
                first.set()
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
                    raise
            else:
                successor.set()
                await release.wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    recovering = asyncio.create_task(rig.bridge.reconcile())
    replacement: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(first.wait(), 2)
        replacement = asyncio.create_task(rig.bridge.reconcile())
        await asyncio.wait_for(replacement, 2)
        assert not successor.is_set()
        assert not cancelled.is_set()
        assert calls == 1
        assert not rig.bridge._mesh_can_write("load")
        if overlapping_poll:
            await asyncio.wait_for(rig.bridge.poll_once(), 2)
            assert not rig.bridge._mesh_can_write("load")
        release.set()
        await asyncio.wait_for(asyncio.gather(recovering, replacement), 2)
        await rig.drain()
        assert rig.availability()[-1] == "online"
        assert rig.bridge._mesh_availability == "online"
        assert rig.bridge._mesh_can_write("load")
        assert calls == 1
        assert rig.bridge._mesh_feedback_tasks == {}
    finally:
        release.set()
        tasks = [task for task in (recovering, replacement) if task is not None]
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_hot_poll_takes_over_resistant_online_after_real_caller_cancellation(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await rig.bridge._on_change(replace(rig.bridge._devices["load"], capture_provenance=None))
    await rig.drain()
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == "online":
            entered.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    recovering = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        online = next(
            task
            for task in rig.bridge._mesh_feedback_tasks
            if task.get_name() == "brilliant-mqtt-mesh-availability"
        )
        await _cancel_scoped_read_caller(rig, monkeypatch)
        assert recovering.done(), "availability request joined its broker operation"
        await recovering
        assert not cancelled.is_set()
        await asyncio.wait_for(rig.bridge.poll_once(), 2)
        assert not rig.bridge._mesh_can_write("load")
        assert len(rig.bridge._mesh_feedback_tasks) == 1
        release.set()
        await asyncio.wait_for(online, 2)
        await asyncio.sleep(0)
        assert rig.availability()[-1] == "online"
        assert rig.bridge._mesh_availability == "online"
        assert rig.bridge._mesh_can_write("load")
        assert rig.bridge._mesh_feedback_tasks == {}
    finally:
        release.set()
        await asyncio.gather(recovering, return_exceptions=True)
        await rig.drain()


async def test_hot_poll_still_cancels_obsolete_resistant_offline_without_joining(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    entered, cancelled, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/availability" and payload == "offline":
            entered.set()
            while not release.is_set():
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    cancelled.set()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    rig.bridge._on_mesh_inventory(MeshInventory(0))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await asyncio.wait_for(rig.bridge.poll_once(), 2)
        assert not cancelled.is_set()
        assert not rig.bridge._mesh_can_write("load")
        assert len(rig.bridge._mesh_feedback_tasks) == 1
        release.set()
        await rig.drain()
        assert rig.availability()[-1] == "online"
        assert rig.bridge._mesh_availability == "online"
        assert rig.bridge._mesh_can_write("load")
    finally:
        release.set()
        await rig.drain()
