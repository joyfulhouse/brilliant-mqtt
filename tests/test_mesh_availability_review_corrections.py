"""Post-reservation admission and broker-wait cancellation regressions.

Use real adapter ingress with schema-shaped synthetic observer data. Native
refusals are caught inside the coroutine before Task cancellation normalization.
"""

from __future__ import annotations

import asyncio

import pytest

from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.mapping import _discovery_object_id
from brilliant_mqtt.virtual_sliders import encode_slider_config
from brilliant_mqtt.write_admission import WriteCancelled
from tests.fakes import _RawVariable
from tests.test_mesh_availability_ownership import (
    AVAILABILITY,
    INFRASTRUCTURE,
    _add_infrastructure,
    _fault,
    _turns,
)
from tests.test_mesh_capacity_removal import _load, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig
from tests.test_mesh_retirement_review import _delete_device


async def _native_allowed(rig: _Rig, pid: str) -> bool:
    variable = "slider_config" if pid.startswith("switch_config:") else "on"
    value = encode_slider_config("own-device", "v") if variable == "slider_config" else "0"
    starts = len(rig.harness.write_starts)
    try:
        await rig.adapter.set_variables("ble_mesh", pid, [VarSet(variable, value)])
    except WriteCancelled:
        assert len(rig.harness.write_starts) == starts
        return False
    assert rig.harness.write_starts[starts:] == ["ble_mesh"]
    return True


@pytest.mark.parametrize(
    "delivery,overlap",
    [
        ("discovery", "none"),
        ("subscription", "none"),
        ("discovery", "nonempty"),
        ("discovery", "empty"),
    ],
)
async def test_reserved_bindings_wait_for_healthy_delivery_without_revoking_existing(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, delivery: str, overlap: str
) -> None:
    rig = capacity_rig
    _add_infrastructure(rig)
    assert rig.raw.peripherals is not None
    rig.raw.peripherals[INFRASTRUCTURE].variables["slider_config"] = _RawVariable(
        encode_slider_config("ble_mesh", "abc")
    )
    await rig.bridge.reconcile()
    await rig.drain()
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    config = _load()
    config.peripheral_type = 20
    config.variables = {"slider_config": _RawVariable(encode_slider_config("ble_mesh", "new"))}
    rig.raw.peripherals["switch_config:new"] = config
    # A PID retained across reads can still have a new command binding.
    rig.raw.peripherals["blocker"].variables["max_intensity_value"] = _RawVariable("500")
    releases = [asyncio.Event(), asyncio.Event()]
    children: list[asyncio.Task[object]] = []
    publish, subscribe = rig.mqtt.publish, rig.mqtt.subscribe
    discovery_suffix = f"/{_discovery_object_id('mesh', 'new')}/config"

    async def pause() -> None:
        task = asyncio.current_task()
        assert task is not None
        index = len(children)
        children.append(task)
        assert index < len(releases), "unexpected extra consumer delivery"
        await releases[index].wait()

    async def gated_publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if (
            delivery == "discovery"
            and topic.startswith("homeassistant/")
            and topic.endswith(discovery_suffix)
        ):
            await pause()
        await publish(topic, payload, retain, qos)

    async def gated_subscribe(topic: str) -> None:
        if delivery == "subscription" and topic == "brilliant/mesh/new/set":
            await pause()
        await subscribe(topic)

    monkeypatch.setattr(rig.mqtt, "publish", gated_publish)
    monkeypatch.setattr(rig.mqtt, "subscribe", gated_subscribe)
    callers = [asyncio.create_task(rig.bridge.reconcile())]
    offset = len(rig.mqtt.published)

    async def check_fence() -> None:
        assert {"new", "switch_config:new"} <= rig.bridge._tracked_mesh_ids()
        assert rig.bridge._mesh_availability == "online"
        assert await _native_allowed(rig, "load"), "healthy delivery revoked an admitted load"
        assert await _native_allowed(rig, INFRASTRUCTURE), "healthy delivery revoked infrastructure"
        allowed = {
            pid: await _native_allowed(rig, pid) for pid in ("new", "switch_config:new", "blocker")
        }
        assert not any(allowed.values()), f"unsettled bindings started native RPCs: {allowed}"
        assert "offline" not in rig.availability(offset)

    try:
        await _turns(300)
        assert len(children) == 1 and not callers[0].done(), (
            "did not gate post-reservation delivery"
        )
        assert rig.bridge._mesh_read is not None and rig.bridge._mesh_read.complete
        fitting = rig.raw.peripherals
        if overlap == "empty":
            rig.raw.peripherals = {}
            await rig.bridge.poll_once()
            await _turns(300)
        elif overlap == "nonempty":
            callers.append(asyncio.create_task(rig.bridge.reconcile()))
            await _turns(300)
            assert len(children) == 2 and not callers[1].done()
        await check_fence()
        if overlap == "nonempty":
            releases[0].set()
            await _turns(300)
            assert callers[0].done() and not callers[1].done()
            await callers[0]
            await check_fence()
        for release in releases:
            release.set()
        await asyncio.gather(*callers)
        await rig.drain()
        if overlap == "empty":
            await check_fence()
            rig.raw.peripherals = fitting
            await rig.bridge.reconcile()
            await rig.drain()
        for pid in ("load", INFRASTRUCTURE, "new", "switch_config:new", "blocker"):
            assert await _native_allowed(rig, pid), f"settled binding stayed fenced: {pid}"
        rig.raw.peripherals = {}
        await rig.bridge.poll_once()
        await rig.drain()
        assert await _native_allowed(rig, "load")
        assert await _native_allowed(rig, INFRASTRUCTURE)
        retained = {t: p for t, p, retain in rig.mqtt.published if retain}
        assert retained[AVAILABILITY] == rig.bridge._mesh_availability == "online"
        assert "offline" not in rig.availability(offset)
        assert not rig.bridge._mesh_feedback_tasks
    finally:
        for release in releases:
            release.set()
        await asyncio.gather(*callers, return_exceptions=True)


@pytest.mark.parametrize("operation", ["discovery", "subscription"])
@pytest.mark.parametrize("revocation", ["none", "missing_sequence", "deletion"])
async def test_broker_wait_propagates_caller_cancel_independent_of_revocation(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, operation: str, revocation: str
) -> None:
    await _broker_cancel_schedule(
        capacity_rig, monkeypatch, operation, revocation, caller_cancel=True
    )


@pytest.mark.parametrize("operation", ["discovery", "subscription"])
@pytest.mark.parametrize("caller_cancel", [False, True])
async def test_revoked_broker_child_retains_ownership_and_subscription_debt_until_exit(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, operation: str, caller_cancel: bool
) -> None:
    await _broker_cancel_schedule(
        capacity_rig,
        monkeypatch,
        operation,
        "deletion",
        caller_cancel=caller_cancel,
        resistant=True,
    )


async def _broker_cancel_schedule(
    rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    operation: str,
    revocation: str,
    *,
    caller_cancel: bool,
    resistant: bool = False,
) -> None:
    await rig.drain()
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    entered, release, cancelled = asyncio.Event(), asyncio.Event(), asyncio.Event()
    children: list[asyncio.Task[object]] = []
    publish, subscribe = rig.mqtt.publish, rig.mqtt.subscribe
    target = "brilliant/mesh/new/set"
    discovery_suffix = f"/{_discovery_object_id('mesh', 'new')}/config"

    async def pause() -> None:
        task = asyncio.current_task()
        assert task is not None
        children.append(task)
        entered.set()
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                cancelled.set()
                if not resistant:
                    raise

    async def gated_publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if operation == "discovery" and topic.endswith(discovery_suffix) and payload:
            await pause()
        await publish(topic, payload, retain, qos)

    async def gated_subscribe(topic: str) -> None:
        if operation == "subscription" and topic == target:
            # The broker can install a subscription before its local ack returns.
            await subscribe(topic)
            await pause()
            return
        await subscribe(topic)

    monkeypatch.setattr(rig.mqtt, "publish", gated_publish)
    monkeypatch.setattr(rig.mqtt, "subscribe", gated_subscribe)
    caller = asyncio.create_task(rig.bridge.reconcile())
    try:
        await _turns(300)
        assert entered.is_set() and not caller.done(), "broker delivery gate was not reached"
        child = children[0]
        assert child in rig.bridge._mesh_feedback_tasks
        if revocation == "missing_sequence":
            await _fault(rig)
        elif revocation == "deletion":
            await _delete_device(rig)
        if caller_cancel:
            assert caller.cancel()
        await _turns(300)
        if caller_cancel:
            assert caller.done(), "caller cancellation joined a resistant broker child"
            assert caller.cancelled(), (
                "revoked broker capture swallowed genuine caller cancellation"
            )
            with pytest.raises(asyncio.CancelledError):
                await caller
        if resistant:
            assert cancelled.is_set(), "deletion did not request internal broker-child revocation"
            assert not child.done()
            assert child in rig.bridge._mesh_feedback_tasks, (
                "running child lost actual-exit ownership"
            )
            assert rig.bridge._retiring_mesh_ids(), "cleanup forgot the running child"
            if operation == "subscription":
                assert target in rig.mqtt.subscriptions
                assert target in rig.bridge._subscribed
                assert target not in rig.mqtt.unsubscriptions
        release.set()
        await _turns(300)
        if not caller_cancel:
            assert caller.done() and not caller.cancelled(), (
                "internal revocation cancelled the caller"
            )
            await caller
        await rig.drain()
        assert child.done() and child not in rig.bridge._mesh_feedback_tasks
        if revocation != "none":
            assert not await _native_allowed(rig, "load")
            retained = {t: p for t, p, retain in rig.mqtt.published if retain}
            assert retained[AVAILABILITY] == rig.bridge._mesh_availability == "offline"
        if revocation == "deletion":
            assert target not in rig.mqtt.subscriptions
            assert target not in rig.bridge._subscribed
            if operation == "subscription":
                assert target in rig.mqtt.unsubscriptions
            assert not rig.bridge._devices
        assert not rig.bridge._mesh_feedback_tasks
    finally:
        release.set()
        await asyncio.gather(caller, return_exceptions=True)
        await _turns(300)
