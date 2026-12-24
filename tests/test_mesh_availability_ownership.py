"""Merged A2 ownership contract, exercised through the real adapter boundary.

Synthetic observer shapes and the capacity rig are shared with the existing
regressions. Scheduling assertions use bounded loop turns, never cancellation
timeouts that could themselves cancel the publisher under examination.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable
from dataclasses import replace
from typing import Literal

import pytest

from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.write_admission import WriteCancelled
from tests.fakes import FakeMqtt, _RawDevice, _RawVariable, _StartHarness
from tests.test_mesh_capacity_removal import _inventory, _load, _observe_internal_cancel, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig
from tests.test_mesh_retirement_review import _delete_device

AVAILABILITY = "brilliant/mesh/availability"
INFRASTRUCTURE = "switch_config:abc"


@pytest.fixture
async def unsettled_rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Rig]:
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    mqtt = FakeMqtt()
    bridge = Bridge(adapter, mqtt, "mesh", include=lambda device_id: device_id == "ble_mesh")
    raw = _RawDevice("ble_mesh", {"load": _load(), "blocker": _load()})
    await adapter.start()

    async def get_device(device_id: str) -> _RawDevice:
        return raw if device_id == "ble_mesh" else _RawDevice(device_id, {})

    monkeypatch.setattr(harness.observers[0], "get_device", get_device, raising=False)
    try:
        yield _Rig(harness, adapter, bridge, mqtt, raw)
    finally:
        harness.write_release.set()
        await bridge.shutdown_mesh_feedback()
        await bridge.shutdown_wired_feedback()
        await adapter.shutdown()


async def _turns(count: int = 100) -> None:
    for _ in range(count):
        await asyncio.sleep(0)


async def _returned(operation: Awaitable[None]) -> None:
    async def run() -> None:
        await operation

    task = asyncio.create_task(run())
    await _turns()
    assert task.done(), "shared-loop availability request joined a stalled publisher"
    await task


async def _fault(rig: _Rig) -> None:
    await rig.bridge._on_change(replace(rig.bridge._devices["load"], capture_provenance=None))


async def _native(rig: _Rig, pid: str = "load") -> None:
    sets = [VarSet("slider_config", "{}") if pid == INFRASTRUCTURE else VarSet("on", "0")]
    await rig.adapter.set_variables("ble_mesh", pid, sets)


async def _closed(rig: _Rig, pid: str = "load") -> None:
    starts = list(rig.harness.write_starts)
    with pytest.raises(WriteCancelled):
        await _native(rig, pid)
    assert rig.harness.write_starts == starts


def _add_infrastructure(rig: _Rig) -> None:
    assert rig.raw.peripherals is not None
    peripheral = _load()
    peripheral.peripheral_type = 20
    peripheral.variables = {"slider_config": _RawVariable("{}")}
    rig.raw.peripherals[INFRASTRUCTURE] = peripheral


class _BrokerGate:
    """Separate retained delivery, local return and attempted cancellation."""

    def __init__(
        self,
        rig: _Rig,
        monkeypatch: pytest.MonkeyPatch,
        value: str,
        *,
        resistant: bool = False,
        deliver_before_return: bool = False,
    ) -> None:
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self.cancelled = asyncio.Event()
        self.attempts: list[str] = []
        self.active = 0
        self.maximum = 0
        original = rig.mqtt.publish

        async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
            if topic != AVAILABILITY:
                await original(topic, payload, retain, qos)
                return
            assert retain and qos == 0
            self.attempts.append(payload)
            self.active += 1
            self.maximum = max(self.maximum, self.active)
            delivered = False
            try:
                if payload == value and not self.release.is_set():
                    if deliver_before_return:
                        await original(topic, payload, retain, qos)
                        delivered = True
                    self.entered.set()
                    while not self.release.is_set():
                        try:
                            await self.release.wait()
                        except asyncio.CancelledError:
                            self.cancelled.set()
                            if not resistant:
                                raise
                if not delivered:
                    await original(topic, payload, retain, qos)
            finally:
                self.active -= 1

        monkeypatch.setattr(rig.mqtt, "publish", publish)

    async def started(self) -> None:
        await _turns()
        assert self.entered.is_set(), "schedule did not reach the selected broker operation"


@pytest.mark.parametrize("resistant", [False, True])
async def test_old_offline_serializes_immediate_online_repair(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, resistant: bool
) -> None:
    rig = capacity_rig
    gate = _BrokerGate(rig, monkeypatch, "offline", resistant=resistant)
    try:
        await _fault(rig)
        await gate.started()
        await _returned(rig.bridge.reconcile())
        await _closed(rig)
        assert not gate.cancelled.is_set(), "new proof cancelled the sole publisher"
        assert gate.maximum == 1
        gate.release.set()
        await _turns()
        assert rig.availability() and rig.availability()[-1] == "online", (
            "stale OFFLINE completion was not repaired"
        )
        assert rig.bridge._mesh_availability == "online"
        await _native(rig)
        assert gate.maximum == 1
        assert rig.bridge._mesh_feedback_tasks == {}
    finally:
        gate.release.set()
        await _turns()


@pytest.mark.parametrize("resistant", [False, True])
async def test_recovery_owner_survives_ordinary_shared_and_replacement_passes(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, resistant: bool
) -> None:
    rig = capacity_rig
    await _fault(rig)
    await rig.drain()
    gate = _BrokerGate(rig, monkeypatch, "online", resistant=resistant)
    recovering = asyncio.create_task(rig.bridge.reconcile())
    try:
        await gate.started()
        for _ in range(3):
            await _returned(rig.bridge.poll_once())
            devices = await rig.adapter.get_all()
            await _returned(rig.bridge.poll_once(devices))
            await _returned(rig.bridge.reconcile())
            await _closed(rig)
            assert not gate.cancelled.is_set(), "a requesting pass cancelled the owner"
            assert gate.maximum == 1
            assert len(rig.bridge._mesh_feedback_tasks) == 1
        gate.release.set()
        await _turns()
        assert recovering.done(), "availability owner still owns its original caller"
        await recovering
        assert rig.availability() and rig.availability()[-1] == "online"
        assert rig.bridge._mesh_availability == "online"
        await _native(rig)
        assert rig.bridge._mesh_feedback_tasks == {}
    finally:
        gate.release.set()
        await asyncio.gather(recovering, return_exceptions=True)
        await _turns()


@pytest.mark.parametrize("cancel_waiter", [False, True])
async def test_fault_and_offline_waiter_cannot_cancel_recovery_owner(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, cancel_waiter: bool
) -> None:
    rig = capacity_rig
    await _fault(rig)
    await rig.drain()
    gate = _BrokerGate(rig, monkeypatch, "online")
    recovering = asyncio.create_task(rig.bridge.reconcile())
    waiter: asyncio.Task[None] | None = None
    try:
        await gate.started()
        await _fault(rig)
        await _turns()
        if cancel_waiter:
            original = rig.harness.observers[0].get_device
            read_entered = asyncio.Event()

            async def unfinished_read(device_id: str) -> _RawDevice:
                read_entered.set()
                await asyncio.Event().wait()
                result = await original(device_id)
                assert isinstance(result, _RawDevice)
                return result

            monkeypatch.setattr(rig.harness.observers[0], "get_device", unfinished_read)
            waiter = asyncio.create_task(rig.bridge.poll_once())
            await _turns()
            assert read_entered.is_set()
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            monkeypatch.setattr(rig.harness.observers[0], "get_device", original)
        else:
            # Cancelling only the obsolete OFFLINE waiter must also be isolated.
            waiters = [
                task
                for task in rig.bridge._mesh_feedback_tasks
                if task.get_name() == "brilliant-mqtt-mesh-offline"
            ]
            for task in waiters:
                task.cancel()
            await asyncio.gather(*waiters, return_exceptions=True)
        assert not gate.cancelled.is_set(), "OFFLINE waiter transitively cancelled ONLINE owner"
        await _closed(rig)
        gate.release.set()
        await _turns()
        assert rig.availability() and rig.availability()[-1] == "offline"
        assert rig.bridge._mesh_availability == "offline"
        await _closed(rig)
        await rig.bridge.poll_once()
        await _turns()
        assert rig.availability() and rig.availability()[-1] == "online", (
            "ordinary fitting poll did not repair recovery"
        )
        assert rig.bridge._mesh_availability == "online"
        await _native(rig)
        assert gate.maximum == 1
        assert rig.bridge._mesh_feedback_tasks == {}
    finally:
        gate.release.set()
        await asyncio.gather(recovering, return_exceptions=True)
        if waiter is not None:
            await asyncio.gather(waiter, return_exceptions=True)
        await _turns()


async def test_cancelled_request_leaves_owner_alive_and_cancellation_reaches_only_caller(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await _fault(rig)
    await rig.drain()
    gate = _BrokerGate(rig, monkeypatch, "online")
    caller = asyncio.create_task(rig.bridge.reconcile())
    try:
        await gate.started()
        caller.cancel()
        # Request-only implementations may already have returned; a genuinely
        # live request still has the ordinary Python cancellation contract.
        if caller.cancelled() or not caller.done():
            with pytest.raises(asyncio.CancelledError):
                await caller
        else:
            await caller
        await _turns()
        assert not gate.cancelled.is_set(), "caller cancellation escaped into owner"
        assert gate.active == 1
        await _closed(rig)
        gate.release.set()
        await _turns()
        assert rig.bridge._mesh_availability == "online"
        await _native(rig)
        assert rig.bridge._mesh_feedback_tasks == {}
    finally:
        gate.release.set()
        await asyncio.gather(caller, return_exceptions=True)
        await _turns()


@pytest.mark.parametrize("source", ["ordinary", "shared", "reconcile"])
async def test_healthy_reads_preserve_online_and_admitted_native_eligibility(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    rig = capacity_rig
    _add_infrastructure(rig)
    await rig.bridge.reconcile()
    original = rig.harness.observers[0].get_device
    entered, release = asyncio.Event(), asyncio.Event()

    async def read(device_id: str) -> _RawDevice:
        if device_id == "ble_mesh":
            entered.set()
            await release.wait()
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    offset = len(rig.mqtt.published)
    broker = _BrokerGate(rig, monkeypatch, "unused")

    async def pass_once() -> None:
        if source == "shared":
            await rig.bridge.poll_once(await rig.adapter.get_all())
        elif source == "reconcile":
            await rig.bridge.reconcile()
        else:
            await rig.bridge.poll_once()

    pending = asyncio.create_task(pass_once())
    try:
        await _turns()
        assert entered.is_set()
        assert rig.bridge._mesh_availability == "online"
        refused: list[str] = []
        for pid in ("load", INFRASTRUCTURE):
            try:
                await _native(rig, pid)
            except WriteCancelled:
                # Preserve the adapter discriminator before Python normalizes
                # this CancelledError subclass across pytest's task boundary.
                refused.append(pid)
        assert refused == [], f"healthy read refused admitted native starts: {refused}"
        assert rig.bridge._tracked_mesh_ids() == frozenset({"load", "blocker", INFRASTRUCTURE})
    finally:
        release.set()
        await pending
    for _ in range(3):
        await pass_once()
    rig.raw.peripherals = {}
    await pass_once()
    await _turns()
    assert "offline" not in rig.availability(offset)
    assert "offline" not in broker.attempts
    assert rig.bridge._mesh_availability == "online"
    await _native(rig)
    await _native(rig, INFRASTRUCTURE)


@pytest.mark.parametrize("fault", ["missing", "failed", "library_cancelled", "cancelled"])
async def test_shared_read_boundary_revokes_without_consumer_and_empty_cannot_recover(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    rig = capacity_rig
    _add_infrastructure(rig)
    await rig.bridge.reconcile()
    fitting = rig.raw.peripherals
    original = rig.harness.observers[0].get_device

    async def read(device_id: str) -> _RawDevice | None:
        if device_id == "ble_mesh":
            if fault == "missing":
                return None
            if fault == "failed":
                raise TimeoutError("synthetic complete aggregate failure")
            if fault == "library_cancelled":
                raise asyncio.CancelledError
            await asyncio.Event().wait()  # until the caller is cancelled
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    if fault == "missing":
        await rig.adapter.get_all()
    elif fault in ("failed", "library_cancelled"):
        with pytest.raises(TimeoutError):
            await rig.adapter.get_all()
    else:
        caller = asyncio.create_task(rig.adapter.get_all())
        await _turns()
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
    await _turns()
    await _closed(rig)
    await _closed(rig, INFRASTRUCTURE)
    assert rig.availability() and rig.availability()[-1] == "offline", (
        "read failure did not revoke at adapter boundary"
    )
    assert rig.bridge._mesh_availability == "offline"
    monkeypatch.setattr(rig.harness.observers[0], "get_device", original)
    rig.raw.peripherals = {}
    await rig.bridge.poll_once()
    await _turns()
    assert rig.bridge._mesh_availability == "offline"
    await _closed(rig)
    rig.raw.peripherals = fitting
    await rig.bridge.poll_once()
    await _turns()
    assert rig.bridge._mesh_availability == "online"
    await _native(rig)
    await _native(rig, INFRASTRUCTURE)


@pytest.mark.parametrize("fault", ["missing_sequence", "generation", "overflow", "deletion"])
async def test_real_uncertainty_needs_current_nonempty_complete_recovery(
    capacity_rig: _Rig, fault: str
) -> None:
    rig = capacity_rig
    _add_infrastructure(rig)
    await rig.bridge.reconcile()
    fitting = rig.raw.peripherals
    older = await rig.adapter.get_all()
    await rig.bridge.poll_once(older)
    if fault == "missing_sequence":
        await _fault(rig)
    elif fault == "generation":
        rig.adapter._on_proc_reconnect()
    elif fault == "overflow":
        rig.raw.peripherals = _inventory(257)
        rig.adapter._dispatch_raw_device(rig.raw)
    else:
        await _delete_device(rig)
    await _turns()
    await _closed(rig)
    await _closed(rig, INFRASTRUCTURE)
    assert rig.availability() and rig.availability()[-1] == "offline"
    assert rig.bridge._mesh_availability == "offline"
    await rig.bridge.poll_once(older)
    rig.raw.peripherals = {}
    await rig.bridge.poll_once()
    await _turns()
    assert rig.bridge._mesh_availability == "offline"
    await _closed(rig)
    rig.raw.peripherals = fitting
    await rig.bridge.poll_once()
    await _turns()
    assert rig.bridge._mesh_availability == "online"
    await _native(rig)
    await _native(rig, INFRASTRUCTURE)


@pytest.mark.parametrize("fault", ["overflow", "deletion"])
async def test_zero_tracked_uncertainty_publishes_offline_without_cleanup_slots(
    unsettled_rig: _Rig, fault: str
) -> None:
    rig = unsettled_rig
    assert not rig.bridge._tracked_mesh_ids()
    if fault == "overflow":
        rig.raw.peripherals = _inventory(257)
        rig.adapter._dispatch_raw_device(rig.raw)
    else:
        await _delete_device(rig)
    await _turns()
    assert not rig.bridge._retiring_mesh_ids()
    assert rig.availability() and rig.availability()[-1] == "offline"
    assert rig.bridge._mesh_availability == "offline"
    await _closed(rig)


@pytest.mark.parametrize("delivered", [False, True])
async def test_online_cache_and_native_gate_require_local_qos_zero_return(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, delivered: bool
) -> None:
    rig = capacity_rig
    await _fault(rig)
    await rig.drain()
    gate = _BrokerGate(rig, monkeypatch, "online", deliver_before_return=delivered)
    recovering = asyncio.create_task(rig.bridge.reconcile())
    try:
        await gate.started()
        assert rig.availability() and rig.availability()[-1] == (
            "online" if delivered else "offline"
        )
        assert rig.bridge._mesh_availability != "online"
        await _closed(rig)
        acknowledgements = rig.mqtt.acknowledged_qos1
        gate.release.set()
        await _turns()
        assert rig.bridge._mesh_availability == "online"
        assert rig.mqtt.acknowledged_qos1 == acknowledgements
        await _native(rig)
        assert rig.bridge._mesh_feedback_tasks == {}
    finally:
        gate.release.set()
        await asyncio.gather(recovering, return_exceptions=True)
        await _turns()


@pytest.mark.parametrize("value", ["online", "offline"])
async def test_broker_error_leaves_unknown_debt_and_retries_only_on_existing_pass(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, value: Literal["online", "offline"]
) -> None:
    rig = capacity_rig
    if value == "online":
        await _fault(rig)
        await rig.drain()
    original = rig.mqtt.publish
    attempts: list[str] = []
    failing = True

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == AVAILABILITY:
            attempts.append(payload)
            if failing and payload == value:
                raise OSError("synthetic local publish failure")
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    if value == "offline":
        await _fault(rig)
    else:
        try:
            await rig.bridge.reconcile()
        except OSError:
            pass
    await _turns()
    assert attempts == [value], "owner spun retries without another existing pass"
    assert rig.bridge._mesh_availability is None, "ambiguous failure left a suppressing cache"
    await _closed(rig)
    failing = False
    if value == "offline":
        rig.raw.peripherals = {}
    await rig.bridge.poll_once()
    await _turns()
    assert attempts == [value, value]
    assert rig.bridge._mesh_availability == value
    if value == "online":
        await _native(rig)
    else:
        await _closed(rig)


@pytest.mark.parametrize("revoked", [False, True])
@pytest.mark.parametrize("pid", ["load", INFRASTRUCTURE])
async def test_queued_native_survives_healthy_read_but_not_revocation_and_recovery(
    capacity_rig: _Rig, revoked: bool, pid: str
) -> None:
    rig = capacity_rig
    _add_infrastructure(rig)
    await rig.bridge.reconcile()
    await _native(rig, "blocker")
    lock = rig.adapter._write_locks["ble_mesh"]
    await lock.acquire()
    pending = asyncio.create_task(_observe_internal_cancel(_native(rig, pid)))
    try:
        await _turns()
        assert any(a.peripheral_id == pid for a in rig.adapter._write_admissions.values())
        assert not pending.done()
        devices = await rig.adapter.get_all()
        if revoked:
            await _fault(rig)
            await _turns()
            # A new proof can reopen NEW work, never the tombstoned old start.
            await rig.bridge.poll_once()
            await _turns()
        starts = list(rig.harness.write_starts)
        lock.release()
        await _turns()
        assert pending.done(), "read fence left previously admitted native work stuck"
        result = await pending
        if revoked:
            assert isinstance(result, WriteCancelled)
            assert rig.harness.write_starts == starts
        else:
            assert result is None, "routine healthy read revoked previously admitted work"
            assert rig.harness.write_starts == starts + ["ble_mesh"]
            await rig.bridge.poll_once(devices)
        await _native(rig, pid)
    finally:
        if lock.locked():
            lock.release()
        await asyncio.gather(pending, return_exceptions=True)


async def test_read_fence_drops_new_candidate_before_raw_variable_materialization(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    original = rig.harness.observers[0].get_device
    entered, release = asyncio.Event(), asyncio.Event()
    touched: list[str] = []

    class UnreadVariable(_RawVariable):
        @property
        def value(self) -> str:
            touched.append("value")
            return "1"

        @value.setter
        def value(self, value: str) -> None:
            pass

    async def read(device_id: str) -> _RawDevice:
        entered.set()
        await release.wait()
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    pending = asyncio.create_task(rig.bridge.poll_once())
    try:
        await _turns()
        assert entered.is_set()
        candidate = _load()
        candidate.variables = {"on": UnreadVariable("1")}
        rig.adapter._dispatch_raw_device(_RawDevice("ble_mesh", {"new": candidate}))
        await _turns()
        assert touched == [], "new admission crossed the read fence into raw variable work"
        assert "new" not in rig.bridge._tracked_mesh_ids()
        assert all("/new/" not in topic for topic, _, _ in rig.mqtt.published)
    finally:
        release.set()
        await pending


@pytest.mark.parametrize("fault", ["failed", "library_cancelled", "cancelled", "missing"])
@pytest.mark.parametrize("new_generation", [False, True])
async def test_stale_read_failure_cannot_revoke_newer_settled_proof(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    fault: str,
    new_generation: bool,
) -> None:
    rig = capacity_rig
    original = rig.harness.observers[0].get_device
    entered, release = asyncio.Event(), asyncio.Event()
    first = True

    async def read(device_id: str) -> _RawDevice | None:
        nonlocal first
        if device_id == "ble_mesh" and first:
            first = False
            entered.set()
            await release.wait()
            if fault == "failed":
                raise TimeoutError("older aggregate failure")
            if fault == "library_cancelled":
                raise asyncio.CancelledError
            return None
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    old = asyncio.create_task(rig.adapter.get_all())
    try:
        await _turns()
        assert entered.is_set()
        if new_generation:
            rig.adapter._on_proc_reconnect()
            await _turns()
        await rig.bridge.reconcile()
        await _turns()
        assert rig.bridge._mesh_availability == "online"
        offset = len(rig.mqtt.published)
        if fault == "cancelled":
            old.cancel()
        else:
            release.set()
        if fault in ("failed", "library_cancelled"):
            with pytest.raises(TimeoutError):
                await old
        elif fault == "cancelled":
            with pytest.raises(asyncio.CancelledError):
                await old
        else:
            await old
        await _turns()
        assert "offline" not in rig.availability(offset)
        assert rig.bridge._mesh_availability == "online"
        await _native(rig)
    finally:
        release.set()
        await asyncio.gather(old, return_exceptions=True)


async def test_missing_sequence_revokes_older_suspended_delivery_and_partial_refresh(
    capacity_rig: _Rig,
) -> None:
    rig = capacity_rig
    older = await rig.adapter.get_all()
    await _fault(rig)
    await _turns()
    await rig.bridge.poll_once(older)
    rig.adapter._dispatch_raw_device(rig.raw)
    await _turns()
    assert rig.bridge._mesh_availability == "offline"
    await _closed(rig)
    await rig.bridge.poll_once()
    await _turns()
    assert rig.bridge._mesh_availability == "online"
    await _native(rig)


async def test_cleanup_debt_requires_newer_proof_after_actual_cleanup_exit(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    original = rig.mqtt.unsubscribe
    entered, release = asyncio.Event(), asyncio.Event()

    async def unsubscribe(topic: str) -> None:
        entered.set()
        await release.wait()
        await original(topic)

    monkeypatch.setattr(rig.mqtt, "unsubscribe", unsubscribe)
    try:
        await _delete_device(rig)
        await _turns()
        assert entered.is_set()
        assert rig.bridge._retiring_mesh_ids()
        await _closed(rig)
        await rig.bridge.poll_once()
        await _turns()
        assert rig.bridge._mesh_availability == "offline"
        await _closed(rig)
        release.set()
        await _turns()
        assert not rig.bridge._retiring_mesh_ids()
        assert rig.bridge._mesh_availability == "offline"
        await _closed(rig)
        await rig.bridge.poll_once()
        await _turns()
        assert rig.bridge._mesh_availability == "online"
        await _native(rig)
    finally:
        release.set()
        await _turns()


async def test_initial_unknown_empty_and_partial_need_complete_nonempty_proof(
    unsettled_rig: _Rig,
) -> None:
    rig = unsettled_rig
    await _closed(rig)
    await _closed(rig, INFRASTRUCTURE)
    fitting = rig.raw.peripherals
    rig.raw.peripherals = {}
    await rig.bridge.poll_once()
    await _turns()
    assert rig.availability() and rig.availability()[-1] == "offline"
    assert rig.bridge._mesh_availability == "offline"
    rig.raw.peripherals = fitting
    rig.adapter._dispatch_raw_device(rig.raw)
    await _turns()
    await _closed(rig)
    assert rig.bridge._mesh_availability == "offline"
    await rig.bridge.poll_once()
    await _turns()
    assert rig.bridge._mesh_availability == "online"
    await _native(rig)


async def test_offline_to_offline_revocation_invalidates_old_return_and_repairs_current_revision(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    original = rig.mqtt.publish
    releases = [asyncio.Event(), asyncio.Event()]
    entered: list[str] = []

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == AVAILABILITY:
            index = len(entered)
            entered.append(payload)
            assert payload == "offline"
            assert index < 2, "owner generated an unbounded OFFLINE retry loop"
            await releases[index].wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    try:
        await _fault(rig)
        await _turns()
        assert entered == ["offline"]
        await _fault(rig)
        assert rig.bridge._mesh_availability is None, "new revocation retained old cache authority"
        await _closed(rig)
        releases[0].set()
        await _turns()
        assert entered == ["offline", "offline"], "OFFLINE revocation reused an obsolete acceptance"
        assert rig.bridge._mesh_availability is None, (
            "old OFFLINE return committed a newer revision"
        )
        releases[1].set()
        await _turns()
        assert rig.bridge._mesh_availability == "offline"
        assert rig.availability()[-2:] == ["offline", "offline"]
        await _closed(rig)
        assert not rig.bridge._mesh_feedback_tasks
    finally:
        for release in releases:
            release.set()
        await _turns()


async def test_local_acceptance_can_precede_fake_retained_delivery_without_puback(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await _fault(rig)
    await rig.drain()
    original = rig.mqtt.publish
    pending: list[tuple[str, str, bool, int]] = []

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == AVAILABILITY and payload == "online":
            pending.append((topic, payload, retain, qos))
            return
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    acknowledgements = rig.mqtt.acknowledged_qos1
    await rig.bridge.reconcile()
    await _turns()
    assert pending == [(AVAILABILITY, "online", True, 0)]
    assert rig.availability()[-1] == "offline"
    assert rig.bridge._mesh_availability == "online"
    await _native(rig)
    assert rig.mqtt.acknowledged_qos1 == acknowledgements
    for topic, payload, retain, qos in pending:
        await original(topic, payload, retain, qos)
    assert rig.availability()[-1] == "online"
    assert not rig.bridge._mesh_feedback_tasks
