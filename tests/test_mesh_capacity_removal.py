"""S18 A2 observer/adapter/Bridge schedules on existing maps and wire topics.

Ports of S9 capacity/removal schedules, without its registry/driver APIs.
Wire fixtures follow message_bus.thrift@b12fe272 and lib@ff334ea4; they are
schema-shaped synthetic data, not recorded panel captures.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from brilliant_mqtt import bus as bus_module
from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.desired_state import DesiredState
from brilliant_mqtt.mapping import EntityDescriptor
from brilliant_mqtt.model import BrilliantDevice, Variable
from brilliant_mqtt.write_admission import WriteCancelled
from tests.fakes import FakeMqtt, _RawDevice, _RawPeripheral, _RawVariable, _StartHarness


@dataclass(slots=True)
class _WireVariable:
    name: str
    value: str | None
    timestamp: int | None = 102
    externally_settable: bool = True


@dataclass(slots=True)
class _ModifiedVariable:
    variable_name: str
    variable: _WireVariable | None = None
    deletion_timestamp: int | None = None


def _report(pid: str, *, deleted: bool = False) -> SimpleNamespace:
    return SimpleNamespace(
        peripheral_id=pid,
        deleted=deleted,
        modified_variables=None if deleted else [_ModifiedVariable("on", _WireVariable("on", "1"))],
        peripheral_type=27,
        peripheral_type_changed=False,
        status=1,
        peripheral_status_changed=False,
        timestamp=102,
        prior_timestamp=101,
        prior_deleted_variables=[],
    )


def _load() -> _RawPeripheral:
    raw = _RawPeripheral()
    raw.peripheral_type = 27
    raw.variables["enable_motion_score"] = _RawVariable("1")
    return raw


def _inventory(count: int) -> dict[str, _RawPeripheral]:
    return {f"load-{index}": _load() for index in range(count)}


@dataclass
class _Rig:
    harness: _StartHarness
    adapter: RpcBusAdapter
    bridge: Bridge
    mqtt: FakeMqtt
    raw: _RawDevice

    async def drain(self) -> None:
        while self.adapter._push_tasks:
            await asyncio.wait_for(
                asyncio.gather(*tuple(self.adapter._push_tasks.values())), timeout=2
            )
        # Zero-payload control frames can schedule broker cleanup without a
        # value-drain task. Join that work through the existing task registry.
        cleanup = [
            task
            for task in self.bridge._mesh_feedback_tasks
            if task.get_name().startswith(
                ("brilliant-mqtt-mesh-retire-", "brilliant-mqtt-mesh-offline")
            )
        ]
        if cleanup:
            await asyncio.wait_for(asyncio.gather(*cleanup, return_exceptions=True), timeout=2)

    async def notify(self, reports: list[SimpleNamespace]) -> None:
        await self.harness.observers[0].handle_notification(
            notification=SimpleNamespace(
                updated_device=self.raw, deleted=False, modified_peripherals=reports
            )
        )
        await self.drain()

    def availability(self, offset: int = 0) -> list[str]:
        return [
            payload
            for topic, payload, _ in self.mqtt.published[offset:]
            if topic == "brilliant/mesh/availability"
        ]


@pytest.fixture
async def capacity_rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Rig]:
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
        await bridge.reconcile()
        yield _Rig(harness, adapter, bridge, mqtt, raw)
    finally:
        harness.write_release.set()
        await bridge.shutdown_mesh_feedback()
        await bridge.shutdown_wired_feedback()
        await adapter.shutdown()


@pytest.mark.parametrize("count", (256, 257))
@pytest.mark.parametrize("source", ("read", "push"))
async def test_rule_a_raw_capacity_precedes_variable_access(
    capacity_rig: _Rig, count: int, source: str
) -> None:
    rig = capacity_rig
    touched: list[str] = []

    class TrackedVariable(_RawVariable):
        @property
        def value(self) -> str:
            touched.append("value")
            return "1"

        @value.setter
        def value(self, value: str) -> None:
            pass

    rig.raw.peripherals = {"load": _load(), "blocker": _load(), **_inventory(count - 2)}
    for raw in rig.raw.peripherals.values():
        raw.variables = {"on": TrackedVariable("1")}
    # Infrastructure contributes to the raw ceiling even without an entity.
    rig.raw.peripherals[f"load-{count - 3}"].peripheral_type = 42
    if source == "read":
        await rig.adapter.get_all()
    else:
        reports = []
        for pid, raw in rig.raw.peripherals.items():
            report = _report(pid)
            report.peripheral_type = raw.peripheral_type
            reports.append(report)
        await rig.notify(reports)
    if count == 257:
        assert touched == [], f"overflow performed {len(touched)} raw value reads"
    else:
        assert touched, "fitting inventory must exercise real field materialization"


@pytest.mark.parametrize("observable", ("wire", "routes", "primary", "auxiliary"))
async def test_rule_b_overflow_revokes_existing_mesh_service(
    capacity_rig: _Rig, observable: str
) -> None:
    rig = capacity_rig
    primary = "brilliant/mesh/load/set"
    auxiliary = "brilliant/mesh/load/set_enable_motion_score"
    assert primary in rig.mqtt.subscriptions
    assert auxiliary in rig.mqtt.subscriptions
    fitting = rig.raw.peripherals
    rig.raw.peripherals = {**_inventory(255), **(fitting or {})}
    offset = len(rig.mqtt.published)
    await rig.bridge.reconcile()
    if observable == "wire":
        assert rig.availability(offset) == ["offline"]
    elif observable == "routes":
        assert rig.bridge._devices == {}
        assert rig.bridge._by_cmd_topic == {}
        assert rig.bridge._subscribed == set()
        assert rig.mqtt.subscriptions == []
    else:
        await rig.mqtt.inject(
            primary if observable == "primary" else auxiliary,
            '{"state":"OFF"}' if observable == "primary" else "OFF",
        )
        assert rig.harness.write_starts == []


@pytest.mark.parametrize("source", ("reconcile", "poll", "deletion"))
@pytest.mark.parametrize("observable", ("cache", "routes", "native", "discovery"))
async def test_rule_e_authoritative_removal_retires_load(
    capacity_rig: _Rig, source: str, observable: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals.pop("load")
    if source == "deletion":
        await rig.notify([_report("load", deleted=True)])
    elif source == "poll":
        await rig.bridge.poll_once()
    else:
        await rig.bridge.reconcile()
    primary = "brilliant/mesh/load/set"
    if observable == "cache":
        assert "load" not in rig.bridge._devices
        assert "load" not in rig.bridge._last_state_payload
        assert "load" not in rig.bridge._last_state_fields
    elif observable == "routes":
        assert primary not in rig.bridge._by_cmd_topic
        assert primary not in rig.mqtt.subscriptions
        assert primary in rig.mqtt.unsubscriptions
    elif observable == "native":
        await rig.mqtt.inject(primary, '{"state":"OFF"}')
        assert rig.harness.write_starts == []
    else:
        configs = [
            payload
            for topic, payload, _ in rig.mqtt.published
            if topic == "homeassistant/light/brilliant_mesh_load/config"
        ]
        assert configs and configs[-1] == ""
    # A surviving load stays usable; removal does not globally disable mesh.
    await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("source", ("reconcile", "poll"))
async def test_empty_complete_inventory_preserves_command_eligibility(
    capacity_rig: _Rig, source: str
) -> None:
    rig = capacity_rig
    before = copy.copy(rig.bridge._devices)
    routes = dict(rig.bridge._by_cmd_topic)
    subscriptions = set(rig.mqtt.subscriptions)
    rig.raw.peripherals = {}
    if source == "reconcile":
        await rig.bridge.reconcile()
    else:
        await rig.bridge.poll_once()
    assert rig.bridge._devices == before
    assert rig.bridge._by_cmd_topic == routes
    assert set(rig.mqtt.subscriptions) == subscriptions
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]


async def test_fitting_inventory_preserves_real_mesh_commands(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    rig.raw.peripherals = {"load": _load(), "blocker": _load(), **_inventory(254)}
    await rig.bridge.reconcile()
    assert len(rig.bridge._devices) == 256
    assert rig.availability()[-1] == "online"
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    await rig.mqtt.inject("brilliant/mesh/load/set_enable_motion_score", "OFF")
    assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]


@dataclass
class _Work:
    raw: int = 0
    delta: int = 0
    normalized: int = 0
    variables: int = 0
    devices: int = 0
    holders: int = 0
    remembered: int = 0
    routed: int = 0


def _track_work(rig: _Rig, patch: pytest.MonkeyPatch, work: _Work) -> None:
    normalize = bus_module.normalize_peripheral
    variable_init = Variable.__init__
    device_init = BrilliantDevice.__init__
    holder_init = bus_module._PendingPeripheral.__init__
    remember = rig.bridge._remember_device
    register = rig.bridge._register_command_topic

    def normalized(device_id: str, peripheral_id: str, raw: Any) -> BrilliantDevice:
        work.normalized += 1
        return normalize(device_id, peripheral_id, raw)

    def variable(self: Variable, *args: Any, **kwargs: Any) -> None:
        work.variables += 1
        variable_init(self, *args, **kwargs)

    def device(self: BrilliantDevice, *args: Any, **kwargs: Any) -> None:
        work.devices += 1
        device_init(self, *args, **kwargs)

    def holder(self: bus_module._PendingPeripheral, *args: Any, **kwargs: Any) -> None:
        work.holders += 1
        holder_init(self, *args, **kwargs)

    def remembered(device: BrilliantDevice) -> None:
        work.remembered += 1
        remember(device)

    def routed(pid: str, descriptor: EntityDescriptor) -> None:
        work.routed += 1
        register(pid, descriptor)

    patch.setattr(bus_module, "normalize_peripheral", normalized)
    patch.setattr(Variable, "__init__", variable)
    patch.setattr(BrilliantDevice, "__init__", device)
    patch.setattr(bus_module._PendingPeripheral, "__init__", holder)
    patch.setattr(rig.bridge, "_remember_device", remembered)
    patch.setattr(rig.bridge, "_register_command_topic", routed)


def _thirty_fields(
    count: int, work: _Work, *, infrastructure: bool = False
) -> tuple[dict[str, _RawPeripheral], list[SimpleNamespace]]:
    class TrackedRaw(_RawVariable):
        timestamp = 101

        def __getattribute__(self, name: str) -> Any:
            if name in ("value", "externally_settable", "timestamp"):
                work.raw += 1
            return super().__getattribute__(name)

    class TrackedDelta(_ModifiedVariable):
        __slots__ = ()

        def __getattribute__(self, name: str) -> Any:
            if name in ("variable_name", "variable", "deletion_timestamp"):
                work.delta += 1
            return super().__getattribute__(name)

    inventory = {"load": _load(), "blocker": _load(), **_inventory(count - 2)}
    reports = []
    names = ["on", *(f"field-{index}" for index in range(29))]
    for index, (pid, raw) in enumerate(inventory.items()):
        raw.variables = {name: TrackedRaw("1") for name in names}
        if infrastructure and index == count - 1:
            raw.peripheral_type = 42
        report = _report(pid)
        report.peripheral_type = raw.peripheral_type
        report.modified_variables = [TrackedDelta(name, _WireVariable(name, "1")) for name in names]
        reports.append(report)
    return inventory, reports


@pytest.mark.parametrize("count", (256, 257))
@pytest.mark.parametrize("source", ("read", "push", "leading_deletion"))
@pytest.mark.parametrize("observable", ("field_work", "construction_and_ownership"))
async def test_rule_a_thirty_fields_preflight_before_any_materialization(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    count: int,
    source: str,
    observable: str,
) -> None:
    rig = capacity_rig
    work = _Work()
    rig.raw.peripherals, reports = _thirty_fields(count, work, infrastructure=True)
    if source == "leading_deletion":
        reports.insert(0, _report("already-removed", deleted=True))
    _track_work(rig, monkeypatch, work)
    if source == "read":
        await rig.bridge.reconcile()
    else:
        await rig.notify(reports)
    if count == 256:
        assert work.raw > 0 and work.normalized >= 256
        assert work.variables >= 256 * 30
        if source != "read":
            assert work.delta >= 256 * 30
        return
    if observable == "field_work":
        assert (work.raw, work.delta) == (0, 0), work
    else:
        assert (
            work.normalized,
            work.variables,
            work.devices,
            work.holders,
            work.remembered,
            work.routed,
        ) == (0, 0, 0, 0, 0, 0), work
        assert rig.bridge._devices == {}
        assert rig.bridge._by_cmd_topic == {}
        assert rig.harness.write_starts == []


async def test_rule_a_disjoint_small_positive_frames_bound_cached_loads(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    peaks = []
    for index in range(257):
        pid = f"disjoint-{index}"
        rig.raw.peripherals = {pid: _load()}
        await rig.notify([_report(pid)])
        peaks.append(len(rig.bridge._devices))
    assert max(peaks) <= 256, f"single-member frames retained {max(peaks)} cached loads"
    assert len(rig.bridge._last_state_payload) <= 256
    assert len(rig.bridge._last_state_fields) <= 256
    assert len(rig.bridge._by_cmd_topic) <= 256 * 2


@pytest.mark.parametrize("source", ("push", "read"))
async def test_rule_b_repeated_overflow_stays_offline_then_fitting_recovers(
    capacity_rig: _Rig, source: str
) -> None:
    rig = capacity_rig
    fitting = rig.raw.peripherals
    rig.raw.peripherals = {**(fitting or {}), **_inventory(255)}
    offset = len(rig.mqtt.published)
    for _ in range(3):
        if source == "push":
            await rig.notify([_report(pid) for pid in rig.raw.peripherals])
        else:
            await rig.bridge.reconcile()
            await rig.bridge.poll_once()
    overflow_statuses = rig.availability(offset)
    rig.raw.peripherals = fitting
    recovery_offset = len(rig.mqtt.published)
    await rig.bridge.reconcile()
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert overflow_statuses and set(overflow_statuses) == {"offline"}, overflow_statuses
    assert rig.availability(recovery_offset) == ["online"]
    assert rig.harness.write_starts == ["ble_mesh"]


async def test_rule_b_overflow_cleans_pending_confirmation_and_feedback(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert "load" in rig.bridge._pending_mesh
    timer = rig.bridge._mesh_confirm_tasks["load"]
    assert not timer.done()
    rig.raw.peripherals = {**(rig.raw.peripherals or {}), **_inventory(255)}
    await rig.notify([_report(pid) for pid in rig.raw.peripherals])
    assert rig.bridge._pending_mesh == {}
    assert rig.bridge._mesh_confirm_tasks == {}
    assert rig.bridge._mesh_feedback == {}
    assert rig.bridge._mesh_feedback_tasks == {}
    assert timer.done()


async def test_rule_b_overflow_preserves_simultaneous_wired_service(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    wired = Bridge(
        rig.adapter, rig.mqtt, "own", include=lambda device_id: device_id == "own-device"
    )
    # Exercise both scopes in one Bridge as well: withdraw() would clear wired state.
    mixed = Bridge(rig.adapter, rig.mqtt, "mixed")
    original = rig.harness.observers[0].get_device

    async def get_device(device_id: str) -> _RawDevice:
        return (
            _RawDevice(device_id, {"wired": _load()})
            if device_id == "own-device"
            else await original(device_id)
        )

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(rig.harness.observers[0], "get_device", get_device)
        try:
            await wired.reconcile()
            await mixed.reconcile()
            rig.raw.peripherals = {**(rig.raw.peripherals or {}), **_inventory(255)}
            await rig.notify([_report(pid) for pid in rig.raw.peripherals])
            await wired.poll_once()
            await mixed.poll_once()
            await rig.mqtt.inject("brilliant/own/wired/set", '{"state":"OFF"}')
            await rig.mqtt.inject("brilliant/mixed/wired/set", '{"state":"OFF"}')
            assert rig.harness.write_starts == ["own-device", "own-device"]
            assert "wired" in mixed._devices
            assert "load" not in mixed._devices
            assert "brilliant/mixed/wired/set" in mixed._by_cmd_topic
            assert rig.availability()[-1] == "offline"
        finally:
            await wired.shutdown_mesh_feedback()
            await wired.shutdown_wired_feedback()
            await mixed.shutdown_mesh_feedback()
            await mixed.shutdown_wired_feedback()


async def _until(predicate: Callable[[], bool]) -> None:
    for _ in range(1000):
        if predicate():
            return
        await asyncio.sleep(0)
    raise AssertionError("native admission gate did not become ready")


async def _observe_internal_cancel(operation: Awaitable[None]) -> WriteCancelled | None:
    # Catch inside the task: Python 3.10 normalizes CancelledError subclasses
    # crossing a Task/gather boundary, hiding the adapter's discriminator.
    try:
        await operation
    except WriteCancelled as error:
        return error
    return None


@pytest.mark.parametrize("revocation", ("overflow", "deletion"))
@pytest.mark.parametrize("write", ("primary", "auxiliary", "maintenance"))
@pytest.mark.parametrize("gate", ("waiting", "resident"))
async def test_rule_b_preissue_revokes_unissued_writes_preserving_issued_completion(
    capacity_rig: _Rig, tmp_path: Path, revocation: str, write: str, gate: str
) -> None:
    rig = capacity_rig
    rig.harness.write_release.clear()
    issued = asyncio.create_task(
        rig.adapter.set_variables("ble_mesh", "blocker", [VarSet("on", "0")])
    )
    await _until(lambda: rig.harness.writes_in_flight == 1)
    lock = rig.adapter._write_locks["ble_mesh"]
    if gate == "resident":
        # No native blocker in this variant: the selected write waits on a held
        # real device lock after leaving the scheduler's waiting list.
        rig.harness.write_release.set()
        assert await issued == repr("ok")
        await lock.acquire()
    if write == "maintenance":
        desired = DesiredState(tmp_path / "desired.json")
        desired.record("load", "enable_motion_score", "0")
        rig.bridge._desired = desired
        pending = asyncio.create_task(_observe_internal_cancel(rig.bridge.poll_once()))
    else:
        pending = asyncio.create_task(
            _observe_internal_cancel(
                rig.mqtt.inject(
                    "brilliant/mesh/load/set"
                    if write == "primary"
                    else "brilliant/mesh/load/set_enable_motion_score",
                    '{"state":"OFF"}' if write == "primary" else "OFF",
                )
            )
        )
    try:
        await _until(
            lambda: any(a.peripheral_id == "load" for a in rig.adapter._write_admissions.values())
        )
        await asyncio.sleep(0)
        if gate == "resident":
            assert rig.adapter._write_serving["ble_mesh"].peripheral_id == "load"
        starts_before_revocation = list(rig.harness.write_starts)
        if revocation == "overflow":
            rig.raw.peripherals = {**(rig.raw.peripherals or {}), **_inventory(255)}
            await rig.notify([_report(pid) for pid in rig.raw.peripherals])
        else:
            assert rig.raw.peripherals is not None
            rig.raw.peripherals.pop("load")
            await rig.notify([_report("load", deleted=True)])
        if gate == "waiting":
            assert not issued.done()
            assert rig.harness.writes_in_flight == 1
        else:
            lock.release()
        rig.harness.write_release.set()
        assert await asyncio.wait_for(issued, timeout=2) == repr("ok")
        result = (await asyncio.wait_for(asyncio.gather(pending, return_exceptions=True), 2))[0]
        assert result is None or isinstance(result, WriteCancelled), result
        assert rig.harness.write_starts == starts_before_revocation
        assert "load" not in rig.bridge._pending_mesh
        assert "load" not in rig.bridge._mesh_confirm_tasks
    finally:
        if gate == "resident" and lock.locked():
            lock.release()
        rig.harness.write_release.set()
        await asyncio.gather(issued, pending, return_exceptions=True)


@pytest.mark.parametrize("prefix", ("tail_after_257_deletions", "mixed"))
async def test_rule_e_tail_explicit_deletion_is_never_truncated(
    capacity_rig: _Rig, prefix: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals.pop("load")
    reports = [_report(f"gone-{index}", deleted=True) for index in range(257)]
    if prefix == "mixed":
        reports.insert(0, _report("blocker"))
        reports.insert(150, _report("blocker"))
    reports.append(_report("load", deleted=True))
    await rig.notify(reports)
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert ("load" in rig.bridge._devices, rig.harness.write_starts) == (False, [])
    assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
    await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("map_present", (False, True))
async def test_rule_e_explicit_deletion_without_surviving_payload_delivers_cleanup(
    capacity_rig: _Rig, map_present: bool
) -> None:
    rig = capacity_rig
    rig.raw.peripherals = {} if map_present else None
    await rig.notify([_report("load", deleted=True)])
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert ("load" in rig.bridge._devices, rig.harness.write_starts) == (False, [])


@pytest.mark.parametrize("source", ("empty", "missing_map", "missing_device", "failed"))
async def test_failed_incomplete_or_empty_inventory_preserves_prior_binding(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    rig = capacity_rig
    before = dict(rig.bridge._devices)
    routes = dict(rig.bridge._by_cmd_topic)
    subscriptions = set(rig.mqtt.subscriptions)
    original = rig.harness.observers[0].get_device

    async def get_device(device_id: str) -> _RawDevice | None:
        if device_id != "ble_mesh":
            result = await original(device_id)
            assert isinstance(result, _RawDevice)
            return result
        if source == "failed":
            raise TimeoutError("synthetic scoped read failure")
        if source == "missing_device":
            return None
        return _RawDevice("ble_mesh", {} if source == "empty" else None)

    monkeypatch.setattr(rig.harness.observers[0], "get_device", get_device)
    if source == "failed":
        with pytest.raises(TimeoutError):
            await rig.bridge.reconcile()
    else:
        await rig.bridge.reconcile()
    assert rig.bridge._devices == before
    assert rig.bridge._by_cmd_topic == routes
    assert set(rig.mqtt.subscriptions) == subscriptions
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize(
    "evidence", ("stale_present", "string", "integer", "none", "duplicate", "variable_deletion")
)
async def test_stale_or_malformed_deletion_does_not_retire_load(
    capacity_rig: _Rig, evidence: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    reports = [_report("load", deleted=True)]
    if evidence != "stale_present":
        load = rig.raw.peripherals.pop("load")
        if evidence == "duplicate":
            reports.append(_report("load"))
        elif evidence == "variable_deletion":
            # A real variable tombstone removes one field, not the peripheral.
            rig.raw.peripherals["load"] = load
            report = _report("load")
            report.modified_variables = [_ModifiedVariable("old-field", deletion_timestamp=102)]
            reports = [report]
        else:
            reports[0].deleted = {"string": "true", "integer": 1, "none": None}[evidence]
    routes = dict(rig.bridge._by_cmd_topic)
    await rig.notify(reports)
    assert "load" in rig.bridge._devices
    assert rig.bridge._by_cmd_topic == routes
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("revocation", ("overflow", "deletion"))
async def test_rule_b_coalescing_cannot_erase_revocation(
    capacity_rig: _Rig, revocation: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    fitting = copy.deepcopy(rig.raw)
    if revocation == "overflow":
        rig.raw.peripherals = {**rig.raw.peripherals, **_inventory(255)}
        reports = [_report(pid) for pid in rig.raw.peripherals]
    else:
        rig.raw.peripherals.pop("load")
        reports = [_report("load", deleted=True)]
    observer = rig.harness.observers[0]
    # Deliberately no drain between these frames: the ordinary value queue
    # coalesces; the first frame's revocation must still take effect.
    await observer.handle_notification(
        notification=SimpleNamespace(
            updated_device=rig.raw, deleted=False, modified_peripherals=reports
        )
    )
    await observer.handle_notification(
        notification=SimpleNamespace(updated_device=fitting, deleted=False, modified_peripherals=[])
    )
    await rig.drain()
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == []
    assert "load" not in rig.bridge._devices
    if revocation == "overflow":
        assert rig.availability()[-1] == "offline"


@pytest.mark.parametrize("reappearance", ("neutral", "positive", "complete_read"))
async def test_rule_e_reappearance_requires_fresh_admission(
    capacity_rig: _Rig, reappearance: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    load = rig.raw.peripherals.pop("load")
    await rig.notify([_report("load", deleted=True)])
    # Exercise the reappearance even on main, where the initial deletion is lost.
    rig.raw.peripherals["load"] = load
    if reappearance == "complete_read":
        await rig.bridge.reconcile()
    else:
        await rig.notify([_report("load")] if reappearance == "positive" else [])
        if reappearance == "positive":
            await rig.bridge.reconcile()
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    expected = [] if reappearance == "neutral" else ["ble_mesh"]
    assert rig.harness.write_starts == expected
    assert ("load" in rig.bridge._devices) == (reappearance != "neutral")


async def test_retirement_retries_failed_unsubscribe_from_retained_binding(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    original = rig.mqtt.unsubscribe
    attempts = []

    async def unsubscribe(topic: str) -> None:
        attempts.append(topic)
        raise RuntimeError("synthetic unsubscribe failure")

    monkeypatch.setattr(rig.mqtt, "unsubscribe", unsubscribe)
    assert rig.raw.peripherals is not None
    rig.raw.peripherals.pop("load")
    await rig.notify([_report("load", deleted=True)])
    assert attempts
    primary = "brilliant/mesh/load/set"
    assert primary not in rig.bridge._by_cmd_topic
    await rig.mqtt.inject(primary, '{"state":"OFF"}')
    assert rig.harness.write_starts == []
    monkeypatch.setattr(rig.mqtt, "unsubscribe", original)
    await rig.bridge.reconcile()
    assert primary not in rig.mqtt.subscriptions
    assert "brilliant/mesh/load/set_enable_motion_score" not in rig.mqtt.subscriptions
    assert "load" not in rig.bridge._devices


@pytest.mark.parametrize("reappear", (False, True))
async def test_issued_removed_load_completes_without_old_feedback_rearm(
    capacity_rig: _Rig, reappear: bool
) -> None:
    rig = capacity_rig
    rig.harness.write_release.clear()
    issued = asyncio.create_task(rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}'))
    try:
        await _until(lambda: rig.harness.writes_in_flight == 1)
        assert rig.raw.peripherals is not None
        load = rig.raw.peripherals.pop("load")
        await rig.notify([_report("load", deleted=True)])
        assert not issued.done()
        assert rig.harness.writes_in_flight == 1
        if reappear:
            rig.raw.peripherals["load"] = load
            await rig.notify([_report("load")])
            await rig.bridge.reconcile()
        rig.harness.write_release.set()
        await asyncio.wait_for(issued, timeout=2)
        assert rig.harness.write_starts == ["ble_mesh"]
        assert "load" not in rig.bridge._pending_mesh
        assert "load" not in rig.bridge._mesh_confirm_tasks
        if reappear:
            await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"ON"}')
            assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]
            assert rig.bridge._pending_mesh["load"].targets == {"on": "1"}
    finally:
        rig.harness.write_release.set()
        await asyncio.gather(issued, return_exceptions=True)


async def test_popped_positive_frame_cannot_admit_pid_deleted_while_broker_waits(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    rig.raw.peripherals["load"].variables["on"].value = "0"
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/load/state":
            entered.set()
            await release.wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    observer = rig.harness.observers[0]
    await observer.handle_notification(
        notification=SimpleNamespace(
            updated_device=rig.raw,
            deleted=False,
            modified_peripherals=[_report(pid) for pid in rig.raw.peripherals],
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=2)
        rig.raw.peripherals.pop("new")
        await observer.handle_notification(
            notification=SimpleNamespace(
                updated_device=rig.raw,
                deleted=False,
                modified_peripherals=[_report("new", deleted=True)],
            )
        )
    finally:
        release.set()
    await rig.drain()
    assert "new" not in rig.bridge._devices
    assert "brilliant/mesh/new/set" not in rig.mqtt.subscriptions


async def test_retirement_churn_reclaims_existing_generation_and_capture_maps(
    capacity_rig: _Rig,
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    load = rig.raw.peripherals.pop("load")
    await rig.notify([_report("load", deleted=True)])
    for index in range(260):
        pid = f"retired-{index}"
        rig.raw.peripherals[pid] = copy.deepcopy(load)
        await rig.notify([_report(pid)])
        await rig.bridge.reconcile()
        await rig.mqtt.inject(f"brilliant/mesh/{pid}/set", '{"state":"OFF"}')
        rig.raw.peripherals.pop(pid)
        await rig.notify([_report(pid, deleted=True)])
        assert len(rig.bridge._devices) == 1
        assert len(rig.bridge._command_generation) <= 1
        assert len(rig.bridge._mesh_write_generation) <= 1
        assert not rig.bridge._pending_mesh
        assert not rig.bridge._mesh_confirm_tasks
        assert not rig.bridge._mesh_feedback_tasks
    assert len({pid for owner, pid, _ in rig.adapter._field_eras if owner == "ble_mesh"}) <= 256


@pytest.mark.parametrize("blocked", ("config", "online"))
async def test_retirement_final_wire_repairs_already_started_broker_operation(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, blocked: str
) -> None:
    rig = capacity_rig
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish
    config = "homeassistant/light/brilliant_mesh_load/config"

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        gated = (
            (topic == config and bool(payload))
            if blocked == "config"
            else (topic == "brilliant/mesh/availability" and payload == "online")
        )
        if gated:
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                # Model a broker operation whose bytes were already handed off.
                await release.wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    old = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), timeout=2)
        assert rig.raw.peripherals is not None
        if blocked == "config":
            rig.raw.peripherals.pop("load")
            reports = [_report("load", deleted=True)]
        else:
            rig.raw.peripherals.update(_inventory(255))
            reports = [_report(pid) for pid in rig.raw.peripherals]
        await rig.harness.observers[0].handle_notification(
            notification=SimpleNamespace(
                updated_device=rig.raw, deleted=False, modified_peripherals=reports
            )
        )
        await asyncio.sleep(0)
        await asyncio.sleep(0)
    finally:
        release.set()
        await asyncio.wait_for(old, timeout=2)
    await rig.drain()
    if blocked == "config":
        payloads = [payload for topic, payload, _ in rig.mqtt.published if topic == config]
        assert payloads[-1] == ""
    else:
        assert rig.availability()[-1] == "offline"
    assert "load" not in rig.bridge._devices
    assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions


@pytest.mark.parametrize("pending_count", (255, 256))
async def test_pending_positive_candidates_share_capacity_with_next_frame(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, pending_count: int
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals.update(_inventory(pending_count - 2))
    rig.raw.peripherals["load"].variables["on"].value = "0"
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish
    field_reads: list[str] = []

    class TrackedRaw(_RawVariable):
        def __getattribute__(self, name: str) -> Any:
            if name in ("value", "externally_settable", "timestamp"):
                field_reads.append(name)
            return super().__getattribute__(name)

    class TrackedDelta(_ModifiedVariable):
        __slots__ = ()

        def __getattribute__(self, name: str) -> Any:
            if name in ("variable_name", "variable", "deletion_timestamp"):
                field_reads.append(name)
            return super().__getattribute__(name)

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/load/state" and payload:
            entered.set()
            await release.wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    observer = rig.harness.observers[0]
    await observer.handle_notification(
        notification=SimpleNamespace(
            updated_device=rig.raw,
            deleted=False,
            modified_peripherals=[_report(pid) for pid in rig.raw.peripherals],
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), timeout=2)
        late = _load()
        late.variables["on"] = TrackedRaw("1")
        next_raw = _RawDevice("ble_mesh", {"late": late})
        report = _report("late")
        report.modified_variables = [TrackedDelta("on", _WireVariable("on", "1"))]
        await observer.handle_notification(
            notification=SimpleNamespace(
                updated_device=next_raw,
                deleted=False,
                modified_peripherals=[report],
            )
        )
    finally:
        release.set()
    await rig.drain()
    if pending_count == 256:
        assert rig.bridge._devices == {}
        assert rig.availability()[-1] == "offline"
        assert rig.harness.write_starts == []
        assert field_reads == []
    else:
        assert len(rig.bridge._devices) == 256
        assert rig.availability()[-1] == "online"
        assert field_reads


@pytest.mark.parametrize("read_first", (False, True))
async def test_complete_read_removes_only_older_missing_pending_candidates(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, read_first: bool
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    before = copy.deepcopy(rig.raw)
    broker_entered, broker_release = asyncio.Event(), asyncio.Event()
    tail_entered, tail_release = asyncio.Event(), asyncio.Event()
    publish_original = rig.mqtt.publish
    read_original = rig.harness.observers[0].get_device
    old_read: asyncio.Task[list[BrilliantDevice]] | None = None

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/load/state" and payload:
            broker_entered.set()
            await broker_release.wait()
        await publish_original(topic, payload, retain, qos)

    async def get_device(device_id: str) -> _RawDevice:
        if device_id == "tail":
            tail_entered.set()
            await tail_release.wait()
            return _RawDevice(device_id, {})
        if read_first and device_id == "ble_mesh":
            return before
        result = await read_original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    monkeypatch.setattr(rig.harness.observers[0], "get_device", get_device)
    try:
        if read_first:
            monkeypatch.setattr(rig.adapter, "_extra_device_ids", ("ble_mesh", "tail"))
            old_read = asyncio.create_task(rig.adapter.get_all())
            await asyncio.wait_for(tail_entered.wait(), timeout=2)
            # Make the old aggregate stale before capturing the later positive
            # frame; rejection of that read must not revoke newer holders.
            rig.raw.peripherals.pop("blocker")
            await rig.notify([_report("blocker", deleted=True)])
        rig.raw.peripherals["new"] = _load()
        rig.raw.peripherals["load"].variables["on"].value = "0"
        await rig.harness.observers[0].handle_notification(
            notification=SimpleNamespace(
                updated_device=rig.raw,
                deleted=False,
                modified_peripherals=[_report(pid) for pid in rig.raw.peripherals],
            )
        )
        await asyncio.wait_for(broker_entered.wait(), timeout=2)
        if read_first:
            tail_release.set()
            assert old_read is not None
            await asyncio.wait_for(old_read, timeout=2)
        else:
            rig.raw.peripherals.pop("new")
            await rig.adapter.get_all()
    finally:
        tail_release.set()
        broker_release.set()
        if old_read is not None:
            await asyncio.gather(old_read, return_exceptions=True)
    await rig.drain()
    assert ("new" in rig.bridge._devices) == read_first
    if read_first:
        assert "blocker" not in rig.bridge._devices
    assert rig.availability()[-1] == "online"
