"""Mesh binding admission through the production observer, adapter and bridge.

The first-sighting and sensor-retype schedules are adapted from the S9
test_astra_297_r5_verified.py and test_astra_297_r6.py regressions. Main has
no settlement registry: cached bindings, routes and native starts are checked
separately because discovery and subscriptions are reconcile-only.
"""

from __future__ import annotations

import asyncio
import copy
from collections.abc import AsyncIterator
from dataclasses import dataclass
from types import SimpleNamespace

import pytest

from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.model import DeviceKind, Variable
from tests.fakes import (
    FakeClock,
    FakeMqtt,
    FakeSleeper,
    _RawDevice,
    _RawPeripheral,
    _RawVariable,
    _StartHarness,
)

_UNTRUSTED_REPORTS = (
    "absent",
    "none",
    "empty",
    "malformed_list",
    "malformed_entry",
    "other",
    "duplicate_other",
    "malformed_variables",
    "duplicate_own",
    "deleted_own",
    "deleted_frame",
)


@dataclass(slots=True)
class _WireVariable:
    """Schema-faithful fake, not a recorded panel capture."""

    name: str
    value: str | None
    timestamp: int | None = 102
    externally_settable: bool = True


@dataclass(slots=True)
class _ModifiedVariable:
    """message_bus.thrift@b12fe272 fields; producer/consumer lib@ff334ea4."""

    variable_name: str
    variable: _WireVariable | None = None
    deletion_timestamp: int | None = None


def _modified_update(name: str, value: str | None = "1") -> _ModifiedVariable:
    return _ModifiedVariable(name, _WireVariable(name, value))


def _modified_deletion(name: str, timestamp: int = 102) -> _ModifiedVariable:
    return _ModifiedVariable(name, deletion_timestamp=timestamp)


def _report(
    peripheral_id: str,
    variable_name: str = "on",
    *,
    native_type: int = 27,
    type_changed: bool = False,
) -> SimpleNamespace:
    return SimpleNamespace(
        peripheral_id=peripheral_id,
        deleted=False,
        modified_variables=[_modified_update(variable_name)],
        peripheral_type=native_type,
        peripheral_type_changed=type_changed,
        status=1,
        timestamp=102,
        prior_timestamp=101,
        prior_deleted_variables=[],
        peripheral_status_changed=False,
    )


def _wire_report(
    peripheral_id: str,
    native_type: int | None,
    changed: bool | None,
    fields: list[_ModifiedVariable],
) -> SimpleNamespace:
    report = _report(peripheral_id)
    report.peripheral_type = native_type
    report.peripheral_type_changed = changed
    report.modified_variables = fields
    return report


def _notification(raw: _RawDevice, source: str, peripheral_id: str) -> SimpleNamespace:
    frame = SimpleNamespace(updated_device=raw, deleted=False)
    if source == "absent":
        return frame
    native_type = (
        raw.peripherals[peripheral_id].peripheral_type
        if raw.peripherals and peripheral_id in raw.peripherals
        else 27
    )
    reports: object
    if source == "none":
        reports = None
    elif source == "empty":
        reports = []
    elif source == "malformed_list":
        reports = "not a peripheral report list"
    elif source == "malformed_entry":
        reports = [SimpleNamespace(modified_variables=[])]
    elif source == "other":
        reports = [_report("blocker")]
    elif source == "duplicate_other":
        reports = [_report("blocker"), _report("blocker", "power")]
    elif source == "malformed_variables":
        report = _report(peripheral_id, native_type=native_type)
        report.modified_variables = "not a variable report list"
        reports = [report]
    elif source == "duplicate_own":
        reports = [
            _report(peripheral_id, native_type=native_type),
            _report(peripheral_id, "power", native_type=native_type),
        ]
    elif source == "deleted_own":
        report = _report(peripheral_id, native_type=native_type)
        report.deleted = True
        reports = [report]
    elif source == "deleted_frame":
        frame.deleted = True
        reports = [_report(peripheral_id, native_type=native_type)]
    elif source == "positive":
        reports = [_report(peripheral_id, native_type=native_type)]
    else:
        raise AssertionError(f"unknown notification source: {source}")
    frame.modified_peripherals = reports
    return frame


@dataclass
class _MeshRig:
    harness: _StartHarness
    adapter: RpcBusAdapter
    bridge: Bridge
    mqtt: FakeMqtt
    peripherals: dict[str, _RawPeripheral]
    raw: _RawDevice

    async def notify(self, raw: _RawDevice, source: str, peripheral_id: str) -> None:
        await self.deliver(_notification(raw, source, peripheral_id))

    async def deliver(self, frame: SimpleNamespace) -> None:
        await self.harness.observers[0].handle_notification(notification=frame)
        # The observer schedules delivery; drain its actual tasks rather than
        # relying on an arbitrary number of event-loop turns.
        while self.adapter._push_tasks:
            await asyncio.wait_for(
                asyncio.gather(*tuple(self.adapter._push_tasks.values())), timeout=2
            )


@pytest.fixture
async def mesh_rig(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_MeshRig]:
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    mqtt = FakeMqtt()
    bridge = Bridge(adapter, mqtt, "mesh", include=lambda device_id: device_id == "ble_mesh")
    blocker = _RawPeripheral()
    blocker.peripheral_type = 27
    peripherals = {"blocker": blocker}
    raw = _RawDevice("ble_mesh", peripherals)
    await adapter.start()

    async def get_device(device_id: str) -> _RawDevice:
        return raw if device_id == "ble_mesh" else _RawDevice(device_id, {})

    monkeypatch.setattr(harness.observers[0], "get_device", get_device, raising=False)
    try:
        await bridge.reconcile()
        yield _MeshRig(harness, adapter, bridge, mqtt, peripherals, raw)
    finally:
        await bridge.shutdown_mesh_feedback()
        await adapter.shutdown()


@pytest.mark.parametrize("source", (*_UNTRUSTED_REPORTS, "positive"))
async def test_rule_c_first_sighting_requires_own_pid_report(
    mesh_rig: _MeshRig, source: str
) -> None:
    rig = mesh_rig
    candidate = copy.deepcopy(rig.peripherals["blocker"])
    mirror = copy.deepcopy(rig.peripherals)
    mirror["new"] = candidate
    if source == "positive":
        rig.peripherals["new"] = candidate
    command = "brilliant/mesh/new/set"
    assert "new" not in rig.bridge._devices

    await rig.notify(_RawDevice("ble_mesh", mirror), source, "new")
    await rig.mqtt.inject(command, '{"state":"OFF"}')

    # Push delivery never installs new routes on main, even for a genuine PID.
    assert command not in rig.bridge._by_cmd_topic
    assert command not in rig.mqtt.subscriptions
    assert rig.harness.write_starts == []
    assert ("new" in rig.bridge._devices) == (source == "positive")
    if source == "positive":
        assert rig.bridge._devices["new"].kind is DeviceKind.LIGHT


@pytest.mark.parametrize("source", (*_UNTRUSTED_REPORTS, "positive"))
async def test_rule_d_known_sensor_requires_own_pid_report_to_become_load(
    mesh_rig: _MeshRig, source: str
) -> None:
    rig = mesh_rig
    sensor = _RawPeripheral("1", "movement_detected")
    sensor.peripheral_type = 5
    rig.peripherals["load"] = sensor
    await rig.bridge.reconcile()
    initial = rig.bridge._devices["load"]
    assert initial.kind is DeviceKind.BINARY_SENSOR
    command = "brilliant/mesh/load/set"
    assert command not in rig.bridge._by_cmd_topic
    assert command not in rig.mqtt.subscriptions

    mirror = copy.deepcopy(rig.peripherals)
    mirror["load"].peripheral_type = 27
    mirror["load"].variables["on"] = _RawVariable("1")
    if source == "positive":
        rig.peripherals["load"] = copy.deepcopy(mirror["load"])
    frame = _notification(_RawDevice("ble_mesh", mirror), source, "load")
    if source == "positive":
        frame.modified_peripherals[0].peripheral_type_changed = True
    await rig.deliver(frame)
    await rig.mqtt.inject(command, '{"state":"OFF"}')

    assert command not in rig.bridge._by_cmd_topic
    assert command not in rig.mqtt.subscriptions
    assert rig.harness.write_starts == []
    if source == "positive":
        assert rig.bridge._devices["load"].kind is DeviceKind.LIGHT
        assert rig.bridge._devices["load"].peripheral_type == 27
    else:
        assert rig.peripherals["load"].peripheral_type == 5
        cached = rig.bridge._devices["load"]
        assert (cached.kind, cached.peripheral_type) == (DeviceKind.BINARY_SENSOR, 5)


@pytest.mark.parametrize("source", ("positive", "complete_read"))
@pytest.mark.parametrize("initial", ("missing", "sensor"))
async def test_positive_binding_evidence_reconciles_real_command_route(
    mesh_rig: _MeshRig, source: str, initial: str
) -> None:
    rig = mesh_rig
    if initial == "sensor":
        sensor = _RawPeripheral("1", "movement_detected")
        sensor.peripheral_type = 5
        rig.peripherals["load"] = sensor
        await rig.bridge.reconcile()
        assert rig.bridge._devices["load"].kind is DeviceKind.BINARY_SENSOR
    load = _RawPeripheral()
    load.peripheral_type = 27
    rig.peripherals["load"] = load
    if source == "positive":
        frame = _notification(copy.deepcopy(rig.raw), source, "load")
        frame.modified_peripherals[0].peripheral_type_changed = initial == "sensor"
        await rig.deliver(frame)
        assert rig.bridge._devices["load"].kind is DeviceKind.LIGHT

    await rig.bridge.reconcile()
    command = "brilliant/mesh/load/set"
    assert rig.bridge._devices["load"].peripheral_type == 27
    assert command in rig.bridge._by_cmd_topic
    assert command in rig.mqtt.subscriptions
    await rig.mqtt.inject(command, '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("source", ("absent", "other", "duplicate_other", "positive"))
@pytest.mark.parametrize("change", ("native_type", "dimmable", "intensity_scale"))
async def test_rule_d_known_load_authority_needs_positive_report(
    mesh_rig: _MeshRig, source: str, change: str
) -> None:
    rig = mesh_rig
    load = _RawPeripheral()
    load.peripheral_type = 40 if change == "native_type" else 27
    if change == "intensity_scale":
        load.variables["intensity"] = _RawVariable("500")
        load.variables["max_intensity_value"] = _RawVariable("1000")
    rig.peripherals["load"] = load
    await rig.bridge.reconcile()
    before = rig.bridge._devices["load"]
    original = (before.kind, before.peripheral_type, before.is_dimmable, before.max_intensity)
    mirror = copy.deepcopy(rig.peripherals)
    if change == "native_type":
        mirror["load"].peripheral_type = 45
    elif change == "dimmable":
        mirror["load"].variables["intensity"] = _RawVariable("500")
    else:
        mirror["load"].variables["max_intensity_value"] = _RawVariable("100")
    if source == "positive":
        rig.peripherals["load"] = copy.deepcopy(mirror["load"])

    frame = _notification(_RawDevice("ble_mesh", mirror), source, "load")
    if source == "positive":
        frame.modified_peripherals[0].peripheral_type_changed = change == "native_type"
    await rig.deliver(frame)
    command = "brilliant/mesh/load/set"
    assert command in rig.bridge._by_cmd_topic
    assert command in rig.mqtt.subscriptions
    await rig.mqtt.inject(command, '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]
    cached = rig.bridge._devices["load"]
    actual = (cached.kind, cached.peripheral_type, cached.is_dimmable, cached.max_intensity)
    assert (actual != original) == (source == "positive")


@pytest.mark.parametrize("source", ("absent", "other", "duplicate_other"))
async def test_safe_known_load_name_and_value_update_remains_compatible(
    mesh_rig: _MeshRig, source: str
) -> None:
    rig = mesh_rig
    rig.peripherals["load"] = copy.deepcopy(rig.peripherals["blocker"])
    await rig.bridge.reconcile()
    mirror = copy.deepcopy(rig.peripherals)
    mirror["load"].name = "Renamed mesh light"
    mirror["load"].variables["on"].value = "0"
    await rig.notify(_RawDevice("ble_mesh", mirror), source, "load")

    cached = rig.bridge._devices["load"]
    assert cached.name == "Renamed mesh light"
    assert cached.variables["on"].value == "0"
    assert (cached.kind, cached.peripheral_type, cached.is_dimmable) == (
        DeviceKind.LIGHT,
        27,
        False,
    )
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"ON"}')
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("source", ("absent", "other", "duplicate_other"))
async def test_copied_mesh_pid_cannot_borrow_wired_binding_or_native_route(
    monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    mqtt = FakeMqtt()
    bridge = Bridge(adapter, mqtt, "mixed")
    load = _RawPeripheral()
    load.peripheral_type = 27
    await adapter.start()

    async def get_device(device_id: str) -> _RawDevice:
        return _RawDevice(device_id, {"load": load} if device_id == "own-device" else {})

    monkeypatch.setattr(harness.observers[0], "get_device", get_device, raising=False)
    try:
        await bridge.reconcile()
        assert bridge._devices["load"].device_id == "own-device"
        command = "brilliant/mixed/load/set"
        route = bridge._by_cmd_topic[command]
        assert command in mqtt.subscriptions

        await harness.observers[0].handle_notification(
            notification=_notification(_RawDevice("ble_mesh", {"load": load}), source, "load")
        )
        while adapter._push_tasks:
            await asyncio.wait_for(asyncio.gather(*tuple(adapter._push_tasks.values())), timeout=2)
        await mqtt.inject(command, '{"state":"OFF"}')

        assert bridge._by_cmd_topic[command] == route
        assert command in mqtt.subscriptions
        actual = (bridge._devices["load"].device_id, harness.write_starts)
        assert actual == ("own-device", ["own-device"])
    finally:
        await bridge.shutdown_mesh_feedback()
        await bridge.shutdown_wired_feedback()
        await adapter.shutdown()


async def test_standby_observer_skips_delta_fields_until_mesh_scope_is_active(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _StartHarness(monkeypatch)
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    mqtt = FakeMqtt()
    active = False
    bridge = Bridge(
        adapter, mqtt, "mesh", include=lambda device_id: device_id == "ble_mesh" and active
    )
    touched: list[str] = []

    class Field:
        __slots__ = ("name", "_variable", "_deletion_timestamp")

        def __init__(self, name: str) -> None:
            self.name = name
            self._variable = _WireVariable(name, "1")
            self._deletion_timestamp: int | None = None

        @property
        def variable_name(self) -> str:
            touched.append(self.name)
            return self.name

        @property
        def variable(self) -> _WireVariable:
            touched.append(self.name)
            return self._variable

        @property
        def deletion_timestamp(self) -> int | None:
            touched.append(self.name)
            return self._deletion_timestamp

    load = _RawPeripheral()
    load.peripheral_type = 27
    load.variables.update({f"field-{index}": _RawVariable("1") for index in range(29)})
    frame = SimpleNamespace(
        updated_device=_RawDevice("ble_mesh", {"load": load}),
        deleted=False,
        modified_peripherals=[
            SimpleNamespace(
                peripheral_id="load",
                deleted=False,
                modified_variables=[Field(name) for name in load.variables],
                peripheral_type=27,
                peripheral_type_changed=False,
                status=1,
                peripheral_status_changed=False,
                timestamp=102,
                prior_timestamp=101,
            )
        ],
    )
    await adapter.start()
    try:
        await harness.observers[0].handle_notification(notification=frame)
        assert adapter._push_tasks == {}
        assert bridge._devices == {}
        assert touched == []

        active = True

        # Acquisition settles capacity before admitting any positive frame.
        async def get_device(device_id: str) -> _RawDevice:
            result = frame.updated_device if device_id == "ble_mesh" else _RawDevice(device_id, {})
            assert isinstance(result, _RawDevice)
            return result

        monkeypatch.setattr(harness.observers[0], "get_device", get_device, raising=False)
        await bridge.poll_once()
        await harness.observers[0].handle_notification(notification=frame)
        while adapter._push_tasks:
            await asyncio.wait_for(asyncio.gather(*tuple(adapter._push_tasks.values())), timeout=2)
        assert touched
        assert bridge._devices["load"].kind is DeviceKind.LIGHT
    finally:
        await bridge.shutdown_mesh_feedback()
        await adapter.shutdown()


@pytest.mark.parametrize(
    "evidence",
    (
        "update_then_delete",
        "delete_then_update",
        "duplicate_same_field",
        "duplicate_same_deletion",
        "type_conflict",
        "update_for_absent_field",
        "no_type_declaration",
        "matching_type_declaration",
    ),
)
async def test_conflicting_own_pid_report_cannot_reopen_existing_route(
    mesh_rig: _MeshRig, evidence: str
) -> None:
    rig = mesh_rig
    command = "brilliant/mesh/blocker/set"
    route = rig.bridge._by_cmd_topic[command]
    assert command in rig.mqtt.subscriptions
    old_light = copy.deepcopy(rig.peripherals["blocker"])
    sensor = _RawPeripheral("1", "movement_detected")
    sensor.peripheral_type = 5
    rig.peripherals["blocker"] = sensor
    sensor_frame = _notification(rig.raw, "positive", "blocker")
    sensor_frame.modified_peripherals[0].peripheral_type_changed = True
    sensor_frame.modified_peripherals[0].modified_variables = [
        _modified_update("movement_detected")
    ]
    await rig.deliver(sensor_frame)
    assert rig.bridge._devices["blocker"].kind is DeviceKind.BINARY_SENSOR
    await rig.mqtt.inject(command, '{"state":"OFF"}')
    assert rig.harness.write_starts == []

    old_light.name = "Copied display name"
    mirror = _RawDevice("ble_mesh", {"blocker": old_light, "other": copy.deepcopy(old_light)})
    frame = _notification(mirror, "positive", "blocker")
    report = frame.modified_peripherals[0]
    if evidence in ("update_then_delete", "delete_then_update"):
        deletion = _modified_deletion("on")
        if evidence == "update_then_delete":
            report.modified_variables.append(deletion)
        else:
            report.modified_variables.insert(0, deletion)
    elif evidence in ("type_conflict", "matching_type_declaration"):
        report.peripheral_type_changed = True
        report.peripheral_type = 5 if evidence == "type_conflict" else 27
    elif evidence == "update_for_absent_field":
        report.modified_variables = [_modified_update("intensity")]
    elif evidence == "duplicate_same_field":
        report.modified_variables.append(_modified_update("on"))
    elif evidence == "duplicate_same_deletion":
        report.modified_variables = [_modified_deletion("intensity") for _ in range(2)]
    elif evidence == "no_type_declaration":
        report.peripheral_type = None
        report.peripheral_type_changed = None
    frame.modified_peripherals.append(_report("other"))
    valid = evidence in ("no_type_declaration", "matching_type_declaration")
    if valid:
        rig.peripherals["blocker"] = copy.deepcopy(old_light)
    await rig.deliver(frame)
    await rig.mqtt.inject(command, '{"state":"OFF"}')

    assert rig.bridge._by_cmd_topic[command] == route
    assert command in rig.mqtt.subscriptions
    assert rig.bridge._devices["other"].kind is DeviceKind.LIGHT
    assert rig.bridge._devices["blocker"].name == "Copied display name"
    actual = (
        rig.bridge._devices["blocker"].kind,
        rig.bridge._devices["blocker"].peripheral_type,
        rig.harness.write_starts,
    )
    expected = (DeviceKind.LIGHT, 27, ["ble_mesh"]) if valid else (DeviceKind.BINARY_SENSOR, 5, [])
    assert actual == expected
    if not valid:
        assert rig.peripherals["blocker"].peripheral_type == 5


@pytest.mark.parametrize("command", ("ON", "OFF"))
@pytest.mark.parametrize("observation", ("missing", "matching", "contradicting"))
async def test_mesh_pending_feedback_uses_present_target_values(
    mesh_rig: _MeshRig, monkeypatch: pytest.MonkeyPatch, command: str, observation: str
) -> None:
    rig = mesh_rig
    clock = FakeClock()
    monkeypatch.setattr(rig.adapter, "_clock", clock)
    monkeypatch.setattr(rig.bridge, "_clock", clock)
    await rig.mqtt.inject("brilliant/mesh/blocker/set", f'{{"state":"{command}"}}')
    assert rig.harness.write_starts == ["ble_mesh"]
    pending = rig.bridge._mesh.pending_view["blocker"]
    assert pending.last_observed_at is None
    mirror = copy.deepcopy(rig.peripherals)
    wanted = "1" if command == "ON" else "0"
    if observation == "missing":
        del mirror["blocker"].variables["on"]
    else:
        value = wanted if observation == "matching" else ("0" if wanted == "1" else "1")
        mirror["blocker"].variables["on"].value = value
    clock.advance(7)
    await rig.notify(_RawDevice("ble_mesh", mirror), "absent", "blocker")

    assert rig.harness.write_starts == ["ble_mesh"]
    if observation == "contradicting":
        assert "blocker" not in rig.bridge._mesh.pending_view
        assert rig.bridge._mesh.feedback_view["blocker"].status == "contradicted"
    else:
        assert rig.bridge._mesh.feedback_view["blocker"].status == "pending"
        assert rig.bridge._mesh.pending_view["blocker"] is pending
    assert pending.last_observed_at == (7 if observation == "matching" else None)


@pytest.mark.parametrize("command", ("ON", "OFF"))
async def test_missing_target_cannot_refresh_an_old_match_at_confirmation_deadline(
    mesh_rig: _MeshRig, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    rig = mesh_rig
    clock = FakeClock()
    sleeper = FakeSleeper()
    monkeypatch.setattr(rig.adapter, "_clock", clock)
    monkeypatch.setattr(rig.bridge, "_clock", clock)
    monkeypatch.setattr(rig.bridge, "_sleep", sleeper)
    await rig.mqtt.inject("brilliant/mesh/blocker/set", f'{{"state":"{command}"}}')
    assert rig.harness.write_starts == ["ble_mesh"]
    pending = rig.bridge._mesh.pending_view["blocker"]
    mirror = copy.deepcopy(rig.peripherals)
    mirror["blocker"].variables["on"].value = "1" if command == "ON" else "0"
    clock.advance(1)
    await rig.notify(_RawDevice("ble_mesh", mirror), "absent", "blocker")
    assert pending.last_observed_at == 1

    del mirror["blocker"].variables["on"]
    clock.advance(70)
    await rig.notify(_RawDevice("ble_mesh", mirror), "absent", "blocker")
    clock.advance(9)
    await sleeper.release_all()

    assert rig.harness.write_starts == ["ble_mesh"]
    assert pending.last_observed_at == 1
    assert rig.bridge._mesh.feedback_view["blocker"].status == "unconfirmed"


@pytest.mark.parametrize("copied_change", ("none", "missing", "writability"))
async def test_known_copied_mesh_loads_reuse_compatible_immutable_variables(
    mesh_rig: _MeshRig, monkeypatch: pytest.MonkeyPatch, copied_change: str
) -> None:
    rig = mesh_rig
    rig.peripherals.clear()
    for index in range(40):
        peripheral = _RawPeripheral()
        peripheral.peripheral_type = 27
        peripheral.variables.update(
            {f"field-{field}": _RawVariable(str(field)) for field in range(29)}
        )
        rig.peripherals[f"load-{index}"] = peripheral
    await rig.bridge.reconcile()
    mirror = copy.deepcopy(rig.peripherals)
    if copied_change == "missing":
        del mirror["load-1"].variables["field-0"]
    elif copied_change == "writability":
        mirror["load-1"].variables["field-0"].externally_settable = False
    created = 0
    original_init = Variable.__init__

    def counting_init(
        self: Variable,
        name: str,
        value: str,
        externally_settable: bool = False,
        timestamp_ms: int | None = None,
    ) -> None:
        nonlocal created
        created += 1
        original_init(self, name, value, externally_settable, timestamp_ms)

    monkeypatch.setattr(Variable, "__init__", counting_init)
    await rig.notify(_RawDevice("ble_mesh", mirror), "positive", "load-0")

    assert rig.bridge._devices["load-1"].variables["field-0"].externally_settable is True
    expected = {"none": 1200, "missing": 1199, "writability": 1201}
    assert created == expected[copied_change]


@pytest.mark.parametrize("evidence", ("present_deleted", "absent_deleted", "present_updated"))
async def test_deleted_field_report_must_agree_with_frozen_snapshot_membership(
    mesh_rig: _MeshRig, evidence: str
) -> None:
    rig = mesh_rig
    load = _RawPeripheral()
    load.peripheral_type = 27
    if evidence == "absent_deleted":
        load.variables["intensity"] = _RawVariable("500")
    rig.peripherals["load"] = load
    await rig.bridge.reconcile()
    assert rig.bridge._devices["load"].is_dimmable == (evidence == "absent_deleted")
    command = "brilliant/mesh/load/set"
    route = rig.bridge._by_cmd_topic[command]
    assert command in rig.mqtt.subscriptions

    mirror = copy.deepcopy(rig.peripherals)
    if evidence == "absent_deleted":
        del mirror["load"].variables["intensity"]
        del rig.peripherals["load"].variables["intensity"]
    else:
        mirror["load"].variables["intensity"] = _RawVariable("500")
        if evidence == "present_updated":
            rig.peripherals["load"].variables["intensity"] = _RawVariable("500")
    mirror["other"] = copy.deepcopy(rig.peripherals["blocker"])
    frame = _notification(_RawDevice("ble_mesh", mirror), "positive", "load")
    frame.modified_peripherals[0].modified_variables = [
        _modified_update("intensity")
        if evidence == "present_updated"
        else _modified_deletion("intensity")
    ]
    frame.modified_peripherals.append(_report("other"))
    await rig.deliver(frame)
    await rig.mqtt.inject(command, '{"brightness":128}')

    assert rig.bridge._by_cmd_topic[command] == route
    assert command in rig.mqtt.subscriptions
    assert rig.bridge._devices["other"].kind is DeviceKind.LIGHT
    assert "brilliant/mesh/other/set" not in rig.bridge._by_cmd_topic
    assert "brilliant/mesh/other/set" not in rig.mqtt.subscriptions
    actual = (rig.bridge._devices["load"].is_dimmable, rig.harness.write_starts)
    expected = (True, ["ble_mesh"]) if evidence == "present_updated" else (False, [])
    assert actual == expected
    assert (
        rig.peripherals["load"].variables.get("intensity") is None or evidence == "present_updated"
    )


async def test_wire_update_admits_new_mesh_light(mesh_rig: _MeshRig) -> None:
    rig = mesh_rig
    rig.peripherals["new"] = copy.deepcopy(rig.peripherals["blocker"])
    frame = SimpleNamespace(
        updated_device=copy.deepcopy(rig.raw),
        deleted=False,
        modified_peripherals=[_wire_report("new", 27, False, [_modified_update("on", "0")])],
    )
    await rig.deliver(frame)
    command = "brilliant/mesh/new/set"
    assert command not in rig.bridge._by_cmd_topic
    assert command not in rig.mqtt.subscriptions
    assert "new" in rig.bridge._devices
    assert rig.bridge._devices["new"].variables["on"].value == "1"


async def test_wire_sensor_retype_revokes_existing_native_command_eligibility(
    mesh_rig: _MeshRig,
) -> None:
    rig = mesh_rig
    command = "brilliant/mesh/blocker/set"
    route = rig.bridge._by_cmd_topic[command]
    sensor = _RawPeripheral("1", "movement_detected")
    sensor.peripheral_type = 5
    rig.peripherals["blocker"] = sensor
    frame = SimpleNamespace(
        updated_device=copy.deepcopy(rig.raw),
        deleted=False,
        modified_peripherals=[
            _wire_report(
                "blocker",
                5,
                True,
                [_modified_update("movement_detected"), _modified_deletion("on")],
            )
        ],
    )
    await rig.deliver(frame)
    await rig.mqtt.inject(command, '{"state":"OFF"}')
    assert rig.bridge._by_cmd_topic[command] == route
    assert command in rig.mqtt.subscriptions
    actual = (rig.bridge._devices["blocker"].kind, rig.harness.write_starts)
    assert actual == (DeviceKind.BINARY_SENSOR, [])


async def test_wire_deletion_disables_brightness_on_existing_route(mesh_rig: _MeshRig) -> None:
    rig = mesh_rig
    rig.peripherals["blocker"].variables["intensity"] = _RawVariable("500")
    await rig.bridge.reconcile()
    assert rig.bridge._devices["blocker"].is_dimmable
    command = "brilliant/mesh/blocker/set"
    route = rig.bridge._by_cmd_topic[command]
    del rig.peripherals["blocker"].variables["intensity"]
    frame = SimpleNamespace(
        updated_device=copy.deepcopy(rig.raw),
        deleted=False,
        modified_peripherals=[
            _wire_report("blocker", 27, False, [_modified_deletion("intensity")])
        ],
    )
    await rig.deliver(frame)
    await rig.mqtt.inject(command, '{"brightness":128}')
    assert rig.bridge._by_cmd_topic[command] == route
    assert command in rig.mqtt.subscriptions
    actual = (rig.bridge._devices["blocker"].is_dimmable, rig.harness.write_starts)
    assert actual == (False, [])


@pytest.mark.parametrize("change_flag", ("false", "none", "absent"))
@pytest.mark.parametrize("declared", (5, 27))
async def test_wire_current_type_is_checked_without_a_transition(
    mesh_rig: _MeshRig, change_flag: str, declared: int
) -> None:
    rig = mesh_rig
    original_light = copy.deepcopy(rig.peripherals["blocker"])
    old_light = copy.deepcopy(rig.raw)
    sensor = _RawPeripheral("1", "movement_detected")
    sensor.peripheral_type = 5
    rig.peripherals["blocker"] = sensor
    await rig.deliver(
        SimpleNamespace(
            updated_device=copy.deepcopy(rig.raw),
            deleted=False,
            modified_peripherals=[_wire_report("blocker", 5, True, [])],
        )
    )
    command = "brilliant/mesh/blocker/set"
    await rig.mqtt.inject(command, '{"state":"OFF"}')
    assert rig.harness.write_starts == []
    report = _wire_report("blocker", declared, False if change_flag == "false" else None, [])
    if change_flag == "absent":
        del report.peripheral_type_changed
    if declared == 27:
        rig.peripherals["blocker"] = original_light
    await rig.deliver(
        SimpleNamespace(
            updated_device=old_light,
            deleted=False,
            modified_peripherals=[report],
        )
    )
    await rig.mqtt.inject(command, '{"state":"OFF"}')
    expected = (DeviceKind.BINARY_SENSOR, []) if declared == 5 else (DeviceKind.LIGHT, ["ble_mesh"])
    assert (rig.bridge._devices["blocker"].kind, rig.harness.write_starts) == expected


@pytest.mark.parametrize(
    "declaration", ("absent", "null", "changed_without_type", "boolean", "string", "float")
)
async def test_wire_optional_and_unusable_current_type_controls(
    mesh_rig: _MeshRig, declaration: str
) -> None:
    rig = mesh_rig
    original_light = copy.deepcopy(rig.peripherals["blocker"])
    old_light = copy.deepcopy(rig.raw)
    sensor = _RawPeripheral("1", "movement_detected")
    sensor.peripheral_type = 5
    rig.peripherals["blocker"] = sensor
    await rig.bridge.reconcile()
    report = _wire_report("blocker", None, False, [])
    if declaration == "absent":
        del report.peripheral_type
    elif declaration == "changed_without_type":
        report.peripheral_type_changed = True
    elif declaration == "boolean":
        report.peripheral_type = True
    elif declaration == "string":
        report.peripheral_type = "27"
    elif declaration == "float":
        report.peripheral_type = 27.0
    valid = declaration in ("absent", "null")
    if valid:
        rig.peripherals["blocker"] = original_light
    await rig.deliver(
        SimpleNamespace(
            updated_device=old_light,
            deleted=False,
            modified_peripherals=[report],
        )
    )
    await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}')
    expected = (DeviceKind.LIGHT, ["ble_mesh"]) if valid else (DeviceKind.BINARY_SENSOR, [])
    assert (rig.bridge._devices["blocker"].kind, rig.harness.write_starts) == expected


@pytest.mark.parametrize(
    "encoding",
    (
        "update",
        "nullable_update",
        "deletion",
        "zero_timestamp",
        "missing_variable",
        "missing_timestamp",
        "missing_name",
        "null_pair",
        "mixed_markers",
        "timestamp_bool",
        "timestamp_string",
        "timestamp_float",
        "variable_bool",
        "variable_string",
        "variable_integer",
        "missing_variable_name",
        "mismatching_variable_name",
    ),
)
async def test_wire_modified_variable_marker_coherence(mesh_rig: _MeshRig, encoding: str) -> None:
    rig = mesh_rig
    rig.peripherals["new"] = copy.deepcopy(rig.peripherals["blocker"])
    field: object = _modified_update("on", "0")
    if encoding == "nullable_update":
        field = _modified_update("on", None)
    elif encoding in ("deletion", "zero_timestamp", "missing_variable"):
        field = _modified_deletion("removed", 0 if encoding == "zero_timestamp" else 102)
        if encoding == "missing_variable":
            delattr(field, "variable")
    elif encoding == "missing_timestamp":
        delattr(field, "deletion_timestamp")
    elif encoding == "missing_name":
        delattr(field, "variable_name")
    elif encoding == "null_pair":
        field = _ModifiedVariable("removed")
    elif encoding == "mixed_markers":
        field = _ModifiedVariable("on", _WireVariable("on", "0"), 102)
    elif encoding.startswith("timestamp_"):
        bad_timestamp: object = {
            "timestamp_bool": True,
            "timestamp_string": "102",
            "timestamp_float": 102.0,
        }[encoding]
        field = SimpleNamespace(
            variable_name="removed", variable=None, deletion_timestamp=bad_timestamp
        )
    elif encoding.startswith("variable_"):
        bad_variable: object = {
            "variable_bool": True,
            "variable_string": "1",
            "variable_integer": 1,
        }[encoding]
        field = SimpleNamespace(variable_name="on", variable=bad_variable, deletion_timestamp=None)
    elif encoding == "missing_variable_name":
        variable = _WireVariable("on", "0")
        del variable.name
        field = _ModifiedVariable("on", variable)
    elif encoding == "mismatching_variable_name":
        field = _ModifiedVariable("on", _WireVariable("power", "0"))
    report = _wire_report("new", 27, False, [])
    report.modified_variables = [field]
    await rig.deliver(
        SimpleNamespace(
            updated_device=copy.deepcopy(rig.raw),
            deleted=False,
            modified_peripherals=[report],
        )
    )
    valid = encoding in ("update", "nullable_update", "deletion", "zero_timestamp")
    assert ("new" in rig.bridge._devices) == valid
    if valid:
        assert rig.bridge._devices["new"].variables["on"].value == "1"
    assert "brilliant/mesh/new/set" not in rig.bridge._by_cmd_topic
    assert rig.harness.write_starts == []


async def test_wire_nullable_value_is_an_update_even_when_frozen_value_is_null(
    mesh_rig: _MeshRig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = mesh_rig
    rig.peripherals["new"] = copy.deepcopy(rig.peripherals["blocker"])
    monkeypatch.setattr(rig.peripherals["new"].variables["on"], "value", None)
    report = _wire_report("new", 27, False, [_modified_update("on", None)])
    await rig.deliver(
        SimpleNamespace(
            updated_device=copy.deepcopy(rig.raw),
            deleted=False,
            modified_peripherals=[report],
        )
    )
    assert "new" in rig.bridge._devices
    # Admitting a native LIGHT with a null reading does not grant control.
    assert rig.bridge._devices["new"].peripheral_type == 27
    assert rig.bridge._devices["new"].kind is DeviceKind.ALWAYS_ON
    assert "brilliant/mesh/new/set" not in rig.bridge._by_cmd_topic
    assert "on" not in rig.bridge._devices["new"].variables
    assert rig.harness.write_starts == []


async def test_wire_admission_does_not_read_delta_variable_value(mesh_rig: _MeshRig) -> None:
    rig = mesh_rig
    rig.peripherals["new"] = copy.deepcopy(rig.peripherals["blocker"])

    class TrackedVariable:
        __slots__ = ("name", "timestamp", "externally_settable")

        def __init__(self) -> None:
            self.name = "on"
            self.timestamp = 102
            self.externally_settable = True

        @property
        def value(self) -> str | None:
            raise AssertionError("delta value must not be read for admission")

    report = _wire_report("new", 27, False, [])
    report.modified_variables = [
        SimpleNamespace(variable_name="on", variable=TrackedVariable(), deletion_timestamp=None)
    ]
    await rig.deliver(
        SimpleNamespace(
            updated_device=copy.deepcopy(rig.raw),
            deleted=False,
            modified_peripherals=[report],
        )
    )
    assert "new" in rig.bridge._devices
    assert rig.bridge._devices["new"].variables["on"].value == "1"
    assert rig.harness.write_starts == []


async def test_legacy_boolean_modified_variable_does_not_grant_authority(
    mesh_rig: _MeshRig,
) -> None:
    rig = mesh_rig
    mirror = copy.deepcopy(rig.peripherals)
    mirror["new"] = copy.deepcopy(mirror["blocker"])
    report = _wire_report("new", 27, False, [])
    report.modified_variables = [SimpleNamespace(variable_name="on", deletion=False)]
    await rig.deliver(
        SimpleNamespace(
            updated_device=_RawDevice("ble_mesh", mirror),
            deleted=False,
            modified_peripherals=[report],
        )
    )
    assert "new" not in rig.bridge._devices
    assert "brilliant/mesh/new/set" not in rig.bridge._by_cmd_topic
    assert rig.harness.write_starts == []


@pytest.mark.parametrize("conflict", ("type", "membership", "duplicate"))
async def test_wire_inconsistent_pid_keeps_unrelated_positive_pid_eligible(
    mesh_rig: _MeshRig, conflict: str
) -> None:
    rig = mesh_rig
    sensor = _RawPeripheral("1", "movement_detected")
    sensor.peripheral_type = 5
    rig.peripherals["load"] = sensor
    await rig.bridge.reconcile()
    mirror = copy.deepcopy(rig.peripherals)
    mirror["load"] = copy.deepcopy(mirror["blocker"])
    mirror["new"] = copy.deepcopy(mirror["blocker"])
    report = _wire_report("load", 27, False, [_modified_update("on")])
    if conflict == "type":
        report.peripheral_type = 5
        report.modified_variables = []
    elif conflict == "membership":
        report.modified_variables = [_modified_deletion("on")]
    else:
        report.modified_variables.append(_modified_update("on"))
    await rig.deliver(
        SimpleNamespace(
            updated_device=_RawDevice("ble_mesh", mirror),
            deleted=False,
            modified_peripherals=[report, _wire_report("new", 27, False, [_modified_update("on")])],
        )
    )
    assert rig.bridge._devices["load"].kind is DeviceKind.BINARY_SENSOR
    assert "new" in rig.bridge._devices
    assert rig.bridge._devices["new"].kind is DeviceKind.LIGHT
    assert "brilliant/mesh/new/set" not in rig.bridge._by_cmd_topic
