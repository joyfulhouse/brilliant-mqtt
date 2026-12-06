"""Native virtual-slider compatibility with aggregate mesh admission."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.mapping import _discovery_object_id
from brilliant_mqtt.virtual_sliders import (
    VirtualSliderController,
    VirtualSliderSpec,
    encode_slider_config,
)
from brilliant_mqtt.write_admission import WriteCancelled
from tests.fakes import _RawDevice, _RawPeripheral, _RawVariable
from tests.test_mesh_capacity_removal import _load, _observe_internal_cancel, _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig
from tests.test_mesh_retirement_review import _delete_device
from tests.test_virtual_sliders import FakeVirtualPeripheralHost


@pytest.mark.parametrize("gate", ("waiting", "resident"))
@pytest.mark.parametrize("revocation", ("read", "whole_device"))
async def test_infrastructure_unissued_revocation_preserves_issued_completion(
    capacity_rig: _Rig, gate: str, revocation: str
) -> None:
    rig = capacity_rig
    pid = "switch_config:abc"
    config = _load()
    config.peripheral_type = 20
    config.variables = {"slider_config": _RawVariable(encode_slider_config("ble_mesh", "abc"))}
    assert rig.raw.peripherals is not None
    rig.raw.peripherals[pid] = config
    await rig.bridge.reconcile()
    rig.harness.write_release.clear()
    issued = asyncio.create_task(
        rig.adapter.set_variables("ble_mesh", "blocker", [VarSet("on", "0")])
    )
    await _until(lambda: rig.harness.writes_in_flight == 1)
    lock = rig.adapter._write_locks["ble_mesh"]
    if gate == "resident":
        rig.harness.write_release.set()
        assert await issued == repr("ok")
        await lock.acquire()

    async def write_config() -> None:
        await rig.adapter.set_variables(
            "ble_mesh", pid, [VarSet("slider_config", encode_slider_config("own-device", "v"))]
        )

    pending = asyncio.create_task(_observe_internal_cancel(write_config()))
    try:
        await _until(
            lambda: (
                pending.done()
                or any(a.peripheral_id == pid for a in rig.adapter._write_admissions.values())
            )
        )
        assert not pending.done(), "settled infrastructure was refused before queuing"
        starts = list(rig.harness.write_starts)
        if revocation == "read":
            devices = await rig.adapter.get_all()
        else:
            await _delete_device(rig)
            devices = []
        if gate == "waiting":
            assert not issued.done()
        else:
            lock.release()
        rig.harness.write_release.set()
        assert await asyncio.wait_for(issued, 2) == repr("ok")
        result = await asyncio.wait_for(pending, 2)
        if revocation == "read":
            assert result is None
            assert rig.harness.write_starts == starts + ["ble_mesh"]
        else:
            assert isinstance(result, WriteCancelled)
            assert rig.harness.write_starts == starts
        if revocation == "read":
            await rig.bridge.poll_once(devices)
            await rig.adapter.set_variables(
                "ble_mesh", pid, [VarSet("slider_config", encode_slider_config("own-device", "v"))]
            )
            assert rig.harness.write_starts == starts + ["ble_mesh", "ble_mesh"]
    finally:
        if gate == "resident" and lock.locked():
            lock.release()
        rig.harness.write_release.set()
        await asyncio.gather(issued, pending, return_exceptions=True)


async def test_controller_contains_expected_internal_revocation_without_cancelling_caller(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rig = capacity_rig
    pid = "switch_config:abc"
    config = _load()
    config.peripheral_type = 20
    config.variables = {"slider_config": _RawVariable(encode_slider_config("ble_mesh", "abc"))}
    assert rig.raw.peripherals is not None
    rig.raw.peripherals[pid] = config
    await rig.bridge.reconcile()
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.harness.observers[0].get_device

    async def read(device_id: str) -> _RawDevice:
        entered.set()
        await release.wait()
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
        return config if (device_id, peripheral_id) == ("ble_mesh", pid) else None

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", peripheral, raising=False)
    pending = asyncio.create_task(rig.adapter.get_all())
    spec = VirtualSliderSpec.for_ble_switch("mesh_slider", "Mesh Slider", "abc")
    ctrl = VirtualSliderController(
        rig.adapter,
        rig.mqtt,
        "panel",
        "own-device",
        [spec],
        host_factory=lambda hosted_spec, callback: FakeVirtualPeripheralHost(hosted_spec, callback),
        state_path=tmp_path / "slider-state.json",
    )
    cancelled: WriteCancelled | None = None
    try:
        await asyncio.wait_for(entered.wait(), 2)
        try:
            await ctrl.start()
        except WriteCancelled as error:
            cancelled = error
        assert cancelled is None, "expected admission refusal cancelled the controller/session"
        assert not ctrl.state_for("mesh_slider").binding_ready
        assert rig.harness.write_starts == []
    finally:
        release.set()
        await asyncio.wait_for(pending, 2)
        await ctrl.shutdown()


@pytest.mark.parametrize("schedule", ("already_leading_start", "leadership_acquired"))
async def test_actual_controller_binds_settled_nonentity_infrastructure(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    schedule: str,
) -> None:
    rig = capacity_rig
    pid = "switch_config:abc"
    original_value = encode_slider_config("ble_mesh", "abc")
    config = _load()
    config.peripheral_type = 20
    config.variables = {"slider_config": _RawVariable(original_value)}
    assert rig.raw.peripherals is not None
    rig.raw.peripherals[pid] = config
    await rig.bridge.reconcile()
    _assert_no_infrastructure_entities(rig, pid)

    observer = rig.harness.observers[0]
    native_write = observer.request_set_variables_in_peripheral

    async def get_peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
        return config if (device_id, peripheral_id) == ("ble_mesh", pid) else None

    async def reflect_native_write(
        peripheral_id: str, values: dict[str, str], *, device_id: str
    ) -> str:
        result = await native_write(peripheral_id, values, device_id=device_id)
        assert isinstance(result, str)
        if (device_id, peripheral_id) == ("ble_mesh", pid):
            for name, value in values.items():
                config.variables[name] = _RawVariable(value)
        return result

    monkeypatch.setattr(observer, "get_peripheral", get_peripheral, raising=False)
    monkeypatch.setattr(observer, "request_set_variables_in_peripheral", reflect_native_write)
    leading = schedule == "already_leading_start"
    spec = VirtualSliderSpec.for_ble_switch("mesh_slider", "Mesh Slider", "abc")
    ctrl = VirtualSliderController(
        bus=rig.adapter,
        mqtt=rig.mqtt,
        panel="panel",
        own_device_id="own-device",
        specs=[spec],
        host_factory=lambda hosted_spec, callback: FakeVirtualPeripheralHost(hosted_spec, callback),
        state_path=tmp_path / "slider-state.json",
        is_mesh_leader=lambda: leading,
    )
    cancelled: WriteCancelled | None = None
    try:
        try:
            await ctrl.start()
            if schedule == "leadership_acquired":
                assert rig.harness.write_starts == []
                assert not ctrl.state_for("mesh_slider").binding_ready
                leading = True
                # Match __main__ acquisition order: reconcile, then slider hook.
                await rig.bridge.reconcile()
                await ctrl.on_mesh_leadership_acquired()
        except WriteCancelled as error:
            cancelled = error
        assert cancelled is None, "settled nonentity slider_config write was revoked"
        assert ctrl.state_for("mesh_slider").binding_ready
        assert ctrl.state_for("mesh_slider").original_slider_config == original_value
        assert rig.harness.write_starts == ["ble_mesh"]
        assert config.variables["slider_config"].value == spec.virtual_slider_config_b64(
            "own-device"
        )
        _assert_no_infrastructure_entities(rig, pid)
    finally:
        await ctrl.shutdown()


async def test_actual_controller_standby_does_not_write_mesh_infrastructure(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rig = capacity_rig
    pid = "switch_config:abc"
    config = _load()
    config.peripheral_type = 20
    original = encode_slider_config("ble_mesh", "abc")
    config.variables = {"slider_config": _RawVariable(original)}
    assert rig.raw.peripherals is not None
    rig.raw.peripherals[pid] = config
    await rig.bridge.reconcile()
    await rig.bridge.withdraw()
    monkeypatch.setattr(rig.bridge, "_include", lambda device_id: False)
    reads: list[tuple[str, str]] = []

    async def get_peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
        reads.append((device_id, peripheral_id))
        return config if (device_id, peripheral_id) == ("ble_mesh", pid) else None

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", get_peripheral, raising=False)
    spec = VirtualSliderSpec.for_ble_switch("mesh_slider", "Mesh Slider", "abc")
    ctrl = VirtualSliderController(
        bus=rig.adapter,
        mqtt=rig.mqtt,
        panel="panel",
        own_device_id="own-device",
        specs=[spec],
        host_factory=lambda hosted_spec, callback: FakeVirtualPeripheralHost(hosted_spec, callback),
        state_path=tmp_path / "slider-state.json",
        is_mesh_leader=lambda: False,
    )
    try:
        await ctrl.start()
        assert rig.harness.write_starts == []
        assert not ctrl.state_for("mesh_slider").binding_ready
        assert ctrl.state_for("mesh_slider").original_slider_config is None
        # An acquisition hook cannot override the live leadership predicate.
        await ctrl.on_mesh_leadership_acquired()
        assert rig.harness.write_starts == []
        assert not ctrl.state_for("mesh_slider").binding_ready
        assert ("ble_mesh", pid) not in reads
        assert config.variables["slider_config"].value == original
        _assert_no_infrastructure_entities(rig, pid)
        assert all(owner != pid for owner, _ in rig.bridge._by_cmd_topic.values())
    finally:
        await ctrl.shutdown()


def _assert_no_infrastructure_entities(rig: _Rig, pid: str) -> None:
    uid = _discovery_object_id("mesh", pid)
    assert not any(topic.endswith("/config") and uid in topic for topic, _, _ in rig.mqtt.published)
    assert not any(owner == pid for owner, _ in rig.bridge._by_cmd_topic.values())
    assert not any(topic.startswith(f"brilliant/mesh/{pid}/") for topic in rig.mqtt.subscriptions)
