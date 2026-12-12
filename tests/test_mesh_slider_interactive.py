"""Interactive mesh slider mode changes across refusal and healthy delivery."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from brilliant_mqtt.virtual_sliders import (
    VirtualSliderController,
    VirtualSliderSpec,
    encode_slider_config,
)
from tests.fakes import _RawPeripheral
from tests.test_mesh_boundary_review import _install_config
from tests.test_mesh_capacity_removal import _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig
from tests.test_mesh_retirement_review import _delete_device
from tests.test_virtual_sliders import FakeVirtualPeripheralHost

_PID = "switch_config:abc"
_COMMAND = "brilliant/panel/virtual_slider/mesh_slider/set_mode"
_STATE = "brilliant/panel/virtual_slider_mesh_slider/state"


@pytest.fixture
async def slider(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> AsyncIterator[tuple[VirtualSliderController, _RawPeripheral]]:
    rig = capacity_rig
    config = await _install_config(rig)
    observer = rig.harness.observers[0]
    write = observer.request_set_variables_in_peripheral

    async def reflect(peripheral_id: str, values: dict[str, str], *, device_id: str) -> str:
        result = await write(peripheral_id, values, device_id=device_id)
        assert isinstance(result, str)
        if peripheral_id == _PID:
            config.variables["slider_config"].value = values["slider_config"]
        return result

    async def read(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
        return config if (device_id, peripheral_id) == ("ble_mesh", _PID) else None

    monkeypatch.setattr(observer, "request_set_variables_in_peripheral", reflect)
    monkeypatch.setattr(observer, "get_peripheral", read, raising=False)
    spec = VirtualSliderSpec.for_ble_switch("mesh_slider", "Mesh slider", "abc")
    controller = VirtualSliderController(
        rig.adapter,
        rig.mqtt,
        "panel",
        "own-device",
        [spec],
        host_factory=lambda spec, cb: FakeVirtualPeripheralHost(spec, cb),
        state_path=tmp_path / "state.json",
        mesh_native_ready=rig.bridge.mesh_native_ready,
    )
    try:
        await controller.start()
        state = controller.state_for("mesh_slider")
        assert state.binding_ready and state.mode.value == "virtual_dimmer"
        assert rig.harness.write_starts == ["ble_mesh"]
        yield controller, config
    finally:
        rig.harness.write_release.set()
        await controller.shutdown()


def _assert_published(rig: _Rig, offset: int, mode: str) -> None:
    states = [
        json.loads(payload)
        for topic, payload, retained in rig.mqtt.published[offset:]
        if retained and topic == _STATE
    ]
    assert states and states[-1]["mode"] == mode
    assert states[-1]["binding_ready"] is True


async def test_refused_mode_preserves_readiness_until_fresh_request(
    capacity_rig: _Rig, slider: tuple[VirtualSliderController, _RawPeripheral]
) -> None:
    rig = capacity_rig
    controller, config = slider
    state = controller.state_for("mesh_slider")
    original = config.variables["slider_config"].value
    offset = len(rig.mqtt.published)
    async with rig.adapter._write_locks["ble_mesh"]:
        command = asyncio.create_task(controller.on_mqtt_command(_COMMAND, "passthrough"))
        await _until(
            lambda: any(a.peripheral_id == _PID for a in rig.adapter._write_admissions.values())
        )
        await _delete_device(rig)
        await rig.drain()
    await command
    await rig.bridge.reconcile()
    await controller.reconcile_mesh_bindings()
    assert state.mode.value == "virtual_dimmer" and rig.harness.write_starts == ["ble_mesh"]
    assert state.binding_ready
    assert not state.mesh_deferred
    assert config.variables["slider_config"].value == original
    _assert_published(rig, offset, "virtual_dimmer")
    await controller.reconcile_mesh_bindings()
    assert rig.harness.write_starts == ["ble_mesh"]
    offset = len(rig.mqtt.published)
    await controller.on_mqtt_command(_COMMAND, "passthrough")
    assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]
    assert controller.state_for("mesh_slider").mode.value == "passthrough"
    assert state.binding_ready
    assert config.variables["slider_config"].value == encode_slider_config("ble_mesh", "abc")
    _assert_published(rig, offset, "passthrough")


async def test_healthy_read_preserves_successful_interactive_mode_verification(
    capacity_rig: _Rig, slider: tuple[VirtualSliderController, _RawPeripheral]
) -> None:
    rig = capacity_rig
    controller, config = slider
    state = controller.state_for("mesh_slider")
    offset = len(rig.mqtt.published)
    rig.harness.write_release.clear()
    command = asyncio.create_task(controller.on_mqtt_command(_COMMAND, "passthrough"))
    try:
        await _until(lambda: rig.harness.writes_in_flight == 1)
        devices = await rig.adapter.get_all()
        assert rig.bridge._mesh_can_write(_PID)
    finally:
        rig.harness.write_release.set()
        await command
    await rig.bridge.poll_once(devices)
    await controller.reconcile_mesh_bindings()
    assert config.variables["slider_config"].value == encode_slider_config("ble_mesh", "abc")
    assert state.mode.value == "passthrough" and state.binding_ready
    assert not state.mesh_deferred
    _assert_published(rig, offset, "passthrough")
    await controller.reconcile_mesh_bindings()
    assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]
