"""Native BLE mesh load capabilities and MQTT discovery for #307."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from brilliant_mqtt.bus import normalize_peripheral
from brilliant_mqtt.commands import VarSet, translate_command
from brilliant_mqtt.mapping import entities_for, payload_fields
from brilliant_mqtt.model import BrilliantDevice, DeviceKind
from tests.test_bridge import MESH_PID, MESH_SET_TOPIC, _mesh_bridge, _mesh_states
from tests.test_bus_normalize import _var


def _load(
    peripheral_type: int,
    *,
    device_id: str = "ble_mesh",
    on: str | None = "0",
    writable: bool = True,
    dimmable: str | None = None,
) -> BrilliantDevice:
    variables = {
        "movement_detected": _var("0", False),
        "motion_score": _var("27", False),
        "enable_motion_score": _var("1", True),
        "motion_low_threshold": _var("20", True),
        "motion_high_threshold": _var("70", True),
    }
    if on is not None:
        variables["on"] = _var(on, writable)
    if dimmable is not None:
        variables.update(dimmable=_var(dimmable, True), intensity=_var("1000", True))
    raw = SimpleNamespace(name="Switch", peripheral_type=peripheral_type, variables=variables)
    return normalize_peripheral(device_id, MESH_PID, raw)


@pytest.mark.parametrize("peripheral_type", [45, 46])
async def test_mesh_writable_on_round_trip(peripheral_type: int) -> None:
    # Type 46 with writable on is a synthetic capability test, not a field capture.
    load = _load(peripheral_type)
    assert load.peripheral_type == peripheral_type
    bus, mqtt, bridge, _, _ = _mesh_bridge([load])
    try:
        await bridge.reconcile()
        configs = {t: json.loads(p) for t, p, r in mqtt.published if r and t.endswith("/config")}
        uid = f"brilliant_mesh_{MESH_PID}"
        assert len(configs) == 7
        assert f"homeassistant/binary_sensor/{uid}_movement_detected/config" in configs
        switch = configs[f"homeassistant/switch/{uid}/config"]
        assert switch["command_topic"] == MESH_SET_TOPIC
        assert MESH_SET_TOPIC in mqtt.subscriptions
        assert json.loads(_mesh_states(mqtt)[-1][1])["state"] == "OFF"

        await bus.emit(_load(peripheral_type, on="1"))
        assert json.loads(_mesh_states(mqtt)[-1][1])["state"] == "ON"
        await mqtt.inject(MESH_SET_TOPIC, switch["payload_off"])
        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("on", "0")])]
        pending = json.loads(_mesh_states(mqtt)[-1][1])
        assert pending["state"] is None
        assert pending["mesh_requested"] == {"on": "0"}
    finally:
        await bridge.withdraw()


@pytest.mark.parametrize(
    "load",
    [
        _load(46, on=None),
        _load(46, writable=False),
        _load(46, on="unknown"),
        _load(46, device_id="panel"),
    ],
)
def test_always_on_without_mesh_control_evidence_stays_aux_only(load: BrilliantDevice) -> None:
    assert load.kind is DeviceKind.ALWAYS_ON
    assert len(entities_for(load, "mesh")) == 5
    assert "state" not in payload_fields(load)
    assert not translate_command(load, {"state": "ON"})


@pytest.mark.parametrize("peripheral_type", [72, 999])
def test_config_and_unknown_types_never_gain_control(peripheral_type: int) -> None:
    load = _load(peripheral_type)
    assert not entities_for(load, "mesh")
    assert not translate_command(load, {"state": "ON"})


@pytest.mark.parametrize("peripheral_type", [27, 45, 46])
def test_mesh_relay_with_intensity_has_no_brightness(peripheral_type: int) -> None:
    # Brilliant's get_ble_mesh_switch_light_peripheral has dimmable=0 and intensity.
    load = _load(peripheral_type, dimmable="0")
    primary = entities_for(load, "mesh")[0]
    assert primary.component == ("light" if peripheral_type == 27 else "switch")
    assert not primary.supports_brightness
    assert "brightness" not in payload_fields(load)
    assert translate_command(load, {"state": "ON", "brightness": 5}) == [VarSet("on", "1")]


async def test_copied_mesh_entry_cannot_enable_brightness() -> None:
    bus, mqtt, bridge, _, _ = _mesh_bridge([_load(27, dimmable="0")])
    try:
        await bridge.reconcile()
        await bus.emit(_load(27, dimmable="1", on="1"))
        await mqtt.inject(MESH_SET_TOPIC, '{"brightness": 128}')
        assert not bus.commands
        await bus.emit_full(_load(27, dimmable="1", on="1"))
        await mqtt.inject(MESH_SET_TOPIC, '{"brightness": 128}')
        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("intensity", "502")])]
    finally:
        await bridge.withdraw()


async def test_loss_of_writable_on_blocks_existing_mesh_command() -> None:
    bus, mqtt, bridge, _, _ = _mesh_bridge([_load(46)])
    try:
        await bridge.reconcile()
        assert MESH_SET_TOPIC in mqtt.subscriptions
        await bus.emit_full(_load(46, writable=False))
        await mqtt.inject(MESH_SET_TOPIC, '{"state": "ON"}')
        assert not bus.commands
        assert "state" not in json.loads(_mesh_states(mqtt)[-1][1])
    finally:
        await bridge.withdraw()
