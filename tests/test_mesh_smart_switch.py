"""Native BLE mesh load capabilities and MQTT discovery for #307."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from types import SimpleNamespace

import pytest

from brilliant_mqtt.bus import _snapshot_peripheral, normalize_peripheral
from brilliant_mqtt.commands import VarSet, translate_command
from brilliant_mqtt.mapping import entities_for, payload_fields
from brilliant_mqtt.model import BrilliantDevice, DeviceKind
from brilliant_mqtt.slider_config import encode_slider_config
from tests.test_bridge import MESH_PID, MESH_SET_TOPIC, _mesh_bridge, _mesh_states
from tests.test_bus_normalize import _var

_UID = f"brilliant_mesh_{MESH_PID}"
_PRIMARY_CONFIGS = {
    f"homeassistant/light/{_UID}/config",
    f"homeassistant/switch/{_UID}/config",
    f"homeassistant/sensor/{_UID}_mesh_write_status/config",
}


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


@pytest.mark.parametrize(("original", "replacement"), [(27, 45), (46, 27)])
async def test_mesh_reclassification_replaces_retained_primary(
    original: int, replacement: int
) -> None:
    bus, mqtt, bridge, _, _ = _mesh_bridge([_load(original)])
    old = "light" if original == 27 else "switch"
    new = "switch" if original == 27 else "light"
    old_topic = f"homeassistant/{old}/{_UID}/config"
    new_topic = f"homeassistant/{new}/{_UID}/config"
    try:
        await bridge.reconcile()
        bus.set_devices([_load(replacement)])
        await bridge.poll_once()
        await bridge.reconcile()
        await bridge.reconcile()
        retained = {topic: data for topic, data, keep in mqtt.published if keep}
        assert not retained[old_topic]
        assert json.loads(retained[new_topic])["command_topic"] == MESH_SET_TOPIC
        assert [topic for topic, data, keep in mqtt.published if keep and not data] == [old_topic]
        assert mqtt.subscriptions.count(MESH_SET_TOPIC) == 1
        await mqtt.inject(MESH_SET_TOPIC, '{"state":"ON"}')
        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("on", "1")])]
    finally:
        await bridge.withdraw()


async def test_rebinding_during_tombstone_does_not_publish_obsolete_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bus, mqtt, bridge, _, _ = _mesh_bridge([_load(27)])
    light_topic = f"homeassistant/light/{_UID}/config"
    switch_topic = f"homeassistant/switch/{_UID}/config"
    publish = mqtt.publish

    async def rebind(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == light_topic and not payload:
            await bus.emit_full(_load(27))
        await publish(topic, payload, retain, qos)

    try:
        await bridge.reconcile()
        bus.set_devices([_load(46)])
        monkeypatch.setattr(mqtt, "publish", rebind)
        await bridge.reconcile()
        bus.set_devices([_load(27)])
        await bridge.reconcile()
        retained = {topic: data for topic, data, keep in mqtt.published if keep}
        assert retained[light_topic]
        assert switch_topic not in retained
    finally:
        await bridge.withdraw()


async def test_explicit_unknown_dimming_flag_does_not_advertise_brightness() -> None:
    raw = SimpleNamespace(
        name="Relay",
        peripheral_type=27,
        variables={
            "on": _var("1", True),
            "intensity": _var("500", True),
            "dimmable": _var(None, False),
        },
    )
    for capture in (raw, _snapshot_peripheral(raw)):
        load = normalize_peripheral("ble_mesh", MESH_PID, capture)
        assert not entities_for(load, "mesh")[0].supports_brightness
        assert "brightness" not in payload_fields(load)
        assert not translate_command(load, {"brightness": 12})
        assert translate_command(load, {"state": "OFF"}) == [VarSet("on", "0")]

    bus, mqtt, bridge, _, _ = _mesh_bridge([normalize_peripheral("ble_mesh", MESH_PID, raw)])
    try:
        await bridge.reconcile()
        await bus.emit(_load(27, dimmable="1"))
        await mqtt.inject(MESH_SET_TOPIC, '{"brightness": 128}')
        assert not bus.commands
        await bus.emit_full(_load(27, dimmable="1"))
        await mqtt.inject(MESH_SET_TOPIC, '{"brightness": 128}')
        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("intensity", "502")])]
    finally:
        await bridge.withdraw()


@pytest.mark.parametrize("peripheral_type", [27, 40, 45, 46])
def test_mesh_brightness_requires_a_light_with_writable_intensity(peripheral_type: int) -> None:
    raw = SimpleNamespace(
        name="Switch",
        peripheral_type=peripheral_type,
        variables={
            "on": _var("1", True),
            "intensity": _var("500", peripheral_type != 27),
            "dimmable": _var("1", True),
        },
    )
    load = normalize_peripheral("ble_mesh", MESH_PID, raw)
    assert not entities_for(load, "mesh")[0].supports_brightness
    assert "brightness" not in payload_fields(load)
    assert not translate_command(load, {"brightness": 12})
    assert translate_command(load, {"state": "OFF"}) == [VarSet("on", "0")]


@pytest.mark.parametrize("peripheral_type", [27, 40, 45, 46])
@pytest.mark.parametrize("lost", ["missing", "read_only", "invalid"])
async def test_loss_of_writable_on_blocks_existing_mesh_command(
    peripheral_type: int, lost: str
) -> None:
    bus, mqtt, bridge, _, _ = _mesh_bridge([_load(peripheral_type)])
    try:
        await bridge.reconcile()
        assert MESH_SET_TOPIC in mqtt.subscriptions
        auxiliaries = set(mqtt.subscriptions) - {MESH_SET_TOPIC}
        load = _load(
            peripheral_type,
            on={"missing": None, "read_only": "1", "invalid": "unknown"}[lost],
            writable=lost != "read_only",
            dimmable="1",
        )
        assert len(entities_for(load, "mesh")) == 5
        assert not translate_command(load, {"state": "ON", "brightness": 128})
        await bus.emit(load)
        assert MESH_SET_TOPIC in mqtt.subscriptions
        assert not any(not payload for _, payload, _ in mqtt.published)
        await bus.emit_full(load)
        assert {t for t, p, r in mqtt.published if r and not p} == _PRIMARY_CONFIGS
        assert set(mqtt.subscriptions) == auxiliaries
        assert MESH_SET_TOPIC not in bridge._by_cmd_topic
        await mqtt.inject(MESH_SET_TOPIC, '{"state": "ON", "brightness": 128}')
        assert not bus.commands
        state = json.loads(_mesh_states(mqtt)[-1][1])
        assert "state" not in state
        assert state["mesh_load"]["on"] == lost
    finally:
        await bridge.withdraw()


@pytest.mark.parametrize("first_sight", [True, False])
async def test_mesh_cleanup_without_aux_entities_is_bounded(first_sight: bool) -> None:
    monitor = replace(_load(27, on=None), variables={})
    bus, mqtt, bridge, _, _ = _mesh_bridge([monitor if first_sight else _load(27)])
    try:
        await bridge.reconcile()
        bus.set_devices([monitor])
        await bridge.poll_once()
        await bridge.reconcile()
        assert sorted(t for t, p, r in mqtt.published if r and not p) == sorted(_PRIMARY_CONFIGS)
        assert MESH_SET_TOPIC not in mqtt.subscriptions
        bus.set_devices([_load(27)])
        await bridge.reconcile()
        assert mqtt.subscriptions.count(MESH_SET_TOPIC) == 1
        await mqtt.inject(MESH_SET_TOPIC, '{"state":"ON"}')
        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("on", "1")])]
        mqtt.published.clear()
        bus.set_devices([monitor])
        await bridge.reconcile()
        assert {t for t, p, r in mqtt.published if r and not p} == _PRIMARY_CONFIGS
    finally:
        await bridge.withdraw()


async def test_mesh_cleanup_stops_at_withdrawal(monkeypatch: pytest.MonkeyPatch) -> None:
    monitor = _load(45, writable=False)
    bus, mqtt, bridge, _, _ = _mesh_bridge([_load(45)])
    await bridge.reconcile()
    entered = asyncio.Event()
    publish = mqtt.publish

    async def stall(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if not payload and not entered.is_set():
            entered.set()
            await asyncio.Event().wait()
        await publish(topic, payload, retain, qos)

    monkeypatch.setattr(mqtt, "publish", stall)
    push = asyncio.create_task(bus.emit_full(monitor))
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await bridge.withdraw()
        await push
        assert not any(not payload for _, payload, _ in mqtt.published)
        assert not mqtt.subscriptions
        bus.set_devices([monitor])
        await bridge.reconcile()
        assert {t for t, p, r in mqtt.published if r and not p} == _PRIMARY_CONFIGS
    finally:
        await bridge.withdraw()
        await asyncio.gather(push, return_exceptions=True)


@pytest.mark.parametrize("flag", [False, None, "false", "0", 2])
def test_settable_requires_positive_evidence(flag: object) -> None:
    raw = SimpleNamespace(name="Switch", peripheral_type=46, variables={"on": _var("1", flag)})
    for capture in (raw, _snapshot_peripheral(raw)):
        load = normalize_peripheral("ble_mesh", MESH_PID, capture)
        assert load.kind is DeviceKind.ALWAYS_ON


@pytest.mark.parametrize(
    ("binding", "category"),
    [
        (encode_slider_config("ble_mesh", MESH_PID), "self"),
        (encode_slider_config("ble_mesh", "other"), "mapped_mesh"),
        (encode_slider_config("ble_mesh", "monitor"), "unmapped_mesh"),
        (encode_slider_config("ble_mesh", "absent"), "unseen_mesh"),
        (encode_slider_config("panel-id", "gangbox_peripheral_0"), "external"),
        ("malformed-private-blob", "invalid"),
        ("", "missing"),
    ],
)
async def test_paired_slider_is_diagnostic_only(binding: str, category: str) -> None:
    raw = SimpleNamespace(
        name="Private", peripheral_type=72, variables={"slider_config": _var(binding, True)}
    )
    config = normalize_peripheral("ble_mesh", f"switch_config:{MESH_PID}", raw)
    other = replace(_load(45), peripheral_id="other")
    load = _load(46, on=None, dimmable="0")
    monitor = replace(_load(45, writable=False), peripheral_id="monitor")
    bus, mqtt, bridge, _, _ = _mesh_bridge([load, config, other, monitor])
    try:
        await bridge.reconcile()
        assert MESH_SET_TOPIC not in mqtt.subscriptions
        assert "brilliant/mesh/monitor/set" not in mqtt.subscriptions
        assert all("switch_config:" not in topic for topic, _, _ in mqtt.published)
        state = json.loads(_mesh_states(mqtt)[-1][1])
        assert state["mesh_load"] == {
            "type": 46,
            "on": "missing",
            "dimmable": "0",
            "slider_target": category,
            # "panel-id" is absent from this read and matches no host vocabulary.
            **(
                {"external_target": None, "external_host": "other"}
                if category == "external"
                else {}
            ),
        }
        await mqtt.inject(MESH_SET_TOPIC, '{"state":"ON"}')
        assert not bus.commands
        await mqtt.inject("brilliant/mesh/other/set", '{"state":"ON"}')
        assert bus.commands == [("ble_mesh", "other", [VarSet("on", "1")])]
    finally:
        await bridge.withdraw()


def _external_config(panel: str) -> BrilliantDevice:
    binding = encode_slider_config(panel, "private-gang", double_tap_scene_id="private-scene")
    raw = SimpleNamespace(
        name="Private", peripheral_type=72, variables={"slider_config": _var(binding, True)}
    )
    return normalize_peripheral("ble_mesh", f"switch_config:{MESH_PID}", raw)


@pytest.mark.parametrize(
    ("native_type", "on", "writable", "capability"),
    [
        (46, None, False, "missing"),
        (46, "1", True, "writable"),
        (45, "0", True, "writable"),
        (27, "1", False, "read_only"),
        (40, "private-value", True, "invalid"),
        (999, None, False, "missing"),
    ],
)
async def test_external_target_only_reports_redacted_capability(
    native_type: int, on: str | None, writable: bool, capability: str
) -> None:
    load = _load(46, on=None)
    config = _external_config("private-panel")
    target = replace(
        _load(native_type, device_id="private-panel", on=on, writable=writable),
        peripheral_id="private-gang",
        name="private-name",
    )
    bus, mqtt, bridge, _, _ = _mesh_bridge([load, config, target])
    try:
        await bridge.reconcile()
        state = json.loads(_mesh_states(mqtt)[-1][1])
        assert state["mesh_load"] == {
            "type": 46,
            "on": "missing",
            "dimmable": None,
            "slider_target": "external",
            "external_target": {"type": native_type, "on": capability},
            "external_host": "this_panel",
        }
        assert "state" not in state
        assert all("private-" not in t + p for t, p, _ in mqtt.published)
        assert all(config.variables["slider_config"].value not in p for _, p, _ in mqtt.published)
        assert not any(t in _PRIMARY_CONFIGS and p for t, p, _ in mqtt.published)
        assert MESH_SET_TOPIC not in mqtt.subscriptions
        await mqtt.inject(MESH_SET_TOPIC, '{"state":"ON"}')
        assert not bus.commands
        assert not bus.scoped_reads
    finally:
        await bridge.withdraw()


async def test_external_target_requires_exact_pair_in_current_shared_read() -> None:
    load = _load(46, on=None)
    config = _external_config("private-panel")
    target = replace(_load(45, device_id="private-panel"), peripheral_id="private-gang")
    wrong_panel = replace(target, device_id="other-panel")
    wrong_gang = replace(target, peripheral_id="other-gang")
    bus, mqtt, bridge, _, _ = _mesh_bridge([load, config, wrong_panel, wrong_gang])

    def diagnostic() -> object:
        return json.loads(_mesh_states(mqtt)[-1][1])["mesh_load"]["external_target"]

    try:
        await bridge.reconcile()
        assert diagnostic() is None
        bus.set_devices([target, config, load])
        await bridge.poll_once(await bus.get_all())
        assert diagnostic() == {"type": 45, "on": "writable"}
        # The bridge retains configs across omissions. A second monitor bound
        # to the same target cannot supply this monitor's missing pairing.
        other = replace(load, peripheral_id="second")
        other_config = replace(config, peripheral_id="switch_config:second")
        bus.set_devices([load, target, other, other_config])
        await bridge.poll_once()
        assert diagnostic() is None
        bus.set_devices([load, config, target])
        await bridge.reconcile()
        assert diagnostic() == {"type": 45, "on": "writable"}
        bus.set_devices([load, config])
        await bridge.poll_once()
        assert diagnostic() is None
        assert not bus.scoped_reads
        assert not bus.commands
    finally:
        await bridge.withdraw()


def _external_binding(device_id: str, peripheral_id: str = "private-gang") -> BrilliantDevice:
    binding = encode_slider_config(device_id, peripheral_id)
    raw = SimpleNamespace(
        name="Private", peripheral_type=72, variables={"slider_config": _var(binding, True)}
    )
    return normalize_peripheral("ble_mesh", f"switch_config:{MESH_PID}", raw)


@pytest.mark.parametrize(
    ("target_device", "target_peripheral", "host"),
    [
        # Real panel captures bind sliders to Hue groups on the hue_bridge device.
        ("hue_bridge", "001788FFFE2CA482_group_83", "third_party"),
        ("lifx", "private-bulb", "third_party"),
        ("smartthings", "private-bulb", "third_party"),
        ("tplink", "private-plug", "third_party"),
        ("wemo", "private-plug", "third_party"),
        ("brilliant_virtual_device", "private-group", "brilliant_virtual"),
        ("configuration_virtual_device", "private-group", "brilliant_virtual"),
        ("017ff6070123456789abcdef01234567", "gangbox_peripheral_0", "other_control"),
        ("017FF6070123456789ABCDEF01234567", "gangbox_peripheral_0", "other_control"),
        ("private-unknown-device", "private-gang", "other"),
        ("017ff6070123456789abcdef0123456", "gangbox_peripheral_0", "other"),
    ],
)
async def test_unmatched_external_target_reports_only_host_category(
    target_device: str, target_peripheral: str, host: str
) -> None:
    load = _load(46, on=None)
    config = _external_binding(target_device, target_peripheral)
    # The leader's own panel is in the read, but owns no exact target.
    own = replace(_load(46, device_id="private-panel"), peripheral_id="gangbox_peripheral_0")
    bus, mqtt, bridge, _, _ = _mesh_bridge([load, config, own])
    try:
        await bridge.reconcile()
        state = json.loads(_mesh_states(mqtt)[-1][1])
        assert state["mesh_load"] == {
            "type": 46,
            "on": "missing",
            "dimmable": None,
            "slider_target": "external",
            "external_target": None,
            "external_host": host,
        }
        published = "".join(t + p for t, p, _ in mqtt.published)
        assert target_device not in published
        assert target_device.lower() not in published.lower()
        assert target_peripheral not in published
        assert "private-" not in published
        assert MESH_SET_TOPIC not in mqtt.subscriptions
        await mqtt.inject(MESH_SET_TOPIC, '{"state":"ON"}')
        assert not bus.commands
        assert not bus.scoped_reads
    finally:
        await bridge.withdraw()


async def test_target_on_leader_panel_reports_this_panel_with_or_without_match() -> None:
    load = _load(46, on=None)
    config = _external_binding("private-panel", "private-gang")
    target = replace(_load(46, device_id="private-panel", on=None), peripheral_id="private-gang")
    sibling = replace(target, peripheral_id="private-sibling")
    bus, mqtt, bridge, _, _ = _mesh_bridge([load, config, sibling])

    def diagnostic() -> dict[str, object]:
        value = json.loads(_mesh_states(mqtt)[-1][1])["mesh_load"]
        assert isinstance(value, dict)
        return {k: value[k] for k in ("external_target", "external_host")}

    try:
        await bridge.reconcile()
        # The leader's panel was read, but its exact peripheral was absent.
        assert diagnostic() == {"external_target": None, "external_host": "this_panel"}
        bus.set_devices([load, config, target])
        await bridge.poll_once(await bus.get_all())
        assert diagnostic() == {
            "external_target": {"type": 46, "on": "missing"},
            "external_host": "this_panel",
        }
        # The panel drops out of a later read: the host is classified by shape.
        bus.set_devices([load, config])
        await bridge.poll_once()
        assert diagnostic() == {"external_target": None, "external_host": "other"}
        assert not bus.scoped_reads
        assert not bus.commands
    finally:
        await bridge.withdraw()


async def test_external_host_requires_this_monitors_own_pairing() -> None:
    load = _load(46, on=None)
    config = _external_binding("hue_bridge", "private-group")
    bus, mqtt, bridge, _, _ = _mesh_bridge([load, config])

    def host() -> object:
        return json.loads(_mesh_states(mqtt)[-1][1])["mesh_load"].get("external_host")

    try:
        await bridge.reconcile()
        assert host() == "third_party"
        # The retained config is omitted from this read: no fresh classification.
        other = replace(load, peripheral_id="second")
        other_config = replace(config, peripheral_id="switch_config:second")
        bus.set_devices([load, other, other_config])
        await bridge.poll_once()
        assert host() is None
        bus.set_devices([load, config])
        await bridge.reconcile()
        assert host() == "third_party"
    finally:
        await bridge.withdraw()
