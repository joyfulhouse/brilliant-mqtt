"""Tests for the Bridge orchestrator (Milestone 6).

Written before the implementation (TDD). All tests are async using
pytest-asyncio in auto mode (plain async def test_* works).

Fixtures mirror the real office panel:
  - dimmer  : LIGHT, dimmable, off at 600/1000
  - motion  : BINARY_SENSOR with lux
  - always_on: UNKNOWN kind (should produce no entities)
"""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path

import pytest

from brilliant_mqtt import __version__
from brilliant_mqtt.bridge import Bridge, _CommandSupersession, _state_payload
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.mapping import payload_fields
from brilliant_mqtt.model import BrilliantDevice, DeviceKind, Variable
from brilliant_mqtt.protocols import CommandSubscribeError
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from brilliant_mqtt.write_admission import (
    AdmissionTicket,
    CommandAdmission,
    TicketAdoptionError,
    WriteCancelled,
    WriteClass,
    command_admission,
)
from tests.fakes import FakeBus, FakeClock, FakeMqtt, FakeSleeper

PANEL = "office"

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def dimmer() -> BrilliantDevice:
    """Dimmable LIGHT, currently off, intensity 600/1000."""
    return BrilliantDevice(
        device_id="device_001",
        peripheral_id="gangbox_peripheral_0",
        name="Lights",
        kind=DeviceKind.LIGHT,
        variables={
            "on": Variable("on", "0"),
            "intensity": Variable("intensity", "600"),
            "max_intensity_value": Variable("max_intensity_value", "1000"),
        },
    )


@pytest.fixture()
def motion() -> BrilliantDevice:
    """BINARY_SENSOR with lux."""
    return BrilliantDevice(
        device_id="device_002",
        peripheral_id="faceplate_peripheral",
        name="Motion",
        kind=DeviceKind.BINARY_SENSOR,
        variables={
            "movement_detected": Variable("movement_detected", "0"),
            "lux": Variable("lux", "12.5"),
        },
    )


@pytest.fixture()
def always_on() -> BrilliantDevice:
    """UNKNOWN kind — should never produce any MQTT output."""
    return BrilliantDevice(
        device_id="device_003",
        peripheral_id="gangbox_peripheral_1",
        name="Always On",
        kind=DeviceKind.UNKNOWN,
        variables={},
    )


@pytest.fixture()
def switch_device() -> BrilliantDevice:
    """Non-dimmable SWITCH, currently off."""
    return BrilliantDevice(
        device_id="device_004",
        peripheral_id="switch_peripheral_0",
        name="Fan",
        kind=DeviceKind.SWITCH,
        variables={
            "on": Variable("on", "0"),
        },
    )


@pytest.fixture()
def non_dimmable_light() -> BrilliantDevice:
    """LIGHT without intensity variable — not dimmable."""
    return BrilliantDevice(
        device_id="device_005",
        peripheral_id="gangbox_peripheral_2",
        name="Ceiling",
        kind=DeviceKind.LIGHT,
        variables={
            "on": Variable("on", "0"),
        },
    )


# ---------------------------------------------------------------------------
# _state_payload unit tests
# ---------------------------------------------------------------------------


class TestStatePayload:
    def test_light_off(self, dimmer: BrilliantDevice) -> None:
        payload = json.loads(_state_payload(dimmer))
        assert payload == {"state": "OFF", "brightness": 153}

    def test_light_on_full(self, dimmer: BrilliantDevice) -> None:
        dimmer.variables = {
            **dimmer.variables,
            "on": Variable("on", "1"),
            "intensity": Variable("intensity", "1000"),
        }
        payload = json.loads(_state_payload(dimmer))
        assert payload == {"state": "ON", "brightness": 255}

    def test_light_brightness_calculation(self, dimmer: BrilliantDevice) -> None:
        # round(600/1000*255) == 153
        payload = json.loads(_state_payload(dimmer))
        assert payload["brightness"] == 153

    def test_non_dimmable_light_no_brightness(self, non_dimmable_light: BrilliantDevice) -> None:
        payload = json.loads(_state_payload(non_dimmable_light))
        assert "brightness" not in payload
        assert payload["state"] == "OFF"

    def test_binary_sensor_motion_false(self, motion: BrilliantDevice) -> None:
        payload = json.loads(_state_payload(motion))
        assert payload["motion"] is False
        assert payload["lux"] == 12.5

    def test_binary_sensor_no_lux(self) -> None:
        device = BrilliantDevice(
            device_id="d",
            peripheral_id="p",
            name="Motion Only",
            kind=DeviceKind.BINARY_SENSOR,
            variables={"movement_detected": Variable("movement_detected", "1")},
        )
        payload = json.loads(_state_payload(device))
        assert payload == {"motion": True}
        assert "lux" not in payload

    def test_binary_sensor_motion_none_collapses_to_false(self) -> None:
        device = BrilliantDevice(
            device_id="d",
            peripheral_id="p",
            name="Sensor",
            kind=DeviceKind.BINARY_SENSOR,
            variables={},
        )
        payload = json.loads(_state_payload(device))
        assert payload["motion"] is False

    def test_switch_off(self, switch_device: BrilliantDevice) -> None:
        payload = json.loads(_state_payload(switch_device))
        assert payload == {"state": "OFF"}

    def test_switch_on(self, switch_device: BrilliantDevice) -> None:
        switch_device.variables = {"on": Variable("on", "1")}
        payload = json.loads(_state_payload(switch_device))
        assert payload == {"state": "ON"}


# ---------------------------------------------------------------------------
# Bridge.reconcile
# ---------------------------------------------------------------------------


class TestReconcile:
    async def test_panel_retained_publishes_are_claimed_before_the_target(
        self,
        tmp_path: Path,
        dimmer: BrilliantDevice,
    ) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        ledger = RetainedTopicLedger(PANEL, tmp_path / "owned-topics.json")
        await ledger.async_load()
        bridge = Bridge(bus, mqtt, PANEL, owned_topics=ledger)

        await bridge.reconcile()

        for index, (topic, _, retain) in enumerate(mqtt.published):
            if not retain or topic == ledger.ownership_topic:
                continue
            assert index > 0
            assert mqtt.published[index - 1][0] == ledger.ownership_topic
            assert mqtt.published_qos[index - 1] == 1
            assert mqtt.published_qos[index] == 0
            assert topic in ledger.topics

    async def test_availability_published_retained(
        self, dimmer: BrilliantDevice, motion: BrilliantDevice, always_on: BrilliantDevice
    ) -> None:
        bus = FakeBus([dimmer, motion, always_on])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        avail = [p for p in mqtt.published if p[0] == f"brilliant/{PANEL}/availability"]
        assert len(avail) == 1
        assert avail[0] == (f"brilliant/{PANEL}/availability", "online", True)

    async def test_light_config_published_retained(
        self, dimmer: BrilliantDevice, always_on: BrilliantDevice
    ) -> None:
        bus = FakeBus([dimmer, always_on])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        config_topics = [
            p[0] for p in mqtt.published if p[0].startswith("homeassistant/") and p[2] is True
        ]
        # Dimmer → one config topic
        assert any("gangbox_peripheral_0" in t for t in config_topics)

    async def test_light_state_retained_correct_payload(
        self, dimmer: BrilliantDevice, always_on: BrilliantDevice
    ) -> None:
        bus = FakeBus([dimmer, always_on])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        state_topic = f"brilliant/{PANEL}/gangbox_peripheral_0/state"
        state_publishes = [p for p in mqtt.published if p[0] == state_topic]
        assert len(state_publishes) == 1
        payload = json.loads(state_publishes[0][1])
        assert payload == {"state": "OFF", "brightness": 153}
        assert state_publishes[0][2] is True  # retained

    async def test_motion_two_configs_one_state(self, motion: BrilliantDevice) -> None:
        bus = FakeBus([motion])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        # binary_sensor config + sensor (lux) config → two config topics
        config_topics = [p[0] for p in mqtt.published if p[0].startswith("homeassistant/")]
        assert len(config_topics) == 2

        # But exactly ONE state publish for faceplate_peripheral
        state_topic = f"brilliant/{PANEL}/faceplate_peripheral/state"
        state_publishes = [p for p in mqtt.published if p[0] == state_topic]
        assert len(state_publishes) == 1

        payload = json.loads(state_publishes[0][1])
        assert payload == {"lux": 12.5, "motion": False}

    async def test_unknown_device_no_topics(self, always_on: BrilliantDevice) -> None:
        bus = FakeBus([always_on])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        # Only the availability topic should be published
        assert all("gangbox_peripheral_1" not in p[0] for p in mqtt.published)

    async def test_only_light_subscribed_not_sensor(
        self, dimmer: BrilliantDevice, motion: BrilliantDevice
    ) -> None:
        bus = FakeBus([dimmer, motion])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        assert mqtt.subscriptions == [f"brilliant/{PANEL}/gangbox_peripheral_0/set"]

    async def test_reconcile_idempotent(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        # Calling twice must not raise
        await bridge.reconcile()
        await bridge.reconcile()


# ---------------------------------------------------------------------------
# Bridge._on_change
# ---------------------------------------------------------------------------


class TestOnChange:
    async def test_on_change_updates_state(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        # Clear published record to only track subsequent publishes
        mqtt.published.clear()

        updated = BrilliantDevice(
            device_id=dimmer.device_id,
            peripheral_id=dimmer.peripheral_id,
            name=dimmer.name,
            kind=dimmer.kind,
            variables={
                "on": Variable("on", "1"),
                "intensity": Variable("intensity", "1000"),
                "max_intensity_value": Variable("max_intensity_value", "1000"),
            },
        )
        await bus.emit(updated)

        state_topic = f"brilliant/{PANEL}/gangbox_peripheral_0/state"
        state_publishes = [p for p in mqtt.published if p[0] == state_topic]
        assert len(state_publishes) == 1
        payload = json.loads(state_publishes[0][1])
        assert payload == {"state": "ON", "brightness": 255}
        assert state_publishes[0][2] is True

    async def test_on_change_unknown_device_publishes_nothing(
        self, always_on: BrilliantDevice
    ) -> None:
        bus = FakeBus([])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        mqtt.published.clear()
        await bus.emit(always_on)
        assert mqtt.published == []


# ---------------------------------------------------------------------------
# Bridge._on_command
# ---------------------------------------------------------------------------


class TestOnCommand:
    async def test_command_on_with_brightness(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        cmd_topic = f"brilliant/{PANEL}/gangbox_peripheral_0/set"
        await mqtt.inject(cmd_topic, json.dumps({"state": "ON", "brightness": 255}))

        assert bus.commands == [
            ("device_001", "gangbox_peripheral_0", [VarSet("on", "1"), VarSet("intensity", "1000")])
        ]

    async def test_command_switch_off(self, switch_device: BrilliantDevice) -> None:
        bus = FakeBus([switch_device])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        cmd_topic = f"brilliant/{PANEL}/switch_peripheral_0/set"
        await mqtt.inject(cmd_topic, json.dumps({"state": "OFF"}))

        assert bus.commands == [("device_004", "switch_peripheral_0", [VarSet("on", "0")])]

    async def test_command_uses_current_snapshot(self, dimmer: BrilliantDevice) -> None:
        """After an on_change, commands still translate against the stored (updated) device."""
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        # Emit an update — dimmable stays True, but on=True now
        updated = BrilliantDevice(
            device_id=dimmer.device_id,
            peripheral_id=dimmer.peripheral_id,
            name=dimmer.name,
            kind=dimmer.kind,
            variables={
                "on": Variable("on", "1"),
                "intensity": Variable("intensity", "1000"),
                "max_intensity_value": Variable("max_intensity_value", "1000"),
            },
        )
        await bus.emit(updated)
        bus.commands.clear()

        cmd_topic = f"brilliant/{PANEL}/gangbox_peripheral_0/set"
        await mqtt.inject(cmd_topic, json.dumps({"state": "ON", "brightness": 128}))

        # Device is still dimmable — VarSet("intensity", ...) should be present
        assert len(bus.commands) == 1
        device_id, pid, sets = bus.commands[0]
        assert device_id == "device_001"
        assert pid == "gangbox_peripheral_0"
        intensity_sets = [s for s in sets if s.name == "intensity"]
        assert len(intensity_sets) == 1

    async def test_malformed_json_ignored(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        cmd_topic = f"brilliant/{PANEL}/gangbox_peripheral_0/set"
        await mqtt.inject(cmd_topic, "not json")

        assert bus.commands == []

    async def test_non_dict_json_ignored(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        cmd_topic = f"brilliant/{PANEL}/gangbox_peripheral_0/set"
        await mqtt.inject(cmd_topic, json.dumps([1, 2, 3]))

        assert bus.commands == []

    async def test_unknown_topic_ignored(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject("brilliant/office/unknown_peripheral/set", json.dumps({"state": "ON"}))

        assert bus.commands == []


# ===========================================================================
# M10 — extended entities (aux commands, sw_version, extra state topics)
# ===========================================================================
#
# Fixtures mirror REAL pilot-panel data (poc-findings §6 + live probe).


@pytest.fixture()
def hardware() -> BrilliantDevice:
    return BrilliantDevice(
        device_id="device_hw",
        peripheral_id="hardware_peripheral",
        name="Hardware",
        kind=DeviceKind.HARDWARE,
        peripheral_type=22,
        variables={
            "muted": Variable("muted", "0"),
            "screen_on": Variable("screen_on", "1"),
            "screen_brightness": Variable("screen_brightness", "7"),
            "output_volume": Variable("output_volume", "100"),
            "alert_volume": Variable("alert_volume", "100"),
            "cpu_temperature": Variable("cpu_temperature", "61"),
            "camera_on": Variable("camera_on", "0"),
            "privacy_toggle": Variable("privacy_toggle", "0"),
            "current_release_tag": Variable("current_release_tag", "v26.05.20.2"),
        },
    )


@pytest.fixture()
def ui_device() -> BrilliantDevice:
    return BrilliantDevice(
        device_id="device_ui",
        peripheral_id="ui_peripheral",
        name="UI",
        kind=DeviceKind.UI,
        peripheral_type=12,
        variables={
            "active": Variable("active", "0"),
            "child_lock_enabled": Variable("child_lock_enabled", "0"),
            "enable_night_mode": Variable("enable_night_mode", "0"),
            "request_identify": Variable("request_identify", "0"),
        },
    )


@pytest.fixture()
def wifi_device() -> BrilliantDevice:
    return BrilliantDevice(
        device_id="device_wifi",
        peripheral_id="wifi_peripheral",
        name="WiFi",
        kind=DeviceKind.WIFI,
        peripheral_type=29,
        variables={
            "association_status": Variable("association_status", "1"),
            "connectivity_ping_successful": Variable("connectivity_ping_successful", "1"),
            "ntp_synced": Variable("ntp_synced", "1"),
        },
    )


@pytest.fixture()
def always_on_powered() -> BrilliantDevice:
    return BrilliantDevice(
        device_id="device_ao",
        peripheral_id="gangbox_peripheral_1",
        name="Backyard Lamps",
        kind=DeviceKind.ALWAYS_ON,
        peripheral_type=46,
        variables={
            "power": Variable("power", "52"),
            "temperature": Variable("temperature", "43.60"),
            "is_safe": Variable("is_safe", "1"),
        },
    )


class TestM10StatePayloadDelegation:
    def test_always_on_payload(self, always_on_powered: BrilliantDevice) -> None:
        payload = json.loads(_state_payload(always_on_powered))
        assert payload == {"power": 5.2, "temperature": 43.6, "fault": False}

    def test_hardware_payload(self, hardware: BrilliantDevice) -> None:
        payload = json.loads(_state_payload(hardware))
        assert payload["screen_brightness"] == 7
        assert payload["muted"] is False
        assert payload["camera_on"] is False


class TestM10ReconcileStateTopics:
    async def test_always_on_state_published(self, always_on_powered: BrilliantDevice) -> None:
        bus = FakeBus([always_on_powered])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        topic = f"brilliant/{PANEL}/gangbox_peripheral_1/state"
        states = [p for p in mqtt.published if p[0] == topic]
        assert len(states) == 1
        assert json.loads(states[0][1]) == {"power": 5.2, "temperature": 43.6, "fault": False}

    async def test_hardware_ui_wifi_state_published(
        self,
        hardware: BrilliantDevice,
        ui_device: BrilliantDevice,
        wifi_device: BrilliantDevice,
    ) -> None:
        bus = FakeBus([hardware, ui_device, wifi_device])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        for pid in ("hardware_peripheral", "ui_peripheral", "wifi_peripheral"):
            topic = f"brilliant/{PANEL}/{pid}/state"
            states = [p for p in mqtt.published if p[0] == topic]
            assert len(states) == 1, f"expected one state publish for {pid}"


class TestM10SwVersionThreading:
    async def test_sw_version_in_all_configs(
        self, dimmer: BrilliantDevice, hardware: BrilliantDevice
    ) -> None:
        bus = FakeBus([dimmer, hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        configs = [p for p in mqtt.published if p[0].startswith("homeassistant/")]
        assert configs  # sanity
        for _topic, payload, _retain in configs:
            data = json.loads(payload)
            assert data["device"]["sw_version"] == "v26.05.20.2"

    async def test_no_sw_version_without_hardware(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        configs = [p for p in mqtt.published if p[0].startswith("homeassistant/")]
        for _topic, payload, _retain in configs:
            data = json.loads(payload)
            assert "sw_version" not in data["device"]


class TestM10AuxSubscriptions:
    async def test_aux_command_topics_subscribed(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        # muted (switch), screen_brightness/output_volume/alert_volume (number)
        # are commandable; camera_on/privacy_toggle/cpu_temperature are not.
        assert f"brilliant/{PANEL}/hardware_peripheral/set_muted" in mqtt.subscriptions
        assert f"brilliant/{PANEL}/hardware_peripheral/set_screen_brightness" in mqtt.subscriptions
        assert f"brilliant/{PANEL}/hardware_peripheral/set_output_volume" in mqtt.subscriptions
        # Diagnostic-only entities are NOT subscribed.
        subs = mqtt.subscriptions
        assert f"brilliant/{PANEL}/hardware_peripheral/set_camera_on" not in subs
        assert f"brilliant/{PANEL}/hardware_peripheral/set_cpu_temperature" not in subs

    async def test_button_topic_subscribed(self, ui_device: BrilliantDevice) -> None:
        bus = FakeBus([ui_device])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        assert f"brilliant/{PANEL}/ui_peripheral/set_request_identify" in mqtt.subscriptions
        # active is a binary_sensor (read-only) — no command topic.
        assert f"brilliant/{PANEL}/ui_peripheral/set_active" not in mqtt.subscriptions

    async def test_primary_topic_still_subscribed_with_aux(self, dimmer: BrilliantDevice) -> None:
        """A LIGHT with monitoring vars still subscribes its primary JSON topic."""
        dimmer.variables = {
            **dimmer.variables,
            "power": Variable("power", "0"),
            "is_safe": Variable("is_safe", "1"),
        }
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        assert f"brilliant/{PANEL}/gangbox_peripheral_0/set" in mqtt.subscriptions
        # is_safe is a binary_sensor → no aux command topic.
        assert f"brilliant/{PANEL}/gangbox_peripheral_0/set_is_safe" not in mqtt.subscriptions


class TestM10AuxCommands:
    async def test_switch_on_injects_one(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_muted", "ON")
        assert bus.commands == [("device_hw", "hardware_peripheral", [VarSet("muted", "1")])]

    async def test_switch_off_injects_zero(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_screen_on", "OFF")
        assert bus.commands == [("device_hw", "hardware_peripheral", [VarSet("screen_on", "0")])]

    async def test_number_inject(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_screen_brightness", "5")
        assert bus.commands == [
            ("device_hw", "hardware_peripheral", [VarSet("screen_brightness", "5")])
        ]

    async def test_number_clamped(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        # screen_brightness max is 15 → 150 clamps to 15.
        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_screen_brightness", "150")
        assert bus.commands == [
            ("device_hw", "hardware_peripheral", [VarSet("screen_brightness", "15")])
        ]

    async def test_number_upper_range(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_screen_brightness", "15")
        assert bus.commands == [
            ("device_hw", "hardware_peripheral", [VarSet("screen_brightness", "15")])
        ]

    async def test_button_inject(self, ui_device: BrilliantDevice) -> None:
        bus = FakeBus([ui_device])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{PANEL}/ui_peripheral/set_request_identify", "PRESS")
        assert bus.commands == [("device_ui", "ui_peripheral", [VarSet("request_identify", "1")])]

    async def test_garbage_aux_payload_ignored(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_screen_brightness", "abc")
        assert bus.commands == []

    async def test_aux_and_primary_coexist(self, dimmer: BrilliantDevice) -> None:
        """A LIGHT's primary JSON command and a faceplate aux command both route."""
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(
            f"brilliant/{PANEL}/gangbox_peripheral_0/set",
            json.dumps({"state": "ON", "brightness": 255}),
        )
        assert bus.commands == [
            ("device_001", "gangbox_peripheral_0", [VarSet("on", "1"), VarSet("intensity", "1000")])
        ]


class TestOptimisticEcho:
    """After a successful bus write, the bridge republishes state immediately.

    Pilot finding: the bus never pushed a notification for a successful muted=1
    write, leaving HA stale until the periodic resync.

    Scope (issues #46/#47): this echo covers WIRED primaries and every aux
    write. Mesh (ble_mesh) primaries never echo — they get observation-
    confirmed writes instead (see TestMeshConfirmedWrites).
    """

    async def test_aux_write_echoes_state(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_muted", "ON")

        topic = f"brilliant/{PANEL}/hardware_peripheral/state"
        states = [p for p in mqtt.published if p[0] == topic]
        assert len(states) == 1
        payload = json.loads(states[0][1])
        assert payload["muted"] is True  # commanded value, not the stale "0"
        assert payload["screen_brightness"] == 7  # other fields preserved
        assert states[0][2] is True  # retained

    async def test_aux_number_write_echoes_state(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_screen_brightness", "5")

        topic = f"brilliant/{PANEL}/hardware_peripheral/state"
        states = [p for p in mqtt.published if p[0] == topic]
        assert len(states) == 1
        assert json.loads(states[0][1])["screen_brightness"] == 5

    async def test_primary_write_echoes_state(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        await mqtt.inject(
            f"brilliant/{PANEL}/gangbox_peripheral_0/set",
            json.dumps({"state": "ON", "brightness": 255}),
        )

        topic = f"brilliant/{PANEL}/gangbox_peripheral_0/state"
        states = [p for p in mqtt.published if p[0] == topic]
        assert len(states) == 1
        payload = json.loads(states[0][1])
        assert payload["state"] == "ON"
        assert payload["brightness"] == 255
        assert payload["wired_write_status"] == "provisional"
        assert payload["wired_requested"] == {"intensity": "1000", "on": "1"}
        assert isinstance(payload["wired_write_deadline"], float)
        assert states[0][2] is True

    async def test_failed_aux_translate_no_publish(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_screen_brightness", "abc")

        assert mqtt.published == []

    async def test_failed_primary_translate_no_publish(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        await mqtt.inject(f"brilliant/{PANEL}/gangbox_peripheral_0/set", "not json")
        await mqtt.inject(f"brilliant/{PANEL}/gangbox_peripheral_0/set", json.dumps({}))

        assert mqtt.published == []

    async def test_echo_updates_stored_snapshot_not_shared_dict(
        self, hardware: BrilliantDevice
    ) -> None:
        """The echo builds a new variables dict; the original device is untouched."""
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_muted", "ON")

        # The fixture object handed to reconcile keeps its original value...
        assert hardware.variables["muted"].value == "0"
        # ...while a follow-up command sees (and re-echoes) the updated snapshot.
        mqtt.published.clear()
        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_screen_on", "OFF")
        payload = json.loads(mqtt.published[-1][1])
        assert payload["muted"] is True
        assert payload["screen_on"] is False


# ---------------------------------------------------------------------------
# Bridge.poll_once + state payload de-duplication
# ---------------------------------------------------------------------------


def _dimmer_on(dimmer: BrilliantDevice) -> BrilliantDevice:
    """A copy of the *dimmer* fixture turned fully on (payload differs from off)."""
    return BrilliantDevice(
        device_id=dimmer.device_id,
        peripheral_id=dimmer.peripheral_id,
        name=dimmer.name,
        kind=dimmer.kind,
        variables={
            "on": Variable("on", "1"),
            "intensity": Variable("intensity", "1000"),
            "max_intensity_value": Variable("max_intensity_value", "1000"),
        },
    )


class TestRealtimePolling:
    """poll_once() publishes only changed payloads; all paths share the diff cache.

    Root cause (pilot, 2026-06-12): the observer's notification stream can die
    silently, freezing both pushes AND the get_all mirror until the processor
    reconnects. The hot poll bounds staleness at the poll cadence; diffing the
    payload keeps the fast cadence silent on MQTT while nothing changes.
    """

    async def test_poll_unchanged_publishes_nothing(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        await bridge.poll_once()
        assert mqtt.published == []

    async def test_poll_unchanged_projects_once_without_serializing(
        self,
        dimmer: BrilliantDevice,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()
        projections = 0
        serializations = 0
        real_payload_fields = payload_fields
        real_dumps = json.dumps

        def counted_payload_fields(device: BrilliantDevice) -> dict[str, object]:
            nonlocal projections
            projections += 1
            return real_payload_fields(device)

        def counted_dumps(value: object, *, sort_keys: bool = False) -> str:
            nonlocal serializations
            serializations += 1
            return real_dumps(value, sort_keys=sort_keys)

        monkeypatch.setattr("brilliant_mqtt.bridge.payload_fields", counted_payload_fields)
        monkeypatch.setattr(json, "dumps", counted_dumps)

        await bridge.poll_once()

        assert projections == 1
        assert serializations == 0
        assert mqtt.published == []

    async def test_poll_changed_variable_publishes_once(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        bus.set_devices([_dimmer_on(dimmer)])
        await bridge.poll_once()

        topic = f"brilliant/{PANEL}/gangbox_peripheral_0/state"
        states = [p for p in mqtt.published if p[0] == topic]
        assert len(states) == 1
        assert json.loads(states[0][1]) == {"state": "ON", "brightness": 255}
        assert states[0][2] is True

        # The same data polled again must not republish.
        mqtt.published.clear()
        await bridge.poll_once()
        assert mqtt.published == []

    async def test_poll_changed_serializes_once_with_identical_wire_payload(
        self,
        dimmer: BrilliantDevice,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()
        serializations = 0
        real_dumps = json.dumps

        def counted_dumps(value: object, *, sort_keys: bool = False) -> str:
            nonlocal serializations
            serializations += 1
            return real_dumps(value, sort_keys=sort_keys)

        monkeypatch.setattr(json, "dumps", counted_dumps)
        bus.set_devices([_dimmer_on(dimmer)])

        await bridge.poll_once()

        topic = f"brilliant/{PANEL}/gangbox_peripheral_0/state"
        assert mqtt.published == [
            (topic, '{"brightness": 255, "state": "ON"}', True),
        ]
        assert serializations == 1

    async def test_poll_updates_snapshot_for_commands(self, dimmer: BrilliantDevice) -> None:
        """Commands translate against the freshest polled snapshot."""
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        bus.set_devices([_dimmer_on(dimmer)])
        await bridge.poll_once()
        bus.commands.clear()

        await mqtt.inject(
            f"brilliant/{PANEL}/gangbox_peripheral_0/set",
            json.dumps({"state": "ON", "brightness": 128}),
        )
        assert len(bus.commands) == 1
        _, _, sets = bus.commands[0]
        assert VarSet("intensity", "502") in sets

    async def test_poll_skips_entityless_devices(self, always_on: BrilliantDevice) -> None:
        bus = FakeBus([])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        bus.set_devices([always_on])
        await bridge.poll_once()
        assert mqtt.published == []

    async def test_poll_new_peripheral_state_without_discovery(
        self, dimmer: BrilliantDevice, motion: BrilliantDevice
    ) -> None:
        """A peripheral first seen by the poll gets state only; discovery waits
        for the next reconcile (mirrors _on_change behaviour)."""
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        bus.set_devices([dimmer, motion])
        await bridge.poll_once()

        topics = [p[0] for p in mqtt.published]
        assert f"brilliant/{PANEL}/faceplate_peripheral/state" in topics
        assert not any(t.startswith("homeassistant/") for t in topics)

    async def test_push_then_poll_dedupes(self, dimmer: BrilliantDevice) -> None:
        """A push followed by a poll of the same data publishes exactly once."""
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        updated = _dimmer_on(dimmer)
        await bus.emit(updated)
        bus.set_devices([updated])
        await bridge.poll_once()

        topic = f"brilliant/{PANEL}/gangbox_peripheral_0/state"
        assert len([p for p in mqtt.published if p[0] == topic]) == 1

    async def test_identical_push_suppressed(self, dimmer: BrilliantDevice) -> None:
        """A push carrying a payload identical to the last publish is dropped."""
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        same = BrilliantDevice(
            device_id=dimmer.device_id,
            peripheral_id=dimmer.peripheral_id,
            name=dimmer.name,
            kind=dimmer.kind,
            variables=dict(dimmer.variables),
        )
        await bus.emit(same)
        assert mqtt.published == []

    async def test_repeat_echo_suppressed(self, hardware: BrilliantDevice) -> None:
        """Re-commanding the already-echoed value writes the bus but skips MQTT."""
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_muted", "ON")
        mqtt.published.clear()
        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_muted", "ON")

        assert len(bus.commands) == 2
        assert mqtt.published == []

    async def test_reconcile_republishes_unchanged(self, dimmer: BrilliantDevice) -> None:
        """reconcile stays level-triggered: it force-publishes even when unchanged."""
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        mqtt.published.clear()

        await bridge.reconcile()
        topic = f"brilliant/{PANEL}/gangbox_peripheral_0/state"
        assert len([p for p in mqtt.published if p[0] == topic]) == 1


# ===========================================================================
# M11 Step 1 — routed writes: every bus write carries the OWNING device id
# ===========================================================================
#
# Mesh peripherals live on the virtual "ble_mesh" bus device, so the bridge
# can no longer assume every write targets the panel's own CONTROL device:
# the snapshot's device_id travels with each set_variables call.


class TestM11RoutedWrites:
    async def test_primary_command_routes_with_device_id(self, dimmer: BrilliantDevice) -> None:
        bus = FakeBus([dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        cmd_topic = f"brilliant/{PANEL}/gangbox_peripheral_0/set"
        await mqtt.inject(cmd_topic, json.dumps({"state": "ON"}))

        assert bus.commands == [("device_001", "gangbox_peripheral_0", [VarSet("on", "1")])]

    async def test_aux_command_routes_with_device_id(self, hardware: BrilliantDevice) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_muted", "ON")

        assert bus.commands == [("device_hw", "hardware_peripheral", [VarSet("muted", "1")])]

    async def test_aux_command_without_snapshot_is_dropped(self, hardware: BrilliantDevice) -> None:
        """An aux route whose snapshot is gone cannot be routed — no bus write."""
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        # Simulate the defensive case: the topic route exists but the device
        # snapshot does not, so the owning bus device is unknown.
        del bridge._devices["hardware_peripheral"]

        await mqtt.inject(f"brilliant/{PANEL}/hardware_peripheral/set_muted", "ON")

        assert bus.commands == []


# ===========================================================================
# M11 Step 2 — include-filter, withdraw(), mesh publisher end-to-end
# ===========================================================================
#
# Step 3 runs TWO Bridge instances on ONE shared bus in one process (the panel
# bridge excludes ble_mesh; the mesh bridge selects only it, panel slug
# "mesh"). The bus fan-out delivers every device to both, so each bridge must
# filter to its own scope.

MESH_PID = "018691f1749b000701c4e689967b8e62"
MESH_PANEL = "mesh"


def _is_mesh(device_id: str) -> bool:
    return device_id == "ble_mesh"


def _is_panel(device_id: str) -> bool:
    return device_id != "ble_mesh"


@pytest.fixture()
def mesh_dimmer() -> BrilliantDevice:
    """Mesh dimmer on the virtual ble_mesh device (live-verified shape).

    No max_intensity_value (the model falls back to 1000); power is the "-1"
    sentinel — no reading until the load is calibrated.
    """
    return BrilliantDevice(
        device_id="ble_mesh",
        peripheral_id=MESH_PID,
        name="Office Desk Lights",
        kind=DeviceKind.LIGHT,
        peripheral_type=27,
        variables={
            "on": Variable("on", "0"),
            "intensity": Variable("intensity", "600", externally_settable=True),
            "dimmable": Variable("dimmable", "1"),
            "display_name": Variable("display_name", "Office Desk Lights"),
            "power": Variable("power", "-1"),
        },
    )


class TestM11IncludeFilter:
    async def test_reconcile_filters_to_mesh_devices(
        self, dimmer: BrilliantDevice, mesh_dimmer: BrilliantDevice
    ) -> None:
        bus = FakeBus([dimmer, mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        # The mesh dimmer IS bridged...
        assert any(MESH_PID in p[0] for p in mqtt.published)
        # ...while the panel dimmer produced no discovery/state/subscription...
        assert all("gangbox_peripheral_0" not in p[0] for p in mqtt.published)
        assert all("gangbox_peripheral_0" not in t for t in mqtt.subscriptions)
        # ...no snapshot...
        assert "gangbox_peripheral_0" not in bridge._devices
        # ...and no command routing under this bridge's namespace.
        await mqtt.inject(
            f"brilliant/{MESH_PANEL}/gangbox_peripheral_0/set", json.dumps({"state": "ON"})
        )
        assert bus.commands == []

    async def test_reconcile_filters_to_panel_devices(
        self, dimmer: BrilliantDevice, mesh_dimmer: BrilliantDevice
    ) -> None:
        """The mirror image: the panel bridge excludes the mesh device."""
        bus = FakeBus([dimmer, mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL, include=_is_panel)
        await bridge.reconcile()

        assert all(MESH_PID not in p[0] for p in mqtt.published)
        assert MESH_PID not in bridge._devices
        assert any("gangbox_peripheral_0" in p[0] for p in mqtt.published)

    async def test_poll_once_respects_filter(
        self, dimmer: BrilliantDevice, mesh_dimmer: BrilliantDevice
    ) -> None:
        bus = FakeBus([mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()
        mqtt.published.clear()

        # The shared bus now also reports the panel dimmer, turned ON so its
        # payload WOULD publish were it not filtered out.
        bus.set_devices([mesh_dimmer, _dimmer_on(dimmer)])
        await bridge.poll_once()

        assert all("gangbox_peripheral_0" not in p[0] for p in mqtt.published)
        assert "gangbox_peripheral_0" not in bridge._devices

    async def test_on_change_filtered_device_not_published_not_stored(
        self, dimmer: BrilliantDevice, mesh_dimmer: BrilliantDevice
    ) -> None:
        bus = FakeBus([mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()
        mqtt.published.clear()

        await bus.emit(_dimmer_on(dimmer))

        assert mqtt.published == []
        assert "gangbox_peripheral_0" not in bridge._devices

    async def test_sw_version_not_taken_from_filtered_hardware(
        self, hardware: BrilliantDevice, mesh_dimmer: BrilliantDevice
    ) -> None:
        """ble_mesh has no HARDWARE peripheral: the panel's firmware tag must
        not leak into the mesh device blocks through the shared get_all."""
        bus = FakeBus([hardware, mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        configs = [p for p in mqtt.published if p[0].startswith("homeassistant/")]
        assert configs
        for _topic, payload, _retain in configs:
            assert "sw_version" not in json.loads(payload)["device"]


class _FailingUnsubscribeMqtt(FakeMqtt):
    """FakeMqtt whose unsubscribe raises for one topic (broker hiccup)."""

    def __init__(self, fail_topic: str) -> None:
        super().__init__()
        self._fail_topic = fail_topic

    async def unsubscribe(self, topic: str) -> None:
        if topic == self._fail_topic:
            raise RuntimeError("unsubscribe rejected")
        await super().unsubscribe(topic)


class TestM11Withdraw:
    async def test_withdraw_unsubscribes_exactly_subscribed_topics(
        self, hardware: BrilliantDevice
    ) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        subscribed = list(mqtt.subscriptions)
        assert subscribed  # sanity: hardware has commandable aux entities

        await bridge.withdraw()

        assert sorted(mqtt.unsubscriptions) == sorted(subscribed)
        assert mqtt.subscriptions == []  # net state: nothing still subscribed

    async def test_withdraw_clears_command_routing(self, mesh_dimmer: BrilliantDevice) -> None:
        bus = FakeBus([mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        await bridge.withdraw()
        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set", json.dumps({"state": "ON"}))

        assert bus.commands == []

    async def test_reconcile_after_withdraw_rebuilds_fresh(
        self, mesh_dimmer: BrilliantDevice
    ) -> None:
        bus = FakeBus([mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()
        await bridge.withdraw()
        mqtt.published.clear()

        await bridge.reconcile()

        # Unchanged data is force-republished (the diff cache was forgotten).
        state = f"brilliant/{MESH_PANEL}/{MESH_PID}/state"
        assert len([p for p in mqtt.published if p[0] == state]) == 1
        assert f"brilliant/{MESH_PANEL}/{MESH_PID}/set" in mqtt.subscriptions
        # Commands route again, to the owning ble_mesh bus device.
        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set", json.dumps({"state": "ON"}))
        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("on", "1")])]

    async def test_withdraw_before_any_reconcile_is_noop(self) -> None:
        bus = FakeBus([])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL)

        await bridge.withdraw()

        assert mqtt.unsubscriptions == []
        assert mqtt.published == []

    async def test_withdraw_survives_unsubscribe_failure(self, hardware: BrilliantDevice) -> None:
        """One broken unsubscribe must not leave the step-down half-done."""
        fail_topic = f"brilliant/{PANEL}/hardware_peripheral/set_muted"
        bus = FakeBus([hardware])
        mqtt = _FailingUnsubscribeMqtt(fail_topic)
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        n_topics = len(mqtt.subscriptions)

        await bridge.withdraw()  # must not raise

        # Every OTHER topic was still unsubscribed...
        assert len(mqtt.unsubscriptions) == n_topics - 1
        assert fail_topic not in mqtt.unsubscriptions
        # ...and the routing cache is gone regardless: no bus write routes.
        await mqtt.inject(fail_topic, "ON")
        assert bus.commands == []


class TestM11MeshEndToEnd:
    """The full mesh publisher shape: pseudo-panel "mesh" through the EXISTING
    topic/unique_id builders, so entities are publisher-agnostic."""

    async def test_mesh_discovery_config_shape(self, mesh_dimmer: BrilliantDevice) -> None:
        bus = FakeBus([mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        assert ("brilliant/mesh/availability", "online", True) in mqtt.published

        config_topic = f"homeassistant/light/brilliant_mesh_{MESH_PID}/config"
        configs = [p for p in mqtt.published if p[0] == config_topic]
        assert len(configs) == 1
        data = json.loads(configs[0][1])
        assert data["availability"][0]["topic"] == "brilliant/mesh/availability"
        assert data["device"]["name"] == mesh_dimmer.name
        assert data["device"]["identifiers"] == [f"brilliant_mesh_{MESH_PID}"]
        assert data["device"]["model"] == "BLE Mesh"
        assert data["state_topic"] == f"brilliant/mesh/{MESH_PID}/state"
        assert data["command_topic"] == f"brilliant/mesh/{MESH_PID}/set"
        # ble_mesh has no HARDWARE peripheral → no firmware tag on the block.
        assert "sw_version" not in data["device"]

    async def test_mesh_sentinel_power_publishes_no_power_config(
        self, mesh_dimmer: BrilliantDevice
    ) -> None:
        bus = FakeBus([mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        power_config = f"homeassistant/sensor/brilliant_mesh_{MESH_PID}_power/config"
        assert all(p[0] != power_config for p in mqtt.published)
        # The light and its write-status diagnostic are the only discovery configs.
        configs = [p for p in mqtt.published if p[0].startswith("homeassistant/")]
        assert len(configs) == 2

    async def test_mesh_state_payload(self, mesh_dimmer: BrilliantDevice) -> None:
        bus = FakeBus([mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        topic = f"brilliant/mesh/{MESH_PID}/state"
        states = [p for p in mqtt.published if p[0] == topic]
        assert len(states) == 1
        # brightness scales against the 1000 fallback; power is gated out.
        assert json.loads(states[0][1]) == _mesh_feedback_payload("OFF")
        assert states[0][2] is True

    async def test_mesh_command_routes_to_ble_mesh_device(
        self, mesh_dimmer: BrilliantDevice
    ) -> None:
        bus = FakeBus([mesh_dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        await mqtt.inject(
            f"brilliant/mesh/{MESH_PID}/set",
            json.dumps({"state": "ON", "brightness": 255}),
        )

        assert bus.commands == [
            ("ble_mesh", MESH_PID, [VarSet("on", "1"), VarSet("intensity", "1000")])
        ]


# ---------------------------------------------------------------------------
# Bridge meta topic (agent_version + panel_firmware), Milestone 12
# ---------------------------------------------------------------------------


def _hardware_device(tag: str = "v26.05.20.2") -> BrilliantDevice:
    return BrilliantDevice(
        device_id="device_hw",
        peripheral_id="hardware_peripheral_0",
        name="Hardware",
        kind=DeviceKind.HARDWARE,
        variables={
            "current_release_tag": Variable("current_release_tag", tag),
        },
    )


async def test_reconcile_publishes_bridge_meta(dimmer: BrilliantDevice) -> None:
    bus = FakeBus([dimmer, _hardware_device()])
    mqtt = FakeMqtt()
    await Bridge(bus, mqtt, PANEL).reconcile()

    meta = [(t, p, r) for (t, p, r) in mqtt.published if t == f"brilliant/{PANEL}/bridge"]
    assert len(meta) == 1
    _topic, payload, retain = meta[0]
    assert retain is True
    assert json.loads(payload) == {
        "agent_version": __version__,
        "panel_firmware": "v26.05.20.2",
    }


async def test_reconcile_publishes_candidate_deployment_id(
    dimmer: BrilliantDevice,
) -> None:
    bus = FakeBus([dimmer])
    mqtt = FakeMqtt()
    deployment_id = "1234567812344abc8def1234567890ab"

    await Bridge(bus, mqtt, PANEL, deployment_id=deployment_id).reconcile()

    payload = next(p for (t, p, _r) in mqtt.published if t == f"brilliant/{PANEL}/bridge")
    assert json.loads(payload) == {
        "agent_version": __version__,
        "deployment_id": deployment_id,
    }


async def test_reconcile_meta_omits_firmware_when_unknown(dimmer: BrilliantDevice) -> None:
    bus = FakeBus([dimmer])
    mqtt = FakeMqtt()
    await Bridge(bus, mqtt, PANEL).reconcile()

    payload = next(p for (t, p, _r) in mqtt.published if t == f"brilliant/{PANEL}/bridge")
    assert json.loads(payload) == {"agent_version": __version__}


async def test_mesh_bridge_publishes_no_meta(dimmer: BrilliantDevice) -> None:
    bus = FakeBus([dimmer])
    mqtt = FakeMqtt()
    await Bridge(bus, mqtt, "mesh").reconcile()

    assert not any(t == "brilliant/mesh/bridge" for (t, _p, _r) in mqtt.published)


async def test_reconcile_republishes_meta_on_firmware_change(dimmer: BrilliantDevice) -> None:
    """The contract the companion integration exists for: reconcile re-reads the
    firmware tag every pass, so an OTA between reconciles updates the meta."""
    bus = FakeBus([dimmer, _hardware_device()])
    mqtt = FakeMqtt()
    bridge = Bridge(bus, mqtt, PANEL)
    await bridge.reconcile()

    bus.set_devices([dimmer, _hardware_device(tag="v26.07.01.1")])
    await bridge.reconcile()

    meta = [p for (t, p, _r) in mqtt.published if t == f"brilliant/{PANEL}/bridge"]
    assert len(meta) == 2
    assert json.loads(meta[-1]) == {
        "agent_version": __version__,
        "panel_firmware": "v26.07.01.1",
    }


async def test_reconcile_meta_published_with_zero_devices() -> None:
    """agent_version is always present, even when the bus enumerates nothing."""
    bus = FakeBus([])
    mqtt = FakeMqtt()
    await Bridge(bus, mqtt, PANEL).reconcile()

    payload = next(p for (t, p, _r) in mqtt.published if t == f"brilliant/{PANEL}/bridge")
    assert json.loads(payload) == {"agent_version": __version__}


# ===========================================================================
# Mesh motion aux — bridge-level end-to-end command round-trips
# ===========================================================================
#
# The three writable motion entities (enable_motion_score, motion_high_threshold,
# motion_low_threshold) write to real BLE-mesh hardware via the virtual "ble_mesh"
# bus device.  The two read-only entities (movement_detected, motion_score) must
# NOT get command topics.  This block proves the full round-trip: HA publishes to
# brilliant/mesh/<pid>/set_<var>  →  bus.set_variables("ble_mesh", pid, [VarSet(...)]).


@pytest.fixture()
def mesh_load_with_motion() -> BrilliantDevice:
    """Mesh LIGHT on the virtual ble_mesh bus device with all five motion vars.

    Variables mirror the live-verified shape from the pilot panel (2026-06-13):
    on/intensity/display_name are the primary load vars; the five motion vars
    are the new BLE-mesh motion subsystem.  No power var (sentinel gate not
    relevant here; omitting keeps the fixture minimal).
    """
    return BrilliantDevice(
        device_id="ble_mesh",
        peripheral_id=MESH_PID,
        name="Office Desk Lights",
        kind=DeviceKind.LIGHT,
        peripheral_type=27,
        variables={
            "on": Variable("on", "0"),
            "intensity": Variable("intensity", "600", externally_settable=True),
            "display_name": Variable("display_name", "Office Desk Lights"),
            "movement_detected": Variable("movement_detected", "1"),
            "motion_score": Variable("motion_score", "0"),
            "enable_motion_score": Variable("enable_motion_score", "0"),
            "motion_high_threshold": Variable("motion_high_threshold", "70"),
            "motion_low_threshold": Variable("motion_low_threshold", "20"),
        },
    )


class TestMeshMotionAuxCommands:
    """Bridge-level end-to-end coverage for writable mesh motion aux entities."""

    async def test_writable_motion_topics_subscribed(
        self, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        """After reconcile the bridge subscribes the three writable motion vars."""
        bus = FakeBus([mesh_load_with_motion])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        assert f"brilliant/{MESH_PANEL}/{MESH_PID}/set_enable_motion_score" in mqtt.subscriptions
        assert f"brilliant/{MESH_PANEL}/{MESH_PID}/set_motion_high_threshold" in mqtt.subscriptions
        assert f"brilliant/{MESH_PANEL}/{MESH_PID}/set_motion_low_threshold" in mqtt.subscriptions

    async def test_readonly_motion_topics_not_subscribed(
        self, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        """Read-only motion entities (binary_sensor, sensor) must NOT be subscribed."""
        bus = FakeBus([mesh_load_with_motion])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        assert f"brilliant/{MESH_PANEL}/{MESH_PID}/set_movement_detected" not in mqtt.subscriptions
        assert f"brilliant/{MESH_PANEL}/{MESH_PID}/set_motion_score" not in mqtt.subscriptions

    async def test_switch_on_routes_to_ble_mesh(
        self, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        """ON on set_enable_motion_score → VarSet("enable_motion_score", "1") routed to ble_mesh."""
        bus = FakeBus([mesh_load_with_motion])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set_enable_motion_score", "ON")

        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("enable_motion_score", "1")])]

    async def test_number_high_threshold_routes_to_ble_mesh(
        self, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        """Numeric payload on set_motion_high_threshold → VarSet routed to ble_mesh."""
        bus = FakeBus([mesh_load_with_motion])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set_motion_high_threshold", "85")

        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("motion_high_threshold", "85")])]

    async def test_number_low_threshold_routes_to_ble_mesh(
        self, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        """Numeric payload on set_motion_low_threshold → VarSet routed to ble_mesh."""
        bus = FakeBus([mesh_load_with_motion])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set_motion_low_threshold", "15")

        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("motion_low_threshold", "15")])]

    async def test_sequential_motion_commands_each_route_correctly(
        self, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        """Three distinct motion writes all route to ble_mesh independently."""
        bus = FakeBus([mesh_load_with_motion])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh)
        await bridge.reconcile()

        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set_enable_motion_score", "ON")
        assert bus.commands[-1] == ("ble_mesh", MESH_PID, [VarSet("enable_motion_score", "1")])

        bus.commands.clear()
        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set_motion_high_threshold", "85")
        assert bus.commands[-1] == ("ble_mesh", MESH_PID, [VarSet("motion_high_threshold", "85")])

        bus.commands.clear()
        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set_motion_low_threshold", "15")
        assert bus.commands[-1] == ("ble_mesh", MESH_PID, [VarSet("motion_low_threshold", "15")])


# ===========================================================================
# Issues #46/#47 — observation-confirmed mesh primary writes
# ===========================================================================
#
# A mesh set_variables can be RPC-accepted yet never actuate: the BLE layer
# drops it silently and the notification-fed mirror carries the accepted value
# until the backend reconciles (75.2s observed maximum). Mesh primaries
# therefore never echo optimistically: HA sees `state: null` (unknown) until
# the commanded value has been observed stable for MESH_CONFIRM_SECONDS, a
# contradicting observation cancels immediately, and a write error restores
# the last observed truth. Wired primaries and ALL aux paths keep the echo.

MESH_SET_TOPIC = f"brilliant/{MESH_PANEL}/{MESH_PID}/set"
MESH_STATE_TOPIC = f"brilliant/{MESH_PANEL}/{MESH_PID}/state"


def _mesh_dimmer_at(on: str, intensity: str = "600") -> BrilliantDevice:
    """The mesh_dimmer fixture's shape at an arbitrary observed on/intensity."""
    return BrilliantDevice(
        device_id="ble_mesh",
        peripheral_id=MESH_PID,
        name="Office Desk Lights",
        kind=DeviceKind.LIGHT,
        peripheral_type=27,
        variables={
            "on": Variable("on", on),
            "intensity": Variable("intensity", intensity, externally_settable=True),
        },
    )


def _mesh_motion_dimmer_at(on: str, enable_motion_score: str = "1") -> BrilliantDevice:
    """A mesh dimmer whose motion aux subsystem contributes live payload keys."""
    device = _mesh_dimmer_at(on)
    device.variables.update(
        {
            "movement_detected": Variable("movement_detected", "1"),
            "motion_score": Variable("motion_score", "42"),
            "enable_motion_score": Variable("enable_motion_score", enable_motion_score),
            "motion_high_threshold": Variable("motion_high_threshold", "70"),
            "motion_low_threshold": Variable("motion_low_threshold", "20"),
        }
    )
    return device


def _mesh_bridge_parts(bus: FakeBus, mqtt: FakeMqtt) -> tuple[Bridge, FakeClock, FakeSleeper]:
    clock = FakeClock()
    sleeper = FakeSleeper()
    bridge = Bridge(bus, mqtt, MESH_PANEL, include=_is_mesh, clock=clock, sleep=sleeper)
    bridge._wall_clock = lambda: 1000.0
    return bridge, clock, sleeper


def _mesh_bridge(
    devices: list[BrilliantDevice],
) -> tuple[FakeBus, FakeMqtt, Bridge, FakeClock, FakeSleeper]:
    bus = FakeBus(devices)
    mqtt = FakeMqtt()
    bridge, clock, sleeper = _mesh_bridge_parts(bus, mqtt)
    return bus, mqtt, bridge, clock, sleeper


class _StallableBus(FakeBus):
    """FakeBus whose NEXT set_variables call blocks on ``stall`` (consumed once)."""

    def __init__(self, devices: list[BrilliantDevice]) -> None:
        super().__init__(devices)
        self.stall: asyncio.Event | None = None

    async def set_variables(
        self,
        device_id: str,
        peripheral_id: str,
        sets: list[VarSet],
        *,
        write_class: WriteClass = WriteClass.INTERACTIVE_FIFO,
        ticket: AdmissionTicket | None = None,
    ) -> str:
        stall = self.stall
        if stall is not None:
            self.stall = None
            await stall.wait()
        return await super().set_variables(
            device_id, peripheral_id, sets, write_class=write_class, ticket=ticket
        )


class _StaleTicketBus(FakeBus):
    """FakeBus rejecting adoption of one reused ticket (the #149 re-issue path)."""

    def __init__(self, devices: list[BrilliantDevice], stale: AdmissionTicket) -> None:
        super().__init__(devices)
        self.stale = stale

    async def set_variables(
        self,
        device_id: str,
        peripheral_id: str,
        sets: list[VarSet],
        *,
        write_class: WriteClass = WriteClass.INTERACTIVE_FIFO,
        ticket: AdmissionTicket | None = None,
    ) -> str:
        if ticket is self.stale:
            raise TicketAdoptionError("admission ticket does not match this write")
        return await super().set_variables(
            device_id, peripheral_id, sets, write_class=write_class, ticket=ticket
        )


async def _turns(count: int = 6) -> None:
    """Let settle callbacks' tasks and their publishes run."""
    for _ in range(count):
        await asyncio.sleep(0)


class _BlockingUnsubscribeMqtt(FakeMqtt):
    """FakeMqtt whose unsubscribe blocks — models withdraw's broker handoff."""

    def __init__(self) -> None:
        super().__init__()
        self.unsubscribe_started = asyncio.Event()
        self.release_unsubscribe = asyncio.Event()

    async def unsubscribe(self, topic: str) -> None:
        self.unsubscribe_started.set()
        await self.release_unsubscribe.wait()
        await super().unsubscribe(topic)


class _BlockingStatePublishMqtt(FakeMqtt):
    """FakeMqtt that blocks the next state publish BEFORE recording it."""

    def __init__(self) -> None:
        super().__init__()
        self.block_next_state_publish = False
        self.publish_started = asyncio.Event()
        self.release_publish = asyncio.Event()

    async def publish(self, topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if self.block_next_state_publish and topic == MESH_STATE_TOPIC:
            self.block_next_state_publish = False
            self.publish_started.set()
            await self.release_publish.wait()
        await super().publish(topic, payload, retain, qos)


class _FlakyPublishMqtt(FakeMqtt):
    """FakeMqtt whose next publish raises before anything reaches the wire."""

    def __init__(self) -> None:
        super().__init__()
        self.fail_next_publish = False

    async def publish(self, topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if self.fail_next_publish:
            self.fail_next_publish = False
            raise RuntimeError("broker hiccup")
        await super().publish(topic, payload, retain, qos)


def _mesh_states(mqtt: FakeMqtt) -> list[tuple[str, str, bool]]:
    return [p for p in mqtt.published if p[0] == MESH_STATE_TOPIC]


def _mesh_feedback_payload(
    state: str | None,
    status: str = "idle",
    requested: dict[str, str] | None = None,
    deadline: float | None = None,
    *,
    rpc: str = "accepted",
) -> dict[str, object]:
    return {
        **({"mesh_write_rpc": rpc} if status in ("pending", "unconfirmed") else {}),
        "state": state,
        "brightness": 153,
        "mesh_write_status": status,
        "mesh_requested": requested if requested is not None else {},
        "mesh_write_deadline": deadline,
    }


class TestMeshConfirmedWrites:
    async def test_accepted_off_publishes_unknown_not_optimistic_off(self) -> None:
        """A silently-accepted mesh OFF must never fabricate `state: OFF` (#46)."""
        bus, mqtt, bridge, _clock, _sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        mqtt.published.clear()

        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))

        assert bus.commands == [("ble_mesh", MESH_PID, [VarSet("on", "0")])]
        states = _mesh_states(mqtt)
        assert len(states) == 1
        payload = json.loads(states[0][1])
        assert payload["state"] is None  # wire null -> HA `unknown`, never OFF
        assert payload["brightness"] == 153  # companion keys keep observed values
        assert states[0][2] is True
        await bridge.withdraw()

    async def test_pending_null_never_reaches_aux_keys(self) -> None:
        """Aux keys keep LIVE values while pending — null there renders a
        false OFF through the aux value templates (#47)."""
        bus, mqtt, bridge, _clock, _sleeper = _mesh_bridge([_mesh_motion_dimmer_at("1")])
        await bridge.reconcile()
        mqtt.published.clear()

        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))

        states = _mesh_states(mqtt)
        assert len(states) == 1
        payload = json.loads(states[0][1])
        assert payload["state"] is None
        assert payload["enable_motion_score"] is True
        assert payload["motion"] is True
        assert payload["motion_score"] == 42
        await bridge.withdraw()

    async def test_matching_observation_is_not_confirmation(self) -> None:
        """The mirror carries the accepted value even when delivery failed, so
        a matching observation must keep the state withheld."""
        bus, mqtt, bridge, _clock, _sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        mqtt.published.clear()

        await bus.emit(_mesh_dimmer_at("0"))  # mirror echoes the accepted value

        assert _mesh_states(mqtt) == []  # projection holds; no OFF escapes
        await bridge.withdraw()

    async def test_reverting_observation_cancels_and_publishes_observed(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        bus, mqtt, bridge, clock, sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        mqtt.published.clear()

        await bus.emit(_mesh_dimmer_at("0"))  # mirror at the accepted value
        clock.advance(30.0)
        with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.bridge"):
            await bus.emit(_mesh_dimmer_at("1"))  # backend reconciled: write lost

        states = _mesh_states(mqtt)
        assert [json.loads(p[1]) for p in states] == [_mesh_feedback_payload("ON", "contradicted")]
        warning = next(r for r in caplog.records if "contradicted" in r.getMessage())
        assert bus.set_variables_receipt in warning.getMessage()

        # The confirm timer is gone with the pending: releasing it is a no-op.
        await sleeper.release_all()
        assert len(_mesh_states(mqtt)) == 1

    async def test_stable_target_confirms_exactly_once(self) -> None:
        bus, mqtt, bridge, clock, sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        mqtt.published.clear()
        await asyncio.sleep(0)  # let the confirm task reach its sleep
        assert sleeper.requested == [80.0]  # the fixed confirmation window

        # Matching observations via BOTH push and poll during the window.
        await bus.emit(_mesh_dimmer_at("0"))
        bus.set_devices([_mesh_dimmer_at("0")])
        await bridge.poll_once()
        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("0"))  # fresh (<=10s) at the deadline
        clock.advance(5.0)
        await sleeper.release_all()

        states = _mesh_states(mqtt)
        assert [json.loads(p[1]) for p in states] == [_mesh_feedback_payload("OFF")]

        # Post-confirm observations of the same value stay diff-suppressed.
        await bus.emit(_mesh_dimmer_at("0"))
        await bridge.poll_once()
        assert len(_mesh_states(mqtt)) == 1

    async def test_stale_stream_at_deadline_closes_unconfirmed(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        bus, mqtt, bridge, clock, sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        mqtt.published.clear()

        clock.advance(5.0)
        await bus.emit(_mesh_dimmer_at("0"))  # last observation at t=5
        clock.advance(75.0)  # deadline at t=80: observation is 75s stale
        with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.bridge"):
            await sleeper.release_all()

        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload(None, "unconfirmed")
        ]  # terminal feedback preserves unknown
        assert any("unconfirmed" in r.getMessage() for r in caplog.records)

        # The pending is closed: the next observation publishes the truth.
        mqtt.published.clear()
        await bus.emit(_mesh_dimmer_at("1"))
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [_mesh_feedback_payload("ON")]

    async def test_write_error_republishes_observed_state(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Mode A: a failed (rejected) write fabricates nothing and
        force-restores truth. A TIMEOUT is not a rejection — see
        TestMeshWriteTimeout (#72)."""
        bus, mqtt, bridge, _clock, sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        mqtt.published.clear()
        bus.set_variables_error = RuntimeError("bus rejected the write")

        with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.bridge"):
            await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))

        assert bus.commands == []
        # Forced past the diff cache: the identical payload reconcile already
        # published goes out again, guaranteeing the retained topic holds truth.
        states = _mesh_states(mqtt)
        assert [json.loads(p[1]) for p in states] == [_mesh_feedback_payload("ON", "failed")]
        await asyncio.sleep(0)
        assert sleeper.requested == []  # no pending, no confirm timer
        assert any("mesh write failed" in r.getMessage() for r in caplog.records)

    async def test_write_error_terminates_prior_pending(self) -> None:
        bus, mqtt, bridge, _clock, sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))  # pending
        mqtt.published.clear()

        bus.set_variables_error = RuntimeError("bus boom")
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "ON"}))

        # The prior OFF pending is terminated and observed truth republished.
        states = _mesh_states(mqtt)
        assert [json.loads(p[1]) for p in states] == [_mesh_feedback_payload("ON", "failed")]
        await sleeper.release_all()  # the cancelled OFF timer must not fire
        assert len(_mesh_states(mqtt)) == 1

    async def test_off_then_on_supersession_confirms_only_newest(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        bus, mqtt, bridge, clock, sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        mqtt.published.clear()

        with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.bridge"):
            await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
            await asyncio.sleep(0)  # the OFF confirm timer arms...
            await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "ON"}))
            await asyncio.sleep(0)  # ...and supersession replaces it
            assert sleeper.requested == [80.0, 80.0]

            clock.advance(75.0)
            await bus.emit(_mesh_dimmer_at("1"))  # matches the NEWEST target
            clock.advance(5.0)
            await sleeper.release_all()

        # Supersession, not contradiction: the ON observation against the stale
        # OFF pending must not have logged a failed-delivery warning.
        assert not any("contradicted" in r.getMessage() for r in caplog.records)
        payloads = [json.loads(p[1]) for p in _mesh_states(mqtt)]
        assert payloads == [
            _mesh_feedback_payload(None, "pending", {"on": "0"}, 1080.0),
            _mesh_feedback_payload(None, "pending", {"on": "1"}, 1080.0),  # newest target
            _mesh_feedback_payload("ON"),  # only the newest confirms
        ]
        assert not any(p.get("state") == "OFF" for p in payloads)

    async def test_stale_write_completion_does_not_resurrect_pending(self) -> None:
        """A write still in flight when a newer command lands must no-op on
        completion — its generation lost ownership of the pending."""
        bus = _StallableBus([_mesh_dimmer_at("1")])
        mqtt = FakeMqtt()
        bridge, clock, sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()
        mqtt.published.clear()

        gate = asyncio.Event()
        bus.stall = gate
        first = asyncio.create_task(mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"})))
        await asyncio.sleep(0)  # let the OFF write reach the stalled bus call
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "ON"}))
        gate.set()
        await first  # the stale OFF completion must not create a pending

        await asyncio.sleep(0)
        assert sleeper.requested == [80.0]  # only the ON command armed a timer
        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("1"))
        clock.advance(5.0)
        await sleeper.release_all()
        payloads = [json.loads(p[1]) for p in _mesh_states(mqtt)]
        assert payloads == [
            _mesh_feedback_payload(None, "pending", {"on": "1"}, 1080.0),
            _mesh_feedback_payload("ON"),
        ]

    async def test_forced_reconcile_cannot_bypass_the_hold(self) -> None:
        bus, mqtt, bridge, _clock, _sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        mqtt.published.clear()

        bus.set_devices([_mesh_dimmer_at("0")])  # mirror at the accepted value
        await bridge.reconcile()  # level-triggered forced republish

        states = _mesh_states(mqtt)
        assert len(states) == 1
        assert json.loads(states[0][1]) == _mesh_feedback_payload(
            None, "pending", {"on": "0"}, 1080.0
        )
        await bridge.withdraw()

    async def test_withdraw_clears_pending(self) -> None:
        bus, mqtt, bridge, _clock, sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))

        await bridge.withdraw()
        mqtt.published.clear()

        await sleeper.release_all()  # the ex-leader's timer must never fire
        assert _mesh_states(mqtt) == []

        # Re-acquisition publishes observed truth with no leftover hold.
        bus.set_devices([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [_mesh_feedback_payload("ON")]

    async def test_mesh_aux_write_still_echoes_optimistically(self) -> None:
        """Scope guard: ONLY mesh primaries confirm — aux writes keep the echo."""
        bus, mqtt, bridge, _clock, sleeper = _mesh_bridge([_mesh_motion_dimmer_at("0", "0")])
        await bridge.reconcile()
        mqtt.published.clear()

        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set_enable_motion_score", "ON")

        states = _mesh_states(mqtt)
        assert len(states) == 1
        payload = json.loads(states[0][1])
        assert payload["enable_motion_score"] is True  # immediate echo
        assert payload["state"] == "OFF"  # primary untouched — no pending hold
        await asyncio.sleep(0)
        assert sleeper.requested == []

    async def test_aux_echo_during_pending_keeps_state_null(self) -> None:
        bus, mqtt, bridge, _clock, _sleeper = _mesh_bridge([_mesh_motion_dimmer_at("1", "0")])
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        mqtt.published.clear()

        await mqtt.inject(f"brilliant/{MESH_PANEL}/{MESH_PID}/set_enable_motion_score", "ON")

        states = _mesh_states(mqtt)
        assert len(states) == 1
        payload = json.loads(states[0][1])
        assert payload["enable_motion_score"] is True  # aux echo still lands
        assert payload["state"] is None  # the primary hold survives the echo
        await bridge.withdraw()

    async def test_superseding_command_drops_old_pending_before_write(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Tribunal r1-1: while a superseding write is in flight (up to 5s
        bus RTT), the OLD pending is already revoked — its deadline firing
        mid-flight must neither publish nor warn."""
        bus = _StallableBus([_mesh_dimmer_at("1")])
        mqtt = FakeMqtt()
        bridge, clock, sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        await asyncio.sleep(0)  # the OFF confirm timer arms
        assert sleeper.requested == [80.0]
        mqtt.published.clear()

        gate = asyncio.Event()
        bus.stall = gate
        superseding = asyncio.create_task(mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "ON"})))
        await asyncio.sleep(0)  # the ON write is now stalled in flight

        clock.advance(80.0)
        with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.bridge"):
            await sleeper.release_all()  # fire the OLD pending's deadline mid-flight

        assert _mesh_states(mqtt) == []
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

        gate.set()
        await superseding
        await bridge.withdraw()

    async def test_withdraw_revokes_pendings_before_first_await(self) -> None:
        """Tribunal r1-2: the pending sweep happens before withdraw's first
        await — a deadline elapsing during the unsubscribe handoff must not
        let the ex-leader publish a confirmation."""
        bus = FakeBus([_mesh_dimmer_at("1")])
        mqtt = _BlockingUnsubscribeMqtt()
        bridge, clock, sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("0"))  # fresh match: confirmable
        clock.advance(5.0)
        mqtt.published.clear()

        handoff = asyncio.create_task(bridge.withdraw())
        await asyncio.wait_for(mqtt.unsubscribe_started.wait(), timeout=1.0)
        await sleeper.release_all()  # the 80s deadline elapses mid-handoff

        assert _mesh_states(mqtt) == []
        mqtt.release_unsubscribe.set()
        await handoff

    async def test_withdraw_cancels_confirm_publish_already_in_flight(self) -> None:
        """Tribunal r1-3: the resolver stays cancellable through its final
        publish — a confirmation in flight at withdraw never hits the wire."""
        bus = FakeBus([_mesh_dimmer_at("1")])
        mqtt = _BlockingStatePublishMqtt()
        bridge, clock, sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("0"))
        clock.advance(5.0)
        mqtt.published.clear()

        mqtt.block_next_state_publish = True
        await sleeper.release_all()  # the resolver enters the confirm publish...
        await asyncio.wait_for(mqtt.publish_started.wait(), timeout=1.0)  # ...and blocks

        await bridge.withdraw()  # must reach and cancel the mid-publish resolver
        mqtt.release_publish.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        assert _mesh_states(mqtt) == []  # the confirmation never reached the wire

    async def test_stalled_prewithdraw_write_cannot_resurrect_after_reacquire(self) -> None:
        """Tribunal r1-4 (ABA): a bus write stalled across withdraw/reacquire
        must no-op on completion — its generation is never reused."""
        bus = _StallableBus([_mesh_dimmer_at("1")])
        mqtt = FakeMqtt()
        bridge, clock, sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()

        gate = asyncio.Event()
        bus.stall = gate
        stalled = asyncio.create_task(mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"})))
        await asyncio.sleep(0)  # the OFF write is in flight
        await bridge.withdraw()  # leadership lost while it hangs...
        await bridge.reconcile()  # ...and re-acquired

        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "ON"}))
        await asyncio.sleep(0)
        assert sleeper.requested == [80.0]  # the new session's ON timer
        mqtt.published.clear()

        gate.set()
        await stalled  # the pre-withdraw OFF completes STALE
        await asyncio.sleep(0)

        assert sleeper.requested == [80.0]  # no resurrected timer
        assert _mesh_states(mqtt) == []  # and nothing published

        # The surviving pending is the ON command's: it confirms normally.
        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("1"))
        clock.advance(5.0)
        await sleeper.release_all()
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [_mesh_feedback_payload("ON")]

    async def test_confirm_publish_failure_repairs_on_next_observation(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Tribunal r1-5: an MQTT failure in the confirm publish is observed
        (WARNING) and must not poison the diff caches — the next observation
        republishes and repairs the retained topic."""
        bus = FakeBus([_mesh_dimmer_at("1")])
        mqtt = _FlakyPublishMqtt()
        bridge, clock, sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("0"))
        clock.advance(5.0)
        mqtt.published.clear()

        mqtt.fail_next_publish = True
        with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.bridge"):
            await sleeper.release_all()  # the confirm publish raises in the task

        assert any("confirm publish failed" in r.getMessage() for r in caplog.records)
        assert _mesh_states(mqtt) == []

        await bus.emit(_mesh_dimmer_at("0"))  # the next observation repairs it
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [_mesh_feedback_payload("OFF")]

    async def test_commands_queued_at_withdraw_cannot_write_or_arm(self) -> None:
        """Tribunal r2-1: a command already queued in the MQTT lane that
        begins mid-withdraw finds no route — no ex-leader bus write, no
        fresh pending/confirm task, no state:null."""
        bus = FakeBus([_mesh_dimmer_at("1")])
        mqtt = _BlockingUnsubscribeMqtt()
        bridge, _clock, sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()
        mqtt.published.clear()

        handoff = asyncio.create_task(bridge.withdraw())
        await asyncio.wait_for(mqtt.unsubscribe_started.wait(), timeout=1.0)
        # The queued command begins while withdraw awaits the broker.
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))

        assert bus.commands == []  # no ex-leader bus write
        await asyncio.sleep(0)
        assert sleeper.requested == []  # no confirm task armed
        assert _mesh_states(mqtt) == []  # no state:null published

        mqtt.release_unsubscribe.set()
        await handoff
        await sleeper.release_all()  # nothing survives the handoff
        assert _mesh_states(mqtt) == []

    async def test_failed_pending_null_publish_repairs_on_next_observation(self) -> None:
        """Tribunal r2-2: an MQTT failure on the initial state:null publish
        must not poison the diff caches — a matching observation during the
        hold republishes the null projection."""
        bus = FakeBus([_mesh_dimmer_at("1")])
        mqtt = _FlakyPublishMqtt()
        bridge, _clock, _sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()
        mqtt.published.clear()

        mqtt.fail_next_publish = True
        with pytest.raises(RuntimeError):
            await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))

        assert _mesh_states(mqtt) == []  # the null publish never hit the wire

        # The mirror echoes the accepted value — matching, so the hold stays,
        # and the failed null projection must now reach the wire.
        await bus.emit(_mesh_dimmer_at("0"))
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload(None, "pending", {"on": "0"}, 1080.0)
        ]
        await bridge.withdraw()

    async def test_completed_resolver_clears_its_registry_entry(self) -> None:
        """Tribunal r2-3: a resolver that runs to completion removes its own
        registry handle (identity-guarded), so the registry keeps meaning
        'confirmation in progress'."""
        bus, mqtt, bridge, clock, sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        await asyncio.sleep(0)
        assert MESH_PID in bridge._mesh.confirm_tasks_view  # armed while pending

        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("0"))
        clock.advance(5.0)
        await sleeper.release_all()  # the confirm completes

        assert bridge._mesh.confirm_tasks_view == {}


class TestMeshWriteTimeout:
    """Issue #72: a mesh primary write that hits the caller deadline is
    UNRESOLVED, not failed — the RPC keeps running detached in the bus
    adapter. The bridge arms a real pending record (no acceptance receipt,
    normal confirm window) so `state: null` flows through every publish path
    until an observation settles it."""

    async def _timed_out_off(
        self, error: Exception
    ) -> tuple[FakeBus, FakeMqtt, Bridge, FakeClock, FakeSleeper]:
        bus, mqtt, bridge, clock, sleeper = _mesh_bridge([_mesh_dimmer_at("1")])
        await bridge.reconcile()
        mqtt.published.clear()
        bus.set_variables_error = error
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        bus.set_variables_error = None
        await asyncio.sleep(0)  # let the confirm timer arm
        return bus, mqtt, bridge, clock, sleeper

    async def test_timeout_arms_pending_and_publishes_unknown(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.bridge"):
            bus, mqtt, bridge, _clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())

        assert bus.commands == []
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload(None, "pending", {"on": "0"}, 1080.0, rpc="unknown")
        ]
        assert sleeper.requested == [80.0]  # the normal resolver, not a one-off null
        assert any("unresolved" in r.getMessage() for r in caplog.records)
        assert not any("republishing last observed" in r.getMessage() for r in caplog.records)
        await bridge.withdraw()

    async def test_builtin_timeout_error_also_arms_pending(self) -> None:
        """py3.10: asyncio.TimeoutError and TimeoutError are distinct classes;
        the panel lib's own 'No response received!' timeout is the builtin."""
        bus, mqtt, bridge, _clock, sleeper = await self._timed_out_off(
            TimeoutError("No response received!")
        )

        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload(None, "pending", {"on": "0"}, 1080.0, rpc="unknown")
        ]
        assert sleeper.requested == [80.0]
        await bridge.withdraw()

    async def test_pre_acceptance_contradiction_is_ignored(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """#225 supersedes #72's one-poll contradiction for an UNRESOLVED RPC:
        the mirror still carries the PRE-write value, so a differing
        observation proves nothing until the native write settles."""
        bus, mqtt, bridge, _clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())
        mqtt.published.clear()

        with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.bridge"):
            await bus.emit(_mesh_dimmer_at("1"))  # the pre-write value

        assert _mesh_states(mqtt) == []  # still pending: old state never published as truth
        assert bridge._mesh.pending_view[MESH_PID].rpc_unresolved
        assert not any("contradicted" in r.getMessage() for r in caplog.records)
        assert sleeper.requested == [80.0]
        await bridge.withdraw()

    async def test_fast_native_timeout_is_contradicted_within_one_poll(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The panel lib's own "No response received!" (builtin TimeoutError)
        has already SETTLED: the #72 contradict-within-one-poll rule applies."""
        bus, mqtt, bridge, _clock, sleeper = await self._timed_out_off(
            TimeoutError("No response received!")
        )
        mqtt.published.clear()
        assert not bridge._mesh.pending_view[MESH_PID].rpc_unresolved

        with caplog.at_level(logging.WARNING, logger="brilliant_mqtt.bridge"):
            await bus.emit(_mesh_dimmer_at("1"))  # still ON: the OFF never actuated

        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload("ON", "contradicted")
        ]
        contradicted = [r.getMessage() for r in caplog.records if "contradicted" in r.getMessage()]
        assert contradicted and "no acceptance receipt" in contradicted[0]
        await sleeper.release_all()  # the dropped timer must not fire
        assert len(_mesh_states(mqtt)) == 1

    async def test_late_failure_publishes_failed_with_observed_state(self) -> None:
        bus, mqtt, bridge, _clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())
        await bus.emit(_mesh_dimmer_at("1"))  # ignored while unresolved
        mqtt.published.clear()

        (ticket,) = bus.detached_tickets
        ticket.mark_settled(RuntimeError("late rejection"))
        await _turns()

        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload("ON", "failed")
        ]
        assert MESH_PID not in bridge._mesh.pending_view
        assert bridge._mesh.confirm_tasks_view == {}
        await sleeper.release_all()  # the dropped resolver must not fire
        assert len(_mesh_states(mqtt)) == 1
        await bridge.withdraw()

    async def test_late_acceptance_rearms_then_is_contradicted(self) -> None:
        bus, mqtt, bridge, _clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())
        mqtt.published.clear()
        bridge._wall_clock = lambda: 1010.0

        (ticket,) = bus.detached_tickets
        ticket.mark_settled("'late ok'")
        await _turns()

        # A FULL fresh 80 s window from the acceptance (#46's revert tail).
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload(None, "pending", {"on": "0"}, 1090.0)
        ]
        assert sleeper.requested == [80.0, 80.0]
        record = bridge._mesh.pending_view[MESH_PID]
        assert not record.rpc_unresolved
        assert record.receipt == "'late ok'"
        assert record.last_observed_at is None

        mqtt.published.clear()
        await bus.emit(_mesh_dimmer_at("1"))  # contradicts once accepted
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload("ON", "contradicted")
        ]
        await sleeper.release_all()
        assert len(_mesh_states(mqtt)) == 1

    @pytest.mark.parametrize("revocation", ["withdraw", "supersede"])
    async def test_rearm_publish_stays_cancellable(self, revocation: str) -> None:
        """Both the fixed resolver and blocked re-arm publication are revoked
        by supersession or withdrawal."""
        bus = FakeBus([_mesh_dimmer_at("1")])
        mqtt = _BlockingStatePublishMqtt()
        bridge, _clock, sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()
        bus.set_variables_error = asyncio.TimeoutError()
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        bus.set_variables_error = None
        await asyncio.sleep(0)
        bridge._wall_clock = lambda: 1010.0
        mqtt.published.clear()
        mqtt.block_next_state_publish = True

        (ticket,) = bus.detached_tickets
        ticket.mark_settled("'late ok'")
        settle = bridge._mesh.confirm_tasks_view[MESH_PID]
        await asyncio.wait_for(mqtt.publish_started.wait(), 1)
        assert bridge._mesh.confirm_tasks_view[MESH_PID] is settle

        if revocation == "withdraw":
            await bridge.withdraw()
        else:
            await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "ON"}))
        mqtt.release_publish.set()
        await _turns()

        assert settle.cancelled()
        assert sleeper.requested == (
            [80.0, 80.0] if revocation == "withdraw" else [80.0, 80.0, 80.0]
        )
        # The re-armed OFF window never reached the wire.
        assert not any(
            json.loads(p[1]).get("mesh_requested") == {"on": "0"} for p in _mesh_states(mqtt)
        )
        if revocation == "supersede":
            assert bridge._mesh.pending_view[MESH_PID].targets == {"on": "1"}
        else:
            assert bridge._mesh.confirm_tasks_view == {}
        await bridge.withdraw()

    async def test_late_acceptance_then_matching_value_confirms(self) -> None:
        bus, mqtt, bridge, clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())
        await bus.emit(_mesh_dimmer_at("0"))  # a pre-acceptance match does not count
        (ticket,) = bus.detached_tickets
        clock.advance(3.0)
        ticket.mark_settled("'late ok'")
        await _turns()
        mqtt.published.clear()

        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("0"))
        assert _mesh_states(mqtt) == []
        clock.advance(5.0)
        await sleeper.release_all()

        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [_mesh_feedback_payload("OFF")]
        assert bridge._mesh.pending_view == {}
        assert bridge._mesh.confirm_tasks_view == {}

    @pytest.mark.parametrize(
        "outcome",
        [
            asyncio.TimeoutError(),
            TimeoutError("No response received!"),
            asyncio.CancelledError(),
            WriteCancelled(),
        ],
        ids=["asyncio_timeout", "builtin_timeout", "cancelled", "write_cancelled"],
    )
    async def test_late_timeout_or_cancellation_resumes_contradiction(
        self, outcome: BaseException
    ) -> None:
        bus, mqtt, bridge, _clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())
        mqtt.published.clear()
        bridge._wall_clock = lambda: 1010.0
        record = bridge._mesh.pending_view[MESH_PID]

        (ticket,) = bus.detached_tickets
        ticket.mark_settled(outcome)
        await _turns()

        # Nothing learned: no re-arm, the original deadline stands.
        assert _mesh_states(mqtt) == []
        assert sleeper.requested == [80.0]
        assert bridge._mesh.pending_view[MESH_PID] is record
        assert not record.rpc_unresolved
        assert record.deadline == 1080.0

        await bus.emit(_mesh_dimmer_at("1"))
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload("ON", "contradicted")
        ]
        await bridge.withdraw()

    @pytest.mark.parametrize("late", ["accepted", "failed"])
    async def test_superseded_write_late_outcome_is_ignored(self, late: str) -> None:
        bus, mqtt, bridge, _clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())
        (stale,) = bus.detached_tickets
        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "ON"}))
        await asyncio.sleep(0)
        newest = bridge._mesh.pending_view[MESH_PID]
        mqtt.published.clear()

        stale.mark_settled("'late ok'" if late == "accepted" else RuntimeError("late"))
        await _turns()

        assert _mesh_states(mqtt) == []
        assert bridge._mesh.pending_view[MESH_PID] is newest
        assert newest.targets == {"on": "1"}
        assert sleeper.requested == [80.0, 80.0]  # no third window
        await bridge.withdraw()

    @pytest.mark.parametrize("stale_first", [True, False], ids=["before", "after"])
    async def test_abandoned_reused_ticket_never_settles_the_reissue(
        self, stale_first: bool
    ) -> None:
        """#149 re-issue path: the reused ticket's adoption is rejected and the
        newest value goes out on a FRESH ticket. Only that fresh ticket's
        outcome may settle the pending, whenever the stale one lands."""
        stale = AdmissionTicket()
        bus = _StaleTicketBus([_mesh_dimmer_at("1")], stale)
        mqtt = FakeMqtt()
        bridge, _clock, sleeper = _mesh_bridge_parts(bus, mqtt)
        await bridge.reconcile()
        if stale_first:
            stale.mark_settled("'stale ok'")
        bus.set_variables_error = asyncio.TimeoutError()
        generation = bridge._command_generation.setdefault(MESH_PID, 0)
        token = command_admission.set(
            CommandAdmission(
                ticket=stale, try_supersede=_CommandSupersession(generation, lambda _p: False)
            )
        )
        try:
            await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))
        finally:
            command_admission.reset(token)
        bus.set_variables_error = None
        if not stale_first:
            stale.mark_settled("'stale ok'")
        await _turns()

        (fresh,) = bus.detached_tickets
        assert fresh is not stale
        record = bridge._mesh.pending_view[MESH_PID]
        assert record.rpc_unresolved
        assert sleeper.requested == [80.0]
        mqtt.published.clear()
        await bus.emit(_mesh_dimmer_at("1"))
        assert _mesh_states(mqtt) == []  # still unresolved: ignored

        fresh.mark_settled(RuntimeError("late rejection"))
        await _turns()
        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload("ON", "failed")
        ]
        await bridge.withdraw()

    async def test_unresolved_write_without_observations_closes_unconfirmed(self) -> None:
        _bus, mqtt, bridge, clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())
        mqtt.published.clear()

        clock.advance(80.0)
        await sleeper.release_all()

        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload(None, "unconfirmed", rpc="unknown")
        ]
        assert bridge._mesh.confirm_tasks_view == {}
        await bridge.withdraw()

    async def test_settle_task_losing_ownership_clears_its_registry_entry(self) -> None:
        bus, mqtt, bridge, _clock, _sleeper = await self._timed_out_off(asyncio.TimeoutError())
        mqtt.published.clear()

        (ticket,) = bus.detached_tickets
        ticket.mark_settled("'late ok'")
        assert MESH_PID in bridge._mesh.confirm_tasks_view  # the settle task
        await bridge.shutdown_mesh_feedback()  # ownership lost before it runs
        await _turns()

        assert bridge._mesh.confirm_tasks_view == {}
        assert mqtt.published == []

    async def test_resolver_losing_ownership_releases_its_entry(self) -> None:
        _bus, mqtt, bridge, clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())
        mqtt.published.clear()
        assert MESH_PID in bridge._mesh.confirm_tasks_view

        await bridge.shutdown_mesh_feedback()
        clock.advance(80.0)
        await sleeper.release_all()

        assert bridge._mesh.confirm_tasks_view == {}
        assert mqtt.published == []

    async def test_matching_observation_holds_null_until_confirm_window(self) -> None:
        """A settled (fast native) timeout confirms on a fresh match at expiry."""
        bus, mqtt, bridge, clock, sleeper = await self._timed_out_off(
            TimeoutError("No response received!")
        )
        mqtt.published.clear()

        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("0"))  # matches the target: not confirmation
        assert _mesh_states(mqtt) == []  # projection holds

        clock.advance(5.0)
        await sleeper.release_all()

        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [_mesh_feedback_payload("OFF")]

    async def test_unresolved_match_cannot_confirm_at_expiry(self) -> None:
        """While the RPC is unresolved a match is pre-acceptance evidence: it
        does not refresh the observation clock, so the window ends
        `unconfirmed` unless a late acceptance re-arms it."""
        bus, mqtt, bridge, clock, sleeper = await self._timed_out_off(asyncio.TimeoutError())
        mqtt.published.clear()

        clock.advance(75.0)
        await bus.emit(_mesh_dimmer_at("0"))
        assert bridge._mesh.pending_view[MESH_PID].last_observed_at is None
        clock.advance(5.0)
        await sleeper.release_all()

        assert [json.loads(p[1]) for p in _mesh_states(mqtt)] == [
            _mesh_feedback_payload(None, "unconfirmed", rpc="unknown")
        ]
        await bridge.withdraw()

    async def test_aux_fields_stay_live_while_timed_out_write_pends(self) -> None:
        bus, mqtt, bridge, _clock, _sleeper = _mesh_bridge([_mesh_motion_dimmer_at("1")])
        await bridge.reconcile()
        mqtt.published.clear()
        bus.set_variables_error = asyncio.TimeoutError()

        await mqtt.inject(MESH_SET_TOPIC, json.dumps({"state": "OFF"}))

        payload = json.loads(_mesh_states(mqtt)[0][1])
        assert payload["state"] is None
        assert payload["enable_motion_score"] is True
        assert payload["motion"] is True
        assert payload["motion_score"] == 42
        await bridge.withdraw()


# ---------------------------------------------------------------------------
# Issue #76: per-session subscribe dedupe + SUBACK-timeout signalling
# ---------------------------------------------------------------------------


class _FlakySubscribeMqtt(FakeMqtt):
    """FakeMqtt whose subscribe() raises the queued effects, one per call."""

    def __init__(self, effects: list[BaseException | None]) -> None:
        super().__init__()
        self.effects = list(effects)

    async def subscribe(self, topic: str) -> None:
        if self.effects:
            effect = self.effects.pop(0)
            if effect is not None:
                raise effect
        await super().subscribe(topic)


class TestReconcileSubscribeDedupe:
    async def test_second_reconcile_in_same_session_issues_no_subscribes(
        self, hardware: BrilliantDevice, dimmer: BrilliantDevice
    ) -> None:
        bus = FakeBus([hardware, dimmer])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        first = list(mqtt.subscriptions)
        assert len(first) > 1  # sanity: several command topics in play

        await bridge.reconcile()

        assert mqtt.subscriptions == first  # zero new subscribe() calls

    async def test_rebuilt_session_resubscribes_every_topic(
        self, hardware: BrilliantDevice, dimmer: BrilliantDevice
    ) -> None:
        bus = FakeBus([hardware, dimmer])
        mqtt = FakeMqtt()
        await Bridge(bus, mqtt, PANEL).reconcile()
        first = list(mqtt.subscriptions)

        # A rebuilt session is a fresh Bridge on a fresh connection: the
        # dedupe set must not leak across sessions.
        await Bridge(bus, mqtt, PANEL).reconcile()

        assert mqtt.subscriptions == first + first

    async def test_withdraw_resets_dedupe_so_reacquire_resubscribes(
        self, hardware: BrilliantDevice
    ) -> None:
        bus = FakeBus([hardware])
        mqtt = FakeMqtt()
        bridge = Bridge(bus, mqtt, PANEL)
        await bridge.reconcile()
        first = list(mqtt.subscriptions)
        await bridge.withdraw()
        assert mqtt.subscriptions == []

        await bridge.reconcile()

        assert sorted(mqtt.subscriptions) == sorted(first)

    async def test_command_subscribe_error_does_not_mark_topic_subscribed(
        self, dimmer: BrilliantDevice
    ) -> None:
        cause = CommandSubscribeError(
            f"subscribe failed for brilliant/{PANEL}/gangbox_peripheral_0/set"
        )
        bus = FakeBus([dimmer])
        mqtt = _FlakySubscribeMqtt([cause])
        bridge = Bridge(bus, mqtt, PANEL)

        with pytest.raises(CommandSubscribeError) as raised:
            await bridge.reconcile()

        assert f"brilliant/{PANEL}/gangbox_peripheral_0/set" in str(raised.value)
        assert raised.value is cause
        assert mqtt.subscriptions == []

    async def test_failed_subscribe_is_retried_by_the_next_reconcile(
        self, dimmer: BrilliantDevice
    ) -> None:
        bus = FakeBus([dimmer])
        mqtt = _FlakySubscribeMqtt([CommandSubscribeError("Operation timed out")])
        bridge = Bridge(bus, mqtt, PANEL)
        with pytest.raises(CommandSubscribeError):
            await bridge.reconcile()

        await bridge.reconcile()

        assert mqtt.subscriptions == [f"brilliant/{PANEL}/gangbox_peripheral_0/set"]

    async def test_non_mqtt_subscribe_failure_propagates_unchanged(
        self, dimmer: BrilliantDevice
    ) -> None:
        failure = RuntimeError("adapter misuse")
        bus = FakeBus([dimmer])
        mqtt = _FlakySubscribeMqtt([failure])
        bridge = Bridge(bus, mqtt, PANEL)

        with pytest.raises(RuntimeError) as raised:
            await bridge.reconcile()

        assert raised.value is failure


class TestNativeMotionPassthroughBridge:
    @staticmethod
    def _written(bus: FakeBus) -> dict[str, str]:
        return {s.name: s.value for _, _, sets in bus.commands for s in sets}

    @staticmethod
    def _set(device: BrilliantDevice, **values: str) -> BrilliantDevice:
        for name, value in values.items():
            device.variables[name] = Variable(name, value)
        return device

    async def test_native_passthrough_turns_scoring_off_only_on_calibrated_switches(
        self, tmp_path: Path, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        from brilliant_mqtt.desired_state import DesiredState

        device = self._set(
            mesh_load_with_motion,
            enable_motion_score="1",
            motion_high_threshold="65",
            motion_low_threshold="65",
        )
        bus = FakeBus([device])
        bridge = Bridge(
            bus,
            FakeMqtt(),
            MESH_PANEL,
            include=_is_mesh,
            desired=DesiredState(tmp_path / "desired.json"),
            motion_native_passthrough=True,
        )
        await bridge.reconcile()

        assert self._written(bus) == {"enable_motion_score": "0"}

    async def test_native_passthrough_leaves_scoring_on_for_uncalibrated_switch(
        self, tmp_path: Path, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        """Turning scoring off on an uncalibrated switch would gate its motion off for good."""
        from brilliant_mqtt.desired_state import DesiredState

        device = self._set(mesh_load_with_motion, enable_motion_score="1")  # low=20
        bus = FakeBus([device])
        bridge = Bridge(
            bus,
            FakeMqtt(),
            MESH_PANEL,
            include=_is_mesh,
            desired=DesiredState(tmp_path / "desired.json"),
            motion_native_passthrough=True,
        )
        await bridge.reconcile()

        assert "enable_motion_score" not in self._written(bus)

    async def test_default_thresholds_are_asserted_but_never_persisted(
        self, tmp_path: Path, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        """Defaults are config, not user intent: unsetting the env vars must stop them."""
        from brilliant_mqtt.desired_state import DesiredState

        ds = DesiredState(tmp_path / "desired.json")
        bus = FakeBus([mesh_load_with_motion])
        bridge = Bridge(
            bus,
            FakeMqtt(),
            MESH_PANEL,
            include=_is_mesh,
            desired=ds,
            motion_native_passthrough=True,
            motion_default_high_threshold=65,
            motion_default_low_threshold=65,
        )
        await bridge.reconcile()

        assert self._written(bus) == {
            "motion_high_threshold": "65",
            "motion_low_threshold": "65",
        }
        assert ds.wanted(MESH_PID) == {}
        assert not (tmp_path / "desired.json").exists()

    async def test_recorded_user_intent_overrides_motion_defaults(
        self, tmp_path: Path, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        from brilliant_mqtt.desired_state import DesiredState

        ds = DesiredState(tmp_path / "desired.json")
        ds.record(MESH_PID, "enable_motion_score", "1")
        ds.record(MESH_PID, "motion_low_threshold", "80")
        device = self._set(
            mesh_load_with_motion,
            enable_motion_score="1",
            motion_high_threshold="90",
            motion_low_threshold="80",
        )
        bus = FakeBus([device])
        bridge = Bridge(
            bus,
            FakeMqtt(),
            MESH_PANEL,
            include=_is_mesh,
            desired=ds,
            motion_native_passthrough=True,
            motion_default_low_threshold=65,
        )
        await bridge.reconcile()

        assert self._written(bus) == {}

    async def test_native_passthrough_state_payload_exposes_motion_when_calibrated(
        self, mesh_load_with_motion: BrilliantDevice
    ) -> None:
        mesh_load_with_motion.variables["motion_high_threshold"] = Variable(
            "motion_high_threshold", "65"
        )
        mesh_load_with_motion.variables["motion_low_threshold"] = Variable(
            "motion_low_threshold", "65"
        )
        bus = FakeBus([mesh_load_with_motion])
        mqtt = FakeMqtt()
        bridge = Bridge(
            bus,
            mqtt,
            MESH_PANEL,
            include=_is_mesh,
            motion_native_passthrough=True,
        )
        await bridge.reconcile()

        states = [p for p in mqtt.published if p[0] == f"brilliant/{MESH_PANEL}/{MESH_PID}/state"]
        assert len(states) == 1
        payload = json.loads(states[0][1])
        assert payload["motion"] is True
        assert payload["enable_motion_score"] is False
