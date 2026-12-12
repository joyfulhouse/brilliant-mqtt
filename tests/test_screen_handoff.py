"""Offline contract between the helper, panel bridge and retained broker state."""

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import pytest
from jinja2 import Template

from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.desired_state import DesiredState
from brilliant_mqtt.model import BrilliantDevice, DeviceKind, Variable
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from brilliant_mqtt.screen_handoff import ScreenHooks
from tests.fakes import FakeBus, FakeMqtt

ROOT = "brilliant/office"
PLUGIN = f"{ROOT}/plugins/ha_kiosk"
CONFIG = "homeassistant/switch/brilliant_office_hw_screen_on/config"
NATIVE = f"{ROOT}/hw/set_screen_on"
NOW = 1800000000
STAMP = NOW * 1_000_000


def device(pid: str, kind: DeviceKind, **variables: str) -> BrilliantDevice:
    return BrilliantDevice(
        device_id="panel",
        peripheral_id=pid,
        kind=kind,
        name=pid,
        variables={key: Variable(key, value, True) for key, value in variables.items()},
    )


HW = device(
    "hw", DeviceKind.HARDWARE, screen_on="1", screen_brightness="7", muted="0", cpu_temperature="61"
)
DEVICES = (
    HW,
    device("ui", DeviceKind.UI, enable_night_mode="1", child_lock_enabled="0"),
    device("art", DeviceKind.ART_CONFIG, on="1", display_time_date="0"),
    device(
        "wake",
        DeviceKind.MOTION_CONFIG,
        trigger_screen="1",
        trigger_screen_off="1",
        trigger_screen_off_timeout_sec="60",
    ),
    device("lamp", DeviceKind.LIGHT, on="0", intensity="30", max_intensity_value="100"),
    device("motion", DeviceKind.BINARY_SENSOR, movement_detected="1", lux="12.5"),
)
OBSERVED: dict[str, bool | int] = {
    "screen_on": False,
    "screen_brightness": 9,
    "enable_night_mode": False,
    "screensaver_on": False,
    "trigger_screen": True,
    "trigger_screen_off": False,
    "trigger_screen_off_timeout_sec": 120,
}


class Broker(FakeMqtt):
    def __init__(self) -> None:
        super().__init__()
        self.retained: dict[str, str] = {}
        self.fail = ""
        self.pause = ""
        self.entered = asyncio.Event()
        self.resume = asyncio.Event()

    async def publish(self, topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if self.pause == topic:
            self.entered.set()
            await self.resume.wait()
        if self.fail == topic:
            raise OSError("offline")
        await super().publish(topic, payload, retain, qos)
        if retain:
            if payload:
                self.retained[topic] = payload
            else:
                self.retained.pop(topic, None)

    def state(self, pid: str) -> dict[str, object]:
        return dict(json.loads(self.retained[f"{ROOT}/{pid}/state"]))


class Rig:
    def __init__(
        self,
        *,
        desired: DesiredState | None = None,
        floor: int = 0,
        ledger: RetainedTopicLedger | None = None,
    ) -> None:
        self.bus = FakeBus(list(DEVICES))
        self.mqtt = Broker()
        self.lost: list[int] = []
        self.sent: list[tuple[int, str, str]] = []
        self.valid = True
        self.started = asyncio.Event()
        self.finish = asyncio.Event()
        self.finish.set()
        hooks = ScreenHooks(
            DEVICES, floor, lambda owner, generation: self.valid, self.send, self.lost.append
        )
        self.bridge = Bridge(
            self.bus,
            self.mqtt,
            "office",
            desired=desired,
            reconcile_min_write_spacing_s=0,
            screen_hooks=hooks,
            wall_clock=lambda: NOW,
            owned_topics=ledger,
        )
        assert self.bridge.screen
        self.screen = self.bridge.screen

    async def send(self, generation: int, key: str, value: str) -> None:
        self.started.set()
        await self.finish.wait()
        self.sent.append((generation, key, value))

    async def start(self) -> None:
        await self.bridge.reconcile()
        assert await self.screen.fence(1)
        assert await self.screen.route_stock(1)


async def test_default_off_native_routes_are_unchanged() -> None:
    mqtt = Broker()
    bus = FakeBus(list(DEVICES))
    bridge = Bridge(bus, mqtt, "office")
    assert bridge.screen is None
    await bridge.reconcile()
    assert "command_template" not in json.loads(mqtt.retained[CONFIG])
    assert mqtt.state("hw")["screen_on"] is True
    await mqtt.inject(NATIVE, "OFF")
    assert bus.commands == [("panel", "hw", [VarSet("screen_on", "0")])]
    assert not any("plugins/" in topic for topic in mqtt.retained)


async def test_explicit_handoff_is_screen_only_and_reversible() -> None:
    rig = Rig()
    mqtt = rig.mqtt
    await rig.bridge.reconcile()
    await mqtt.inject(f"{PLUGIN}/kiosk_state", "active", retained=True)
    assert CONFIG not in mqtt.retained and NATIVE not in mqtt.subscriptions
    assert rig.screen.owner is None
    with pytest.raises(ValueError):
        await rig.screen.route_kiosk(0, OBSERVED)
    assert await rig.screen.fence(1)
    assert await rig.screen.route_stock(1)
    original = set(mqtt.retained)
    await mqtt.inject(NATIVE, f"1:{STAMP}:OFF")
    assert rig.bus.commands.pop() == ("panel", "hw", [VarSet("screen_on", "0")])
    assert mqtt.state("hw")["screen_on"] is False
    mqtt.retained[NATIVE] = "ON"
    assert await rig.screen.fence(2)
    assert NATIVE in mqtt.unsubscriptions
    assert not {CONFIG, NATIVE, f"{ROOT}/art/state", f"{ROOT}/wake/state"} & mqtt.retained.keys()
    assert mqtt.state("hw") == {"muted": False, "cpu_temperature": 61.0}
    assert mqtt.state("ui") == {"child_lock_enabled": False}
    await mqtt.inject(NATIVE, f"1:{STAMP}:ON")
    await rig.screen.route_kiosk(2, OBSERVED)
    await rig.bridge.poll_once()
    await rig.bus.emit(HW)
    await rig.bridge.reconcile()
    assert not rig.bus.commands
    assert mqtt.state("motion")["motion"] is True
    assert mqtt.state("lamp")["state"] == "OFF"
    assert "screen_on" not in mqtt.state("hw")
    assert mqtt.state("plugins/ha_kiosk") == OBSERVED
    assert set(mqtt.retained) - original == {f"{PLUGIN}/state"}
    assert {topic for topic in mqtt.subscriptions if topic.startswith(PLUGIN)} == {
        f"{PLUGIN}/set_{key}" for key in OBSERVED
    }
    config = json.loads(mqtt.retained[CONFIG])
    assert config["state_topic"] == f"{PLUGIN}/state"
    assert config["command_topic"] == f"{PLUGIN}/set_screen_on"
    assert config["unique_id"] == "brilliant_office_hw_screen_on"
    await mqtt.inject(f"{ROOT}/hw/set_muted", "ON")
    await mqtt.inject(f"{ROOT}/lamp/set", '{"state":"ON"}')
    assert [row[1] for row in rig.bus.commands] == ["hw", "lamp"]
    assert "screen_on" not in mqtt.state("hw")
    assert await rig.screen.fence(3)
    assert f"{PLUGIN}/state" not in mqtt.retained and CONFIG not in mqtt.retained
    assert await rig.screen.route_stock(3)
    assert set(mqtt.retained) == original
    assert mqtt.state("art") == {"screensaver_on": True, "display_time_date": False}
    assert mqtt.state("hw")["screen_brightness"] == 7
    assert NATIVE in mqtt.subscriptions
    assert not any(topic.startswith(PLUGIN) for topic in mqtt.subscriptions)
    await mqtt.inject(NATIVE, f"1:{STAMP}:ON")
    await mqtt.inject(f"{PLUGIN}/set_screen_on", f"2:{STAMP}:ON")
    assert len(rig.bus.commands) == 2 and not rig.sent


async def test_issued_timestamp_generation_and_lease_guard_helper_commands() -> None:
    rig = Rig()
    await rig.start()
    assert await rig.screen.fence(2)
    await rig.screen.route_kiosk(2, OBSERVED)
    topic = f"{PLUGIN}/set_screen_on"
    for bad in ("ON", f"1:{STAMP}:ON", f"2:{STAMP + 1}:ON", f"2:{STAMP - 6000000}:ON", "2:x:ON"):
        await rig.mqtt.inject(topic, bad)
    await rig.mqtt.inject(topic, f"2:{STAMP}:ON", retained=True)
    await rig.mqtt.inject(f"{PLUGIN}/set_screen_brightness", f"2:{STAMP}:99")
    assert not rig.sent
    template = Template(json.loads(rig.mqtt.retained[CONFIG])["command_template"])
    command = template.render(value="ON", now=lambda: datetime.fromtimestamp(NOW, timezone.utc))
    for _ in range(2):
        await rig.mqtt.inject(topic, command)
    await rig.mqtt.inject(f"{PLUGIN}/set_screen_brightness", f"2:{STAMP}:12.0")
    assert rig.sent == [(2, "screen_on", "1"), (2, "screen_brightness", "12")]
    assert rig.mqtt.state("plugins/ha_kiosk") == OBSERVED
    await rig.screen.observe(2, {**OBSERVED, "screen_on": True})
    assert rig.mqtt.state("plugins/ha_kiosk")["screen_on"] is True
    with pytest.raises(ValueError):
        await rig.screen.observe(1, OBSERVED)
    with pytest.raises(ValueError):
        await rig.screen.observe(2, {**OBSERVED, "motion": True})
    rig.valid = False
    await rig.mqtt.inject(f"{PLUGIN}/set_screensaver_on", f"2:{STAMP}:ON")
    rig.valid = True
    await rig.bridge.reconcile()
    assert rig.screen.owner is None and len(rig.sent) == 2
    with pytest.raises(ValueError):
        await rig.screen.route_kiosk(2, OBSERVED)


async def test_fence_waits_for_detached_desired_rpc(tmp_path: Path) -> None:
    desired = DesiredState(tmp_path / "wanted.json")
    desired.record("art", "on", "0")
    rig = Rig(desired=desired)
    await rig.start()
    assert not rig.bus.commands
    rig.bus.set_variables_error = asyncio.TimeoutError()
    await rig.bridge.poll_once()
    (ticket,) = rig.bus.detached_tickets
    transition = asyncio.create_task(rig.screen.fence(2))
    await asyncio.sleep(0)
    assert rig.screen.owner is None and not transition.done()
    with pytest.raises(ValueError):
        await rig.screen.route_kiosk(2, OBSERVED)
    ticket.mark_settled("done")
    assert await transition
    await rig.screen.route_kiosk(2, OBSERVED)
    rig.bus.set_variables_error = None
    desired.record("hw", "screen_on", "0")
    desired.record("hw", "muted", "1")
    await rig.bridge.poll_once()
    assert rig.bus.commands == [("panel", "hw", [VarSet("muted", "1")])]
    assert "screen_on" not in rig.mqtt.state("hw")


async def test_cancelled_waiter_does_not_release_kiosk_before_settlement() -> None:
    rig = Rig()
    await rig.start()
    assert await rig.screen.fence(2)
    await rig.screen.route_kiosk(2, OBSERVED)
    rig.finish.clear()
    waiter = asyncio.create_task(rig.mqtt.inject(f"{PLUGIN}/set_screen_on", f"2:{STAMP}:ON"))
    await rig.started.wait()
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    fence = asyncio.create_task(rig.screen.fence(3))
    await asyncio.sleep(0)
    assert not fence.done()
    rig.finish.set()
    assert await fence
    assert await rig.screen.route_stock(3)


async def test_fence_orders_tombstones_after_inflight_observation() -> None:
    rig = Rig()
    await rig.start()
    assert await rig.screen.fence(2)
    await rig.screen.route_kiosk(2, OBSERVED)
    rig.mqtt.pause = f"{PLUGIN}/state"
    pending = asyncio.create_task(rig.screen.observe(2, OBSERVED))
    await rig.mqtt.entered.wait()
    fence = asyncio.create_task(rig.screen.fence(3))
    await asyncio.sleep(0)
    assert rig.screen.owner is None and not fence.done()
    rig.mqtt.resume.set()
    await pending
    assert await fence
    assert rig.mqtt.pause not in rig.mqtt.retained


async def test_disconnect_invalidates_session_and_recovery_replays_saved_inventory(
    tmp_path: Path,
) -> None:
    path = tmp_path / "ledger.json"
    ledger = RetainedTopicLedger("office", path)
    await ledger.async_load()
    rig = Rig(ledger=ledger)
    await rig.start()
    assert await rig.screen.fence(2)
    await rig.screen.route_kiosk(2, OBSERVED)
    assert CONFIG in ledger.topics
    rig.mqtt.drop_connection()
    assert rig.screen.owner is None and rig.lost == [2]
    await rig.mqtt.inject(f"{PLUGIN}/set_screen_on", f"2:{STAMP}:ON")
    assert not rig.sent
    assert not await rig.screen.fence(3)
    assert not await rig.screen.route_stock(3)
    recovered = RetainedTopicLedger("office", path)
    await recovered.async_load()
    fresh = Rig(floor=3, ledger=recovered)
    fresh.mqtt.retained.update(rig.mqtt.retained)
    await fresh.bridge.reconcile()
    assert fresh.screen.owner is None
    with pytest.raises(ValueError):
        await fresh.screen.fence(3)
    assert await fresh.screen.fence(4)
    assert CONFIG not in recovered.topics
    assert await fresh.screen.route_stock(4)
    assert CONFIG in recovered.topics
    assert f"{PLUGIN}/state" not in fresh.mqtt.retained
    assert json.loads(fresh.mqtt.retained[CONFIG])["command_topic"] == NATIVE


async def test_failed_cleanup_cannot_commit_or_resurrect_on_reconcile() -> None:
    rig = Rig()
    await rig.start()
    rig.mqtt.fail = CONFIG
    assert not await rig.screen.fence(2)
    with pytest.raises(RuntimeError):
        await rig.screen.route_kiosk(2, OBSERVED)
    rig.mqtt.fail = ""
    await rig.bridge.reconcile()
    assert rig.screen.owner is None
    assert await rig.screen.fence(3)
    assert await rig.screen.route_stock(3)
    await rig.bus.emit(replace(HW, device_id="other"))
    await rig.mqtt.inject(NATIVE, f"3:{STAMP}:ON")
    assert not rig.bus.commands


async def test_retyped_art_never_accepts_screen_command_as_a_load_write() -> None:
    rig = Rig()
    await rig.start()
    await rig.bus.emit(device("art", DeviceKind.SWITCH, on="0"))
    await rig.mqtt.inject(f"{ROOT}/art/set_on", f"1:{STAMP}:ON")
    assert not rig.bus.commands


async def test_broker_drop_during_commit_cannot_reopen_routes() -> None:
    rig = Rig()
    await rig.start()
    assert await rig.screen.fence(2)
    rig.mqtt.pause = CONFIG
    route = asyncio.create_task(rig.screen.route_kiosk(2, OBSERVED))
    await rig.mqtt.entered.wait()
    rig.mqtt.drop_connection()
    assert rig.lost == [2]
    rig.mqtt.resume.set()
    with pytest.raises(RuntimeError):
        await route
    assert not any(topic.startswith(PLUGIN) for topic in rig.mqtt.subscriptions)
    assert rig.screen.owner is None
    assert not await rig.screen.fence(3)
    assert not await rig.screen.route_stock(3)


async def test_fence_drains_detached_native_command_and_rejects_queued_replay() -> None:
    rig = Rig()
    await rig.start()
    rig.bus.set_variables_error = asyncio.TimeoutError()
    with pytest.raises(asyncio.TimeoutError):
        await rig.mqtt.inject(NATIVE, f"1:{STAMP}:OFF")
    transition = asyncio.create_task(rig.screen.fence(2))
    await asyncio.sleep(0)
    assert not transition.done()
    rig.bus.set_variables_error = None
    await rig.mqtt.inject(NATIVE, f"1:{STAMP}:ON")
    rig.bus.detached_tickets[0].mark_settled("late")
    assert await transition
    assert await rig.screen.route_stock(2)
    await rig.mqtt.inject(NATIVE, f"1:{STAMP}:ON")
    await rig.mqtt.inject(NATIVE, f"2:{STAMP}:ON", retained=True)
    assert not rig.bus.commands
    await rig.mqtt.inject(NATIVE, f"2:{STAMP}:ON")
    assert rig.bus.commands == [("panel", "hw", [VarSet("screen_on", "1")])]


async def test_changed_native_inventory_on_reconcile_fails_closed_without_breaking_bridge() -> None:
    rig = Rig()
    await rig.start()
    variables = {key: value for key, value in HW.variables.items() if key != "screen_brightness"}
    rig.bus.set_devices([replace(HW, variables=variables), *DEVICES[1:]])
    await rig.bridge.reconcile()
    assert rig.screen.owner is None
    await rig.mqtt.inject(NATIVE, f"1:{STAMP}:OFF")
    await rig.mqtt.inject(f"{ROOT}/lamp/set", '{"state":"ON"}')
    assert [row[1] for row in rig.bus.commands] == ["lamp"]
    rig.bus.set_devices(list(DEVICES))
    await rig.bridge.reconcile()
    assert await rig.screen.fence(2)
    assert await rig.screen.route_stock(2)


async def test_fence_before_first_reconcile_never_publishes_saved_inventory_as_state() -> None:
    rig = Rig()
    live = replace(HW, variables={**HW.variables, "muted": Variable("muted", "1", True)})
    rig.bus.set_devices([live, *DEVICES[1:]])
    assert await rig.screen.fence(1)
    assert f"{ROOT}/hw/state" not in rig.mqtt.retained
    await rig.bridge.reconcile()
    assert rig.mqtt.state("hw")["muted"] is True and "screen_on" not in rig.mqtt.state("hw")
    assert await rig.screen.fence(2)
    assert await rig.screen.route_stock(2)
    assert rig.mqtt.state("hw")["muted"] is True and rig.mqtt.state("hw")["screen_on"] is True
