"""Reduced A2 aggregate boundaries, using synthetic native wire fixtures."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.desired_state import DesiredState
from brilliant_mqtt.model import BrilliantDevice
from brilliant_mqtt.protocols import CommandSubscribeError
from brilliant_mqtt.virtual_sliders import encode_slider_config
from brilliant_mqtt.write_admission import WriteCancelled
from tests.fakes import _RawDevice, _RawPeripheral, _RawVariable
from tests.test_mesh_capacity_removal import _inventory, _load, _report, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig
from tests.test_mesh_retirement_review import _delete_device


async def _push(rig: _Rig, reports: list[SimpleNamespace]) -> None:
    await rig.harness.observers[0].handle_notification(
        notification=SimpleNamespace(
            updated_device=rig.raw, deleted=False, modified_peripherals=reports
        )
    )


async def _write(rig: _Rig, pid: str = "load") -> bool:
    variable = "slider_config" if pid.startswith("switch_config:") else "on"
    value = encode_slider_config("own-device", "v") if variable == "slider_config" else "0"
    try:
        await rig.adapter.set_variables("ble_mesh", pid, [VarSet(variable, value)])
    except WriteCancelled:
        return False
    return True


async def _revoke(rig: _Rig, cause: str) -> None:
    if cause == "overflow":
        rig.raw.peripherals = _inventory(257)
        await _push(rig, [])
    elif cause == "whole_device":
        await _delete_device(rig)
    else:
        device = replace(rig.bridge._devices["load"], capture_provenance=None)
        await rig.bridge._on_change(device)


@pytest.mark.parametrize("kind", (20, 27, 42))
async def test_cumulative_raw_members_include_entityless_infrastructure(
    capacity_rig: _Rig, kind: int
) -> None:
    rig = capacity_rig
    for index in range(254):
        pid = f"member-{index}"
        raw = _load()
        raw.peripheral_type = kind
        report = _report(pid)
        report.peripheral_type = kind
        rig.raw.peripherals = {pid: raw}
        await rig.notify([report])
    assert rig.availability()[-1] == "online"
    assert await _write(rig)
    assert rig.harness.write_starts == ["ble_mesh"]
    touches: list[str] = []

    class Counted(_RawVariable):
        def __getattribute__(self, name: str) -> Any:
            if name in ("value", "externally_settable", "timestamp"):
                touches.append(name)
            return super().__getattribute__(name)

    last = _load()
    last.peripheral_type = kind
    last.variables = {"on": Counted("1")}
    rig.raw.peripherals = {"last": last}
    report = _report("last")
    report.peripheral_type = kind
    await rig.notify([report])
    assert touches == []
    assert rig.availability()[-1] == "offline"
    assert not rig.bridge._devices
    assert not await _write(rig)
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("gate", ("own-device", "ble_mesh"))
@pytest.mark.parametrize("tier", ("healthy", "recovery"))
async def test_full_read_closes_native_admission_before_first_await_through_delivery(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, gate: str, tier: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    infrastructure = _load()
    infrastructure.peripheral_type = 20
    infrastructure.variables = {
        "slider_config": _RawVariable(encode_slider_config("ble_mesh", "test"))
    }
    rig.raw.peripherals["switch_config:test"] = infrastructure
    if tier == "recovery":
        await _revoke(rig, "missing_sequence")
        await rig.drain()
    offset = len(rig.mqtt.published)
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.harness.observers[0].get_device

    async def read(device_id: str) -> _RawDevice:
        if device_id == gate:
            entered.set()
            await release.wait()
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    pending = asyncio.create_task(rig.adapter.get_all())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        during = await _write(rig)
        starts = list(rig.harness.write_starts)
        assert not await _write(rig, "new")
        assert not await _write(rig, "switch_config:test")
        assert rig.harness.write_starts == starts
        if tier == "healthy":
            assert rig.bridge._mesh_availability == rig.availability()[-1] == "online"
    finally:
        release.set()
    devices = await asyncio.wait_for(pending, 2)
    before_delivery = await _write(rig)
    starts = list(rig.harness.write_starts)
    assert not await _write(rig, "new")
    assert not await _write(rig, "switch_config:test")
    assert rig.harness.write_starts == starts
    await rig.bridge.poll_once(devices)
    await rig.drain()
    if tier == "recovery":
        assert not during
        assert not before_delivery
        assert rig.harness.write_starts == []
    else:
        assert during
        assert before_delivery
        assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]
        assert "offline" not in rig.availability(offset)
        assert rig.bridge._mesh_availability == rig.availability()[-1] == "online"
    assert await _write(rig)
    assert rig.harness.write_starts == ["ble_mesh"] * (3 if tier == "healthy" else 1)


async def test_suspended_complete_delivery_reserves_capacity_before_broker_await(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals.update(_inventory(254))
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish
    touches: list[str] = []
    offset = len(rig.mqtt.published)

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic.endswith("/brilliant_mesh_load/config") and payload:
            entered.set()
            await release.wait()
        await original(topic, payload, retain, qos)

    class Counted(_RawVariable):
        def __getattribute__(self, name: str) -> Any:
            if name == "value":
                touches.append(name)
            return super().__getattribute__(name)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    active = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert len(rig.bridge._tracked_mesh_ids()) == 256
        assert rig.bridge._mesh_availability == rig.availability()[-1] == "online"
        assert "offline" not in rig.availability(offset)
        assert await _write(rig)
        assert not await _write(rig, "load-0")
        assert rig.harness.write_starts == ["ble_mesh"]
        late = _load()
        late.variables = {"on": Counted("1")}
        rig.raw.peripherals = {"late": late}
        assert not await _write(rig, "late")
        assert rig.harness.write_starts == ["ble_mesh"]
        await _push(rig, [_report("late")])
    finally:
        release.set()
        await asyncio.wait_for(active, 2)
    await rig.drain()
    assert touches == []
    assert not rig.bridge._by_cmd_topic
    assert rig.availability()[-1] == "offline"
    assert not await _write(rig)
    assert rig.harness.write_starts == ["ble_mesh"]
    assert not rig.bridge._mesh_feedback_tasks


@pytest.mark.parametrize(
    "tier,stage",
    [
        ("recovery", "online"),
        ("recovery", "config"),
        ("recovery", "subscribe"),
        ("healthy", "config"),
        ("healthy", "subscribe"),
    ],
)
@pytest.mark.parametrize("pid", ("load", "switch_config:test"))
async def test_full_delivery_keeps_all_native_writers_closed_until_settled(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, tier: str, stage: str, pid: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    infrastructure = _load()
    infrastructure.peripheral_type = 20
    infrastructure.variables = {
        "slider_config": _RawVariable(encode_slider_config("ble_mesh", "test"))
    }
    rig.raw.peripherals["switch_config:test"] = infrastructure
    rig.raw.peripherals["new"] = _load()
    # Force a real subscription await on this delivery too.
    rig.bridge._subscribed.discard("brilliant/mesh/load/set")
    if tier == "recovery":
        await _revoke(rig, "missing_sequence")
        await rig.drain()
    offset = len(rig.mqtt.published)
    entered, release = asyncio.Event(), asyncio.Event()
    original_publish, original_subscribe = rig.mqtt.publish, rig.mqtt.subscribe

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if (stage == "online" and topic.endswith("/availability") and payload == "online") or (
            stage == "config" and topic.endswith("/brilliant_mesh_load/config")
        ):
            entered.set()
            await release.wait()
        await original_publish(topic, payload, retain, qos)

    async def subscribe(topic: str) -> None:
        if stage == "subscribe" and topic == "brilliant/mesh/load/set":
            entered.set()
            await release.wait()
        await original_subscribe(topic)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    monkeypatch.setattr(rig.mqtt, "subscribe", subscribe)
    delivery = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        during = await _write(rig, pid)
        starts = list(rig.harness.write_starts)
        assert not await _write(rig, "new")
        assert rig.harness.write_starts == starts
        if tier == "healthy":
            assert rig.bridge._mesh_availability == rig.availability()[-1] == "online"
    finally:
        release.set()
        await asyncio.wait_for(delivery, 2)
    await rig.drain()
    if tier == "healthy" and pid == "load":
        assert during
        assert starts == ["ble_mesh"]
    else:
        assert not during
        assert starts == []
    if tier == "healthy":
        assert "offline" not in rig.availability(offset)
        assert rig.bridge._mesh_availability == rig.availability()[-1] == "online"
    assert await _write(rig, pid)
    if tier == "healthy" and pid == "load":
        assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]
    else:
        assert rig.harness.write_starts == ["ble_mesh"]


async def test_complete_delivery_refuses_fitting_partial_push_before_fields(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish
    touches: list[str] = []
    offset = len(rig.mqtt.published)

    class CountedPeripheral(_RawPeripheral):
        def __getattribute__(self, name: str) -> Any:
            if name == "variables":
                touches.append("raw.variables")
            return super().__getattribute__(name)

    class CountedReport(SimpleNamespace):
        def __getattribute__(self, name: str) -> Any:
            if name == "modified_variables":
                touches.append("report.modified_variables")
            return super().__getattribute__(name)

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic.endswith("/brilliant_mesh_load/config") and payload:
            entered.set()
            await release.wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    delivery = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert rig.bridge._mesh_availability == rig.availability()[-1] == "online"
        assert await _write(rig)
        assert rig.harness.write_starts == ["ble_mesh"]
        candidate = CountedPeripheral()
        candidate.peripheral_type = 27
        report = CountedReport(**vars(_report("new")))
        rig.raw.peripherals = {"new": candidate}
        touches.clear()
        assert not await _write(rig, "new")
        assert rig.harness.write_starts == ["ble_mesh"]
        await _push(rig, [report])
        await asyncio.sleep(0)
        before_finish = list(touches)
    finally:
        release.set()
        await asyncio.wait_for(delivery, 2)
    await rig.drain()
    assert before_finish == []
    assert touches == []
    assert "new" not in rig.bridge._devices
    assert "brilliant/mesh/new/set" not in rig.bridge._by_cmd_topic
    assert "offline" not in rig.availability(offset)
    assert rig.bridge._mesh_availability == rig.availability()[-1] == "online"
    assert rig.harness.write_starts == ["ble_mesh"]
    assert not rig.bridge._mesh_feedback_tasks


async def test_zero_tracked_overflow_fences_an_older_inflight_read(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await rig.bridge.withdraw()
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.harness.observers[0].get_device

    async def read(device_id: str) -> _RawDevice:
        if device_id == "ble_mesh":
            entered.set()
            await release.wait()
            return _RawDevice(device_id, {"old": _load()})
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    active = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await _revoke(rig, "overflow")
        await rig.drain()
    finally:
        release.set()
        await asyncio.wait_for(active, 2)
    await rig.mqtt.inject("brilliant/mesh/old/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == []
    assert rig.availability()[-1] == "offline"


@pytest.mark.parametrize("cause", ("overflow", "whole_device", "missing_sequence"))
async def test_empty_cannot_recover_fault_but_new_nonempty_settled_read_can(
    capacity_rig: _Rig, cause: str
) -> None:
    rig = capacity_rig
    fitting = dict(rig.raw.peripherals or {})
    await _revoke(rig, cause)
    await rig.drain()
    rig.raw.peripherals = {}
    await rig.bridge.reconcile()
    assert not await _write(rig)
    assert rig.harness.write_starts == []
    rig.raw.peripherals = fitting
    await rig.bridge.reconcile()
    await rig.drain()
    assert await _write(rig)
    assert rig.availability()[-1] == "online"


@pytest.mark.parametrize("failure", ("error", "missing"))
async def test_failed_aggregate_cannot_be_recovered_by_empty_inventory(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    rig = capacity_rig
    original = rig.harness.observers[0].get_device
    fitting = rig.raw.peripherals

    async def read(device_id: str) -> _RawDevice | None:
        if device_id == "ble_mesh":
            if failure == "error":
                raise RuntimeError("synthetic read failure")
            return None
        result = await original(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", read)
    if failure == "error":
        with pytest.raises(RuntimeError, match="synthetic read failure"):
            await rig.bridge.poll_once()
    else:
        await rig.bridge.poll_once()
    assert not await _write(rig)
    monkeypatch.setattr(rig.harness.observers[0], "get_device", original)
    rig.raw.peripherals = {}
    await rig.bridge.poll_once()
    assert not await _write(rig)
    rig.raw.peripherals = fitting
    await rig.bridge.poll_once()
    assert await _write(rig)


@pytest.mark.parametrize("evidence", ("peripheral_deletion", "complete_absence"))
async def test_per_member_removal_is_deferred_and_preserves_existing_binding(
    capacity_rig: _Rig, evidence: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals.pop("load")
    if evidence == "peripheral_deletion":
        await rig.notify([_report("load", deleted=True)])
    else:
        await rig.bridge.reconcile()
    assert "load" in rig.bridge._devices
    assert "brilliant/mesh/load/set" in rig.mqtt.subscriptions
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("cause", ("overflow", "whole_device"))
async def test_pending_cleanup_keeps_mesh_closed_without_blocking_poll(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, cause: str
) -> None:
    rig = capacity_rig
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.unsubscribe

    async def unsubscribe(topic: str) -> None:
        if topic == "brilliant/mesh/load/set":
            entered.set()
            await release.wait()
        await original(topic)

    monkeypatch.setattr(rig.mqtt, "unsubscribe", unsubscribe)
    await _revoke(rig, cause)
    await asyncio.wait_for(entered.wait(), 2)
    rig.raw.peripherals = {"replacement": _load()}
    poll = asyncio.create_task(rig.bridge.poll_once())
    try:
        done, _ = await asyncio.wait({poll}, timeout=0.1)
        assert done, "mesh cleanup stalled the shared poll/election caller"
        assert not await _write(rig, "replacement")
        assert not rig.bridge._by_cmd_topic
    finally:
        release.set()
        await asyncio.wait_for(poll, 2)
        await rig.drain()


@pytest.mark.parametrize("cause", ("overflow", "whole_device"))
@pytest.mark.parametrize("change", ("missing_aux", "type"))
async def test_whole_mesh_cleanup_tombstones_historical_discovery(
    capacity_rig: _Rig, cause: str, change: str
) -> None:
    rig = capacity_rig
    original = {
        topic
        for topic, payload, _ in rig.mqtt.published
        if topic.endswith("/config") and "mesh_load" in topic and payload
    }
    assert rig.raw.peripherals is not None
    if change == "missing_aux":
        rig.raw.peripherals["load"].variables.pop("enable_motion_score")
    else:
        rig.raw.peripherals["load"].peripheral_type = 46
    await rig.bridge.reconcile()
    await _revoke(rig, cause)
    await rig.drain()
    retained = {topic: payload for topic, payload, _ in rig.mqtt.published}
    assert original and all(retained[topic] == "" for topic in original)


@pytest.mark.parametrize("cause", ("overflow", "whole_device"))
async def test_whole_mesh_cleanup_tombstones_historical_motion_lux(
    capacity_rig: _Rig, cause: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    sensor = rig.raw.peripherals["load"]
    sensor.peripheral_type = 5
    sensor.variables = {"movement_detected": _RawVariable("0"), "lux": _RawVariable("34")}
    await rig.bridge.reconcile()
    topic = "homeassistant/sensor/brilliant_mesh_load_lux/config"
    assert any(target == topic and payload for target, payload, _ in rig.mqtt.published)
    sensor.variables.pop("lux")
    await rig.bridge.reconcile()
    await _revoke(rig, cause)
    await rig.drain()
    retained = {target: payload for target, payload, _ in rig.mqtt.published}
    assert retained[topic] == ""


async def test_installed_subscribe_debt_survives_failed_cleanup_and_withdrawal(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    entered = asyncio.Event()
    topic = "brilliant/mesh/new/set"
    original_sub, original_unsub = rig.mqtt.subscribe, rig.mqtt.unsubscribe
    attempts: list[str] = []

    async def subscribe(target: str) -> None:
        await original_sub(target)
        if target == topic:
            entered.set()
            await asyncio.Event().wait()

    async def unsubscribe(target: str) -> None:
        if target == topic:
            attempts.append(target)
            if len(attempts) == 1:
                raise RuntimeError("synthetic first unsubscribe failure")
        await original_unsub(target)

    monkeypatch.setattr(rig.mqtt, "subscribe", subscribe)
    monkeypatch.setattr(rig.mqtt, "unsubscribe", unsubscribe)
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    active = asyncio.create_task(rig.bridge.reconcile())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        await _delete_device(rig)
        await asyncio.wait_for(active, 2)
        await rig.drain()
        assert attempts == [topic]
        await rig.bridge.withdraw()
        rig.raw.peripherals.pop("new")
        await rig.bridge.reconcile()
        await rig.drain()
        await rig.bridge.reconcile()
        assert len(attempts) >= 2
        assert topic not in rig.mqtt.subscriptions
    finally:
        active.cancel()
        await asyncio.gather(active, return_exceptions=True)


@pytest.mark.parametrize("failure", (CommandSubscribeError, RuntimeError))
async def test_failed_mesh_subscribe_retries_on_next_healthy_reconcile(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, failure: type[Exception]
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    topic = "brilliant/mesh/new/set"
    original = rig.mqtt.subscribe
    attempts: list[str] = []

    async def subscribe(target: str) -> None:
        attempts.append(target)
        if target == topic and attempts.count(topic) == 1:
            raise failure("synthetic mesh subscribe failure")
        await original(target)

    monkeypatch.setattr(rig.mqtt, "subscribe", subscribe)
    with pytest.raises(failure, match="synthetic mesh subscribe failure"):
        await rig.bridge.reconcile()
    assert topic in rig.bridge._by_cmd_topic
    assert topic not in rig.mqtt.subscriptions
    await rig.bridge.reconcile()
    assert attempts.count(topic) == 2
    assert topic in rig.mqtt.subscriptions
    await rig.mqtt.inject(topic, '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]


async def test_new_leadership_reasserts_offline_despite_previous_term_cache(
    capacity_rig: _Rig,
) -> None:
    rig = capacity_rig
    await _revoke(rig, "overflow")
    await rig.drain()
    await rig.bridge.withdraw()
    await rig.mqtt.publish("brilliant/mesh/availability", "online", retain=True)
    await rig.bridge.reconcile()
    await rig.drain()
    assert rig.availability()[-1] == "offline"
    assert not await _write(rig)


async def test_withdraw_reclaims_maintenance_caches_for_forgotten_bindings(
    capacity_rig: _Rig, tmp_path: Path
) -> None:
    rig = capacity_rig
    desired = DesiredState(tmp_path / "desired.json")
    rig.bridge._desired = desired
    rig.bridge._reconcile_min_write_spacing_s = 0
    for index in range(257):
        pid = f"replacement-{index}"
        desired.record(pid, "enable_motion_score", "0")
        desired.record(pid, "not_exposed", "1")
        rig.raw.peripherals = {pid: _load()}
        await rig.bridge.reconcile()
        rig.bridge._reassert_retry_interval_s[(pid, "enable_motion_score")] = 120
        await rig.bridge.withdraw()
        assert not rig.bridge._devices
        assert not any(key[0] == pid for key in rig.bridge._last_reassert)
        assert not any(key[0] == pid for key in rig.bridge._reassert_retry_interval_s)
        assert not any(key[0] == pid for key in rig.bridge._missing_var_logged)


async def test_mesh_admission_skips_panel_only_lossless_backlog(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    entered, release = asyncio.Event(), asyncio.Event()

    async def panel(device: BrilliantDevice) -> None:
        entered.set()
        await release.wait()

    rig.adapter.on_change(panel, coalesce_pushes=False, want_device=lambda key: key == "own-device")
    for _ in range(128):
        rig.adapter._dispatch_raw_device(_RawDevice("own-device", {"wired": _load()}))
    await asyncio.wait_for(entered.wait(), 2)
    visits: list[str] = []

    class Counted(deque[Any]):
        def __iter__(self) -> Iterator[Any]:
            for item in super().__iter__():
                visits.append(item[0])
                yield item

    key = (None, panel)
    rig.adapter._pending_pushes[key] = Counted(rig.adapter._pending_pushes[key])
    try:
        await _push(rig, [_report("load")])
        assert visits == []
    finally:
        release.set()
        await rig.drain()


async def test_whole_deletion_withdraw_reacquires_and_commands_each_cycle(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    fitting = dict(rig.raw.peripherals)
    original = rig.mqtt.unsubscribe
    topic = "brilliant/mesh/load/set"
    for cycle in range(3):
        entered, release = asyncio.Event(), asyncio.Event()

        async def unsubscribe(
            target: str,
            *,
            gate_entered: asyncio.Event = entered,
            gate_release: asyncio.Event = release,
        ) -> None:
            if target == topic:
                gate_entered.set()
                await gate_release.wait()
            await original(target)

        monkeypatch.setattr(rig.mqtt, "unsubscribe", unsubscribe)
        await _delete_device(rig)
        # Withdrawal may cancel retirement while it joins the prior confirmation,
        # before unsubscribe starts. Either completion can release this gate.
        withdrawing = asyncio.create_task(rig.bridge.withdraw())
        gate = asyncio.create_task(entered.wait())
        try:
            done, _ = await asyncio.wait(
                {gate, withdrawing}, timeout=2, return_when=asyncio.FIRST_COMPLETED
            )
            assert done
        finally:
            release.set()
            await asyncio.wait_for(withdrawing, 2)
            gate.cancel()
            await asyncio.gather(gate, return_exceptions=True)
            monkeypatch.setattr(rig.mqtt, "unsubscribe", original)
        rig.raw.peripherals = dict(fitting)
        await rig.bridge.reconcile()
        await rig.drain()
        await rig.bridge.reconcile()
        assert topic in rig.bridge._by_cmd_topic
        await rig.mqtt.inject(topic, '{"state":"OFF"}')
        assert rig.harness.write_starts == ["ble_mesh"] * (cycle + 1)
        assert not rig.bridge._mesh_feedback_tasks
        assert rig.bridge._mesh.pending_view["load"].targets == {"on": "0"}
        assert "load" in rig.bridge._mesh.confirm_tasks_view
