"""Quality-review races on the native adapter and existing Bridge lifecycle."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from brilliant_mqtt.desired_state import DesiredState
from brilliant_mqtt.model import BrilliantDevice
from tests.fakes import _RawDevice
from tests.test_mesh_capacity_removal import _load, _report, _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


def _positive_reports(rig: _Rig) -> list[SimpleNamespace]:
    assert rig.raw.peripherals is not None
    reports = []
    for pid, raw in rig.raw.peripherals.items():
        report = _report(pid)
        report.modified_variables[0].variable.value = str(raw.variables["on"].value)
        reports.append(report)
    return reports


@pytest.mark.parametrize("write", ("auxiliary", "maintenance"))
@pytest.mark.parametrize("schedule", ("retiring", "late_state", "reappeared", "unchanged"))
async def test_quality_issued_completion_keeps_echo_binding_authority(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    write: str,
    schedule: str,
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.harness.write_release.clear()
    if write == "maintenance":
        desired = DesiredState(tmp_path / "desired.json")
        desired.record("load", "enable_motion_score", "0")
        rig.bridge._desired = desired
        issued = asyncio.create_task(rig.bridge.poll_once())
    else:
        issued = asyncio.create_task(
            rig.mqtt.inject("brilliant/mesh/load/set_enable_motion_score", "OFF")
        )
    unsubscribe_entered, unsubscribe_release = asyncio.Event(), asyncio.Event()
    state_entered, state_release = asyncio.Event(), asyncio.Event()
    original_unsubscribe, original_publish = rig.mqtt.unsubscribe, rig.mqtt.publish
    topic = "brilliant/mesh/load/state"

    async def unsubscribe(target: str) -> None:
        if target == "brilliant/mesh/load/set":
            unsubscribe_entered.set()
            await unsubscribe_release.wait()
        await original_unsubscribe(target)

    async def publish(target: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if schedule == "late_state" and target == topic and payload:
            state_entered.set()
            await state_release.wait()
        await original_publish(target, payload, retain, qos)

    try:
        await _until(lambda: rig.harness.writes_in_flight == 1)
        (native,) = rig.adapter._write_tasks
        if schedule == "unchanged":
            rig.harness.write_release.set()
            assert await asyncio.wait_for(native, 2) == repr("ok")
            await asyncio.wait_for(issued, 2)
            assert rig.bridge._devices["load"].variables["enable_motion_score"].value == "0"
            states = [p for t, p, _ in rig.mqtt.published if t == topic]
            assert json.loads(states[-1])["enable_motion_score"] is False
            assert rig.harness.write_starts == ["ble_mesh"]
            return
        monkeypatch.setattr(rig.mqtt, "unsubscribe", unsubscribe)
        monkeypatch.setattr(rig.mqtt, "publish", publish)
        rig.raw.peripherals.pop("load")
        await rig.harness.observers[0].handle_notification(
            notification=SimpleNamespace(
                updated_device=rig.raw,
                deleted=False,
                modified_peripherals=[_report("load", deleted=True)],
            )
        )
        await asyncio.wait_for(unsubscribe_entered.wait(), 2)
        if schedule == "reappeared":
            unsubscribe_release.set()
            await rig.drain()
            rig.raw.peripherals["load"] = _load()
            rig.bridge._desired = None
            await rig.bridge.reconcile()
        rig.harness.write_release.set()
        assert await asyncio.wait_for(native, 2) == repr("ok")
        if schedule == "late_state":
            echo_started = asyncio.create_task(state_entered.wait())
            try:
                # A valid correction can finish the command without any echo.
                done, _ = await asyncio.wait(
                    {issued, echo_started}, timeout=2, return_when=asyncio.FIRST_COMPLETED
                )
                assert done, "issued completion neither finished nor reached the echo gate"
                unsubscribe_release.set()
                await rig.drain()
                states = [p for t, p, _ in rig.mqtt.published if t == topic]
                assert states[-1] == ""
            finally:
                echo_started.cancel()
                await asyncio.gather(echo_started, return_exceptions=True)
        else:
            await asyncio.wait_for(issued, 2)
            unsubscribe_release.set()
        state_release.set()
        await asyncio.wait_for(issued, 2)
        await rig.drain()
        assert rig.harness.write_starts == ["ble_mesh"]
        states = [p for t, p, _ in rig.mqtt.published if t == topic]
        if schedule == "reappeared":
            assert rig.bridge._devices["load"].variables["enable_motion_score"].value == "1"
            assert json.loads(states[-1])["enable_motion_score"] is True
            await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
            assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]
        else:
            assert states[-1] == ""
            assert "load" not in rig.bridge._devices
            assert "load" not in rig.bridge._command_generation
            assert "load" not in rig.bridge._mesh_write_generation
            assert "load" not in rig.bridge._last_state_fields
            assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
            await rig.mqtt.inject("brilliant/mesh/load/set_enable_motion_score", "OFF")
            assert rig.harness.write_starts == ["ble_mesh"]
    finally:
        rig.harness.write_release.set()
        unsubscribe_release.set()
        state_release.set()
        await asyncio.gather(issued, return_exceptions=True)


@pytest.mark.parametrize("authority", ("push", "read"))
@pytest.mark.parametrize("new_source", (False, True))
async def test_quality_overflow_read_cannot_override_newer_fitting_authority(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    authority: str,
    new_source: bool,
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    before = _RawDevice("ble_mesh", {f"old-{i}": _load() for i in range(257)})
    read_entered, read_release = asyncio.Event(), asyncio.Event()
    broker_entered, broker_release = asyncio.Event(), asyncio.Event()
    original_get = rig.harness.observers[0].get_device
    original_publish = rig.mqtt.publish
    mesh_calls = 0

    async def get_device(device_id: str) -> _RawDevice:
        nonlocal mesh_calls
        if device_id == "ble_mesh":
            mesh_calls += 1
            if mesh_calls == 1:
                read_entered.set()
                await read_release.wait()
                return before
            return rig.raw
        result = await original_get(device_id)
        assert isinstance(result, _RawDevice)
        return result

    async def publish(target: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if authority == "push" and target == "brilliant/mesh/load/state" and payload:
            broker_entered.set()
            await broker_release.wait()
        await original_publish(target, payload, retain, qos)

    monkeypatch.setattr(rig.harness.observers[0], "get_device", get_device)
    monkeypatch.setattr(rig.mqtt, "publish", publish)
    old = asyncio.create_task(rig.adapter.get_all())
    try:
        await asyncio.wait_for(read_entered.wait(), 2)
        if new_source:
            rig.adapter._on_proc_reconnect()
        rig.raw.peripherals["new"] = _load()
        rig.raw.peripherals["load"].variables["on"].value = "0"
        if authority == "push":
            await rig.harness.observers[0].handle_notification(
                notification=SimpleNamespace(
                    updated_device=rig.raw,
                    deleted=False,
                    modified_peripherals=_positive_reports(rig),
                )
            )
            await asyncio.wait_for(broker_entered.wait(), 2)
        else:
            await rig.bridge.reconcile()
        read_release.set()
        await asyncio.wait_for(old, 2)
    finally:
        read_release.set()
        broker_release.set()
        await asyncio.gather(old, return_exceptions=True)
    await rig.drain()
    assert "new" in rig.bridge._devices
    assert rig.availability()[-1] == "online"
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("new_source", (False, True))
async def test_quality_overflow_current_read_still_revokes_fitting_service(
    capacity_rig: _Rig, new_source: bool
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    await rig.notify(_positive_reports(rig))
    if new_source:
        rig.adapter._on_proc_reconnect()
    rig.raw.peripherals = {f"current-{i}": _load() for i in range(257)}
    await rig.adapter.get_all()
    await rig.drain()
    assert rig.availability()[-1] == "offline"
    assert not rig.bridge._by_cmd_topic
    assert not rig.bridge._devices
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == []


@pytest.mark.parametrize("old_overflow", (False, True))
async def test_quality_newer_neutral_inventory_preserves_positive_candidate(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, old_overflow: bool
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    rig.raw.peripherals["load"].variables["on"].value = "0"
    entered, release = asyncio.Event(), asyncio.Event()
    read_entered, read_release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish
    original_get = rig.harness.observers[0].get_device
    old_read: asyncio.Task[list[BrilliantDevice]] | None = None

    async def publish(target: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if target == "brilliant/mesh/load/state" and payload:
            entered.set()
            await release.wait()
        await original(target, payload, retain, qos)

    async def get_device(device_id: str) -> _RawDevice:
        if device_id == "ble_mesh":
            read_entered.set()
            await read_release.wait()
            return _RawDevice("ble_mesh", {f"old-{i}": _load() for i in range(257)})
        result = await original_get(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    observer = rig.harness.observers[0]
    await observer.handle_notification(
        notification=SimpleNamespace(
            updated_device=rig.raw,
            deleted=False,
            modified_peripherals=_positive_reports(rig),
        )
    )
    try:
        await asyncio.wait_for(entered.wait(), 2)
        if old_overflow:
            monkeypatch.setattr(rig.harness.observers[0], "get_device", get_device)
            old_read = asyncio.create_task(rig.adapter.get_all())
            await asyncio.wait_for(read_entered.wait(), 2)
        await observer.handle_notification(
            notification=SimpleNamespace(
                updated_device=rig.raw, deleted=False, modified_peripherals=[]
            )
        )
        if old_read is not None:
            read_release.set()
            await asyncio.wait_for(old_read, 2)
    finally:
        read_release.set()
        release.set()
        if old_read is not None:
            await asyncio.gather(old_read, return_exceptions=True)
    await rig.drain()
    assert "new" in rig.bridge._devices
    assert rig.availability()[-1] == "online"


@pytest.mark.parametrize("reappear", (False, True))
@pytest.mark.parametrize("phase", ("unsubscribe", "first_tombstone"))
async def test_quality_scope_loss_preserves_retained_debt_until_owned_retry(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, reappear: bool, phase: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    leading = True
    rig.bridge._include = lambda device_id: leading and device_id == "ble_mesh"
    entered, release = asyncio.Event(), asyncio.Event()
    original_unsubscribe, original_publish = rig.mqtt.unsubscribe, rig.mqtt.publish
    config = "homeassistant/light/brilliant_mesh_load/config"
    topic = "brilliant/mesh/load/state"

    async def unsubscribe(target: str) -> None:
        if phase == "unsubscribe" and target == "brilliant/mesh/load/set":
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
        await original_unsubscribe(target)

    async def publish(target: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        await original_publish(target, payload, retain, qos)
        if phase == "first_tombstone" and target == config and not payload and not entered.is_set():
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()

    monkeypatch.setattr(rig.mqtt, "unsubscribe", unsubscribe)
    monkeypatch.setattr(rig.mqtt, "publish", publish)
    rig.raw.peripherals.pop("load")
    await rig.harness.observers[0].handle_notification(
        notification=SimpleNamespace(
            updated_device=rig.raw,
            deleted=False,
            modified_peripherals=[_report("load", deleted=True)],
        )
    )
    await asyncio.wait_for(entered.wait(), 2)
    leading = False
    loss_offset = len(rig.mqtt.published)
    withdrawing = asyncio.create_task(rig.bridge.withdraw())
    try:
        await asyncio.sleep(0)
        await asyncio.sleep(0)
    finally:
        release.set()
        await asyncio.wait_for(withdrawing, 2)
    assert rig.mqtt.published[loss_offset:] == []
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == []
    retry_offset = len(rig.mqtt.published)
    if reappear:
        rig.raw.peripherals["load"] = _load()
    leading = True
    await rig.bridge.reconcile()
    await rig.drain()
    configs = [p for t, p, _ in rig.mqtt.published[retry_offset:] if t == config]
    assert configs and configs[0] == ""
    states = [p for t, p, _ in rig.mqtt.published if t == topic]
    if reappear:
        assert configs[-1]
        assert json.loads(states[-1])["enable_motion_score"] is True
        await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
        assert rig.harness.write_starts == ["ble_mesh"]
    else:
        assert configs[-1] == ""
        assert states[-1] == ""
        assert "load" not in rig.bridge._devices
        assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
