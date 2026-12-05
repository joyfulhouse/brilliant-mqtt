"""Reduced A2 boundary probes with synthetic native-shaped scoped results."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable
from pathlib import Path

import pytest

from brilliant_mqtt import bus as bus_module
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.model import BrilliantDevice
from brilliant_mqtt.virtual_sliders import (
    VirtualSliderController,
    VirtualSliderSpec,
    encode_slider_config,
)
from brilliant_mqtt.write_admission import WriteCancelled, WriteClass, WriteResult
from tests.fakes import _RawDevice, _RawPeripheral, _RawVariable, _StartHarness
from tests.test_mesh_capacity_removal import _inventory, _load, _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig
from tests.test_virtual_sliders import FakeVirtualPeripheralHost


async def _outcome(operation: Awaitable[WriteResult]) -> WriteResult | WriteCancelled:
    # Preserve the internal cancellation discriminator across a Python 3.10 Task.
    try:
        return await operation
    except WriteCancelled as error:
        return error


def _request(writer: str) -> tuple[str, list[VarSet], WriteClass]:
    if writer == "infrastructure":
        return (
            "switch_config:abc",
            [VarSet("slider_config", encode_slider_config("own-device", "virtual"))],
            WriteClass.INTERACTIVE_FIFO,
        )
    if writer == "primary":
        return "load", [VarSet("on", "0")], WriteClass.INTERACTIVE_FIFO
    return (
        "load",
        [VarSet("enable_motion_score", "0")],
        WriteClass.MAINTENANCE if writer == "maintenance" else WriteClass.INTERACTIVE_FIFO,
    )


def _config() -> _RawPeripheral:
    raw = _load()
    raw.peripheral_type = 20
    raw.variables = {"slider_config": _RawVariable(encode_slider_config("ble_mesh", "abc"))}
    return raw


async def _install_config(rig: _Rig) -> _RawPeripheral:
    raw = _config()
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["switch_config:abc"] = raw
    await rig.bridge.reconcile()
    return raw


async def test_scoped_prefetched_candidates_cannot_accumulate_257_members(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral:
        return _load()

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", peripheral, raising=False)
    for index in range(255):
        candidate = await rig.adapter.get_peripheral("ble_mesh", f"direct-{index}")
        assert candidate is not None
        await rig.bridge.poll_once([candidate])
    assert len(rig.bridge._tracked_mesh_ids()) <= 256


async def test_unknown_prefetched_capture_creates_no_state_routes_or_subscriptions(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral:
        return _load()

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", peripheral, raising=False)
    candidate = await rig.adapter.get_peripheral("ble_mesh", "unproven")
    assert candidate is not None, "a fitting scoped read must remain available to its owner"
    before = len(rig.mqtt.published)
    await rig.bridge.poll_once([candidate])
    assert not any("unproven" in topic for topic, _, _ in rig.mqtt.published[before:])
    assert "unproven" not in rig.bridge._devices
    assert "unproven" not in rig.bridge._last_state_payload
    assert not any(pid == "unproven" for pid, _ in rig.bridge._by_cmd_topic.values())
    assert not any("unproven" in topic for topic in rig.mqtt.subscriptions)


@pytest.mark.parametrize("uncertainty", ("capacity", "read_delivery", "read_inflight", "reconnect"))
@pytest.mark.parametrize("member", ("known", "unknown"))
async def test_scoped_preflight_precedes_raw_fields_and_normalization(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    uncertainty: str,
    member: str,
) -> None:
    rig = capacity_rig
    if uncertainty == "capacity":
        assert rig.raw.peripherals is not None
        rig.raw.peripherals.update(_inventory(254))
        await rig.bridge.reconcile()
    touched: list[str] = []

    class CountedPeripheral:
        name = "Scoped load"
        peripheral_type = 27

        @property
        def variables(self) -> dict[str, _RawVariable]:
            touched.append("variables")
            return {"on": _RawVariable("0")}

    async def peripheral(device_id: str, peripheral_id: str) -> CountedPeripheral:
        return CountedPeripheral()

    normalizations: list[str] = []
    normalize = bus_module.normalize_peripheral

    def counted_normalize(device_id: str, peripheral_id: str, raw: object) -> BrilliantDevice:
        normalizations.append(peripheral_id)
        return normalize(device_id, peripheral_id, raw)

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", peripheral, raising=False)
    monkeypatch.setattr(bus_module, "normalize_peripheral", counted_normalize)
    reading, release = asyncio.Event(), asyncio.Event()
    pending: asyncio.Task[list[BrilliantDevice]] | None = None
    if uncertainty == "read_delivery":
        await rig.adapter.get_all()
        touched.clear()
        normalizations.clear()
    elif uncertainty == "read_inflight":
        get_device = rig.harness.observers[0].get_device

        async def paused_read(device_id: str) -> _RawDevice:
            reading.set()
            await release.wait()
            result = await get_device(device_id)
            assert isinstance(result, _RawDevice)
            return result

        monkeypatch.setattr(rig.harness.observers[0], "get_device", paused_read)
        pending = asyncio.create_task(rig.adapter.get_all())
        await asyncio.wait_for(reading.wait(), 2)
    elif uncertainty == "reconnect":
        rig.adapter._on_proc_reconnect()
    pid = "load" if member == "known" else "unproven"
    try:
        result = await rig.adapter.get_peripheral("ble_mesh", pid)
        if uncertainty == "capacity" and member == "known":
            assert result is not None
            assert touched and normalizations == [pid]
        else:
            assert touched == [], "scoped refusal walked raw variables"
            assert normalizations == [], "scoped refusal normalized a candidate"
            assert result is None
    finally:
        release.set()
        if pending is not None:
            await asyncio.wait_for(pending, 2)


async def test_known_scoped_refresh_and_complete_prefetched_addition_stay_usable(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["load"].variables["on"] = _RawVariable("0")

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
        assert rig.raw.peripherals is not None
        return rig.raw.peripherals.get(peripheral_id)

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", peripheral, raising=False)
    known = await rig.adapter.get_peripheral("ble_mesh", "load")
    assert known is not None
    await rig.bridge.poll_once([known])
    states = [json.loads(p) for t, p, _ in rig.mqtt.published if t == "brilliant/mesh/load/state"]
    assert states[-1]["state"] == "OFF"
    rig.raw.peripherals["complete-new"] = _load()
    devices = await rig.adapter.get_all()
    await rig.bridge.poll_once(devices)
    assert "complete-new" in rig.bridge._tracked_mesh_ids()
    assert any(t == "brilliant/mesh/complete-new/state" for t, _, _ in rig.mqtt.published)
    assert not any(pid == "complete-new" for pid, _ in rig.bridge._by_cmd_topic.values())
    await rig.bridge.reconcile()
    assert "brilliant/mesh/complete-new/set" in rig.mqtt.subscriptions
    assert await rig.adapter.set_variables("ble_mesh", "complete-new", [VarSet("on", "0")]) == repr(
        "ok"
    )


@pytest.mark.parametrize("writer", ("primary", "auxiliary", "maintenance", "infrastructure"))
async def test_reconnect_refuses_new_native_issue_before_settled_recovery(
    capacity_rig: _Rig, writer: str
) -> None:
    rig = capacity_rig
    await _install_config(rig)
    pid, sets, write_class = _request(writer)
    rig.adapter._on_proc_reconnect()
    result = await _outcome(
        rig.adapter.set_variables("ble_mesh", pid, sets, write_class=write_class)
    )
    assert isinstance(result, WriteCancelled)
    assert rig.harness.write_starts == []


@pytest.mark.parametrize("writer", ("primary", "auxiliary", "maintenance", "infrastructure"))
@pytest.mark.parametrize("gate", ("waiting", "resident"))
@pytest.mark.parametrize("recover_before_release", (False, True))
async def test_reconnect_revokes_unissued_even_when_recovery_precedes_lock_release(
    capacity_rig: _Rig, writer: str, gate: str, recover_before_release: bool
) -> None:
    rig = capacity_rig
    await _install_config(rig)
    pid, sets, write_class = _request(writer)
    issued: asyncio.Task[WriteResult] | None = None
    if gate == "waiting":
        rig.harness.write_release.clear()
        issued = asyncio.create_task(
            rig.adapter.set_variables("ble_mesh", "blocker", [VarSet("on", "0")])
        )
        await _until(lambda: rig.harness.writes_in_flight == 1)
        lock = rig.adapter._write_locks["ble_mesh"]
    else:
        lock = rig.adapter._write_locks.setdefault("ble_mesh", asyncio.Lock())
        await lock.acquire()
    pending = asyncio.create_task(
        _outcome(rig.adapter.set_variables("ble_mesh", pid, sets, write_class=write_class))
    )
    try:
        await _until(
            lambda: any(a.peripheral_id == pid for a in rig.adapter._write_admissions.values())
        )
        await asyncio.sleep(0)
        if gate == "resident":
            assert rig.adapter._write_serving["ble_mesh"].peripheral_id == pid
        starts = list(rig.harness.write_starts)
        rig.adapter._on_proc_reconnect()
        if recover_before_release:
            await rig.bridge.reconcile()
        if gate == "waiting":
            assert issued is not None and not issued.done()
        else:
            lock.release()
        rig.harness.write_release.set()
        if issued is not None:
            assert await asyncio.wait_for(issued, 2) == repr("ok")
        result = await asyncio.wait_for(pending, 2)
        assert isinstance(result, WriteCancelled)
        assert rig.harness.write_starts == starts
        if recover_before_release:
            assert await rig.adapter.set_variables(
                "ble_mesh", pid, sets, write_class=write_class
            ) == repr("ok")
            assert rig.harness.write_starts == starts + ["ble_mesh"]
    finally:
        if gate == "resident" and lock.locked():
            lock.release()
        rig.harness.write_release.set()
        await asyncio.gather(
            pending, *([issued] if issued is not None else []), return_exceptions=True
        )


@pytest.mark.parametrize("writer", ("primary", "auxiliary", "maintenance", "infrastructure"))
async def test_reconnect_preserves_already_issued_receipt_and_device_lock(
    capacity_rig: _Rig, writer: str
) -> None:
    rig = capacity_rig
    await _install_config(rig)
    pid, sets, write_class = _request(writer)
    rig.harness.write_release.clear()
    issued = asyncio.create_task(
        rig.adapter.set_variables("ble_mesh", pid, sets, write_class=write_class)
    )
    try:
        await _until(lambda: rig.harness.writes_in_flight == 1)
        rig.adapter._on_proc_reconnect()
        await rig.bridge.reconcile()
        assert not issued.done()
        assert rig.adapter._write_locks["ble_mesh"].locked()
        assert rig.harness.write_starts == ["ble_mesh"]
        rig.harness.write_release.set()
        assert await asyncio.wait_for(issued, 2) == repr("ok")
    finally:
        rig.harness.write_release.set()
        await asyncio.gather(issued, return_exceptions=True)


async def test_empty_after_reconnect_does_not_recover_old_source_capacity(
    capacity_rig: _Rig,
) -> None:
    rig = capacity_rig
    rig.adapter._on_proc_reconnect()
    rig.raw.peripherals = {}
    await rig.bridge.reconcile()
    result = await _outcome(rig.adapter.set_variables("ble_mesh", "load", [VarSet("on", "0")]))
    assert isinstance(result, WriteCancelled)
    assert rig.harness.write_starts == []


@pytest.mark.parametrize("phase", ("settled", "acquired", "recovered", "unproven_reconnect"))
async def test_actual_controller_scoped_backup_and_readback_respect_aggregate_source(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, phase: str
) -> None:
    rig = capacity_rig
    config = await _install_config(rig)
    observer = rig.harness.observers[0]
    native = observer.request_set_variables_in_peripheral
    reads: list[tuple[str, str]] = []

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
        reads.append((device_id, peripheral_id))
        return config if (device_id, peripheral_id) == ("ble_mesh", "switch_config:abc") else None

    async def reflect(peripheral_id: str, values: dict[str, str], *, device_id: str) -> str:
        result = await native(peripheral_id, values, device_id=device_id)
        if (device_id, peripheral_id) == ("ble_mesh", "switch_config:abc"):
            for name, value in values.items():
                config.variables[name] = _RawVariable(value)
        assert isinstance(result, str)
        return result

    monkeypatch.setattr(observer, "get_peripheral", peripheral, raising=False)
    monkeypatch.setattr(observer, "request_set_variables_in_peripheral", reflect)
    leading = phase != "acquired"
    spec = VirtualSliderSpec.for_ble_switch("mesh_slider", "Mesh Slider", "abc")
    ctrl = VirtualSliderController(
        rig.adapter,
        rig.mqtt,
        "panel",
        "own-device",
        [spec],
        host_factory=lambda hosted_spec, callback: FakeVirtualPeripheralHost(hosted_spec, callback),
        state_path=tmp_path / "slider-state.json",
        is_mesh_leader=lambda: leading,
    )
    try:
        if phase in ("recovered", "unproven_reconnect"):
            rig.adapter._on_proc_reconnect()
            if phase == "recovered":
                await rig.bridge.reconcile()
        await ctrl.start()
        if phase == "acquired":
            assert rig.harness.write_starts == []
            assert not ctrl.state_for("mesh_slider").binding_ready
            leading = True
            await rig.bridge.reconcile()
            await ctrl.on_mesh_leadership_acquired()
        if phase == "unproven_reconnect":
            assert not ctrl.state_for("mesh_slider").binding_ready
            assert rig.harness.write_starts == []
        else:
            assert ctrl.state_for("mesh_slider").binding_ready
            assert ctrl.state_for("mesh_slider").original_slider_config == encode_slider_config(
                "ble_mesh", "abc"
            )
            assert reads.count(("ble_mesh", "switch_config:abc")) >= 2
            assert config.variables["slider_config"].value == spec.virtual_slider_config_b64(
                "own-device"
            )
            assert rig.harness.write_starts == ["ble_mesh"]
        assert not any(pid == "switch_config:abc" for pid, _ in rig.bridge._by_cmd_topic.values())
        assert not any("switch_config" in topic for topic in rig.mqtt.subscriptions)
    finally:
        await ctrl.shutdown()


async def test_adapter_only_scoped_reads_and_reconnect_writes_remain_compatible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    await adapter.start()
    config = _config()

    async def peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral:
        return config

    monkeypatch.setattr(harness.observers[0], "get_peripheral", peripheral, raising=False)
    try:
        pid, sets, write_class = _request("infrastructure")
        assert await adapter.get_peripheral("ble_mesh", pid) is not None
        assert await adapter.set_variables("ble_mesh", pid, sets, write_class=write_class) == repr(
            "ok"
        )
        adapter._on_proc_reconnect()
        assert await adapter.get_peripheral("ble_mesh", pid) is not None
        assert await adapter.set_variables("ble_mesh", pid, sets, write_class=write_class) == repr(
            "ok"
        )
        assert harness.write_starts == ["ble_mesh", "ble_mesh"]
    finally:
        await adapter.shutdown()
