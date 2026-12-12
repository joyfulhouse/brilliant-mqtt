"""Actual normal slider binding retries on the existing resync cadence."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

import brilliant_mqtt.__main__ as main_module
from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.mesh_leader import MeshLeader
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from brilliant_mqtt.virtual_sliders import (
    VirtualSliderController,
    encode_slider_config,
)
from tests.fakes import FakeMqtt, _RawDevice, _RawPeripheral, _RawVariable, _StartHarness
from tests.test_main import _hot_poll_settings, _install_session_loop_clock, _SessionLoopClock
from tests.test_mesh_availability_ownership import _BrokerGate, _turns
from tests.test_mesh_capacity_removal import _load, _Rig
from tests.test_virtual_sliders import FakeVirtualPeripheralHost


async def test_resync_without_hot_poll_applies_normal_binding_once_after_online_acceptance(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    config = _load()
    config.peripheral_type = 20
    config.variables = {"slider_config": _RawVariable(encode_slider_config("ble_mesh", "abc"))}
    raw = _RawDevice("ble_mesh", {"load": _load(), "switch_config:abc": config})

    class SessionMqtt(FakeMqtt):
        def consume_transport_overload(self) -> bool:
            return False

    mqtt = SessionMqtt()

    class MemoryLedger(RetainedTopicLedger):
        async def async_load(self) -> None:
            self._loaded = True
            self._state.loaded = True

        async def _async_persist(self, payload: str, topics: frozenset[str]) -> None:
            self._state.topics = topics
            self._state.disk_stale = False

    monkeypatch.setattr(main_module, "RetainedTopicLedger", MemoryLedger)
    permits: asyncio.Queue[None] = asyncio.Queue()
    ready = asyncio.Event()
    sleeping: list[int] = []
    bridges: dict[str, Bridge] = {}
    controllers: list[VirtualSliderController] = []

    async def on_sleep(number: int) -> None:
        sleeping.append(number)
        ready.set()
        await permits.get()

    clock = _SessionLoopClock(on_sleep=on_sleep)
    _install_session_loop_clock(monkeypatch, clock)
    original_start = adapter.start

    async def start() -> None:
        await original_start()
        observer = harness.observers[0]
        native_write = observer.request_set_variables_in_peripheral

        async def get_device(device_id: str) -> _RawDevice:
            return raw if device_id == "ble_mesh" else _RawDevice(device_id, {})

        async def get_peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
            return (
                config if (device_id, peripheral_id) == ("ble_mesh", "switch_config:abc") else None
            )

        async def reflect(peripheral_id: str, values: dict[str, str], *, device_id: str) -> str:
            result = await native_write(peripheral_id, values, device_id=device_id)
            assert isinstance(result, str)
            for name, value in values.items():
                config.variables[name] = _RawVariable(value)
            return result

        monkeypatch.setattr(observer, "get_device", get_device, raising=False)
        monkeypatch.setattr(observer, "get_peripheral", get_peripheral, raising=False)
        monkeypatch.setattr(observer, "request_set_variables_in_peripheral", reflect)

    def bridge_factory(*args: Any, **kwargs: Any) -> Bridge:
        bridge = Bridge(*args, **kwargs)
        bridges[str(args[2])] = bridge
        return bridge

    def controller_factory(*args: Any, **kwargs: Any) -> VirtualSliderController:
        kwargs["host_factory"] = FakeVirtualPeripheralHost
        controller = VirtualSliderController(*args, **kwargs)
        controllers.append(controller)
        return controller

    def leader_factory(*args: Any, **kwargs: Any) -> MeshLeader:
        kwargs["clock"] = clock
        return MeshLeader(*args, **kwargs)

    monkeypatch.setattr(adapter, "start", start)
    monkeypatch.setattr(main_module, "RpcBusAdapter", lambda **kwargs: adapter)
    monkeypatch.setattr(main_module, "AioMqttAdapter", lambda *args, **kwargs: mqtt)
    monkeypatch.setattr(main_module, "Bridge", bridge_factory)
    monkeypatch.setattr(main_module, "MeshLeader", leader_factory)
    monkeypatch.setattr(main_module, "VirtualSliderController", controller_factory)

    settings = _hot_poll_settings(mesh=True, hot_poll_seconds=0, resync_seconds=1)
    object.__setattr__(settings, "mesh_heartbeat_seconds", 1)
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
    object.__setattr__(settings, "motion_desired_state_dir", str(tmp_path / "desired"))
    object.__setattr__(
        settings,
        "virtual_sliders_json",
        json.dumps([{"slider_id": "mesh_slider", "name": "Mesh slider", "switch_id": "abc"}]),
    )
    session = asyncio.create_task(main_module._run_session(settings, None, None))
    gate: _BrokerGate | None = None
    try:
        await asyncio.wait_for(ready.wait(), 2)
        assert not controllers[0].state_for("mesh_slider").binding_ready
        rig = _Rig(harness, adapter, bridges["mesh"], mqtt, raw)
        gate = _BrokerGate(rig, monkeypatch, "online")
        permits.put_nowait(None)
        await _turns(300)
        assert len(sleeping) == 2
        permits.put_nowait(None)
        await gate.started()
        assert not controllers[0].state_for("mesh_slider").binding_ready
        assert not harness.write_starts
        assert not bridges["mesh"].mesh_native_ready()
        gate.release.set()
        await _turns(300)
        assert bridges["mesh"]._mesh_availability == "online"
        assert not bridges["mesh"]._mesh_feedback_tasks
        # Existing shared passes can complete a deferred binding after the
        # availability owner accepts ONLINE, without adding a new polling loop.
        for _ in range(3):
            previous = len(sleeping)
            permits.put_nowait(None)
            await _turns(300)
            if session.done():
                await session
            assert len(sleeping) == previous + 1, "resync blocked the existing session cadence"
        assert controllers[0].state_for("mesh_slider").binding_ready, (
            "current ONLINE and repeated resyncs never retry the deferred normal binding"
        )
        assert controllers[0].state_for(
            "mesh_slider"
        ).original_slider_config == encode_slider_config("ble_mesh", "abc")
        expected = ["ble_mesh"]
        assert harness.write_starts == expected
        assert not controllers[0]._orphaned_bindings
        assert config.variables["slider_config"].value != encode_slider_config("ble_mesh", "abc")
        for _ in range(3):
            permits.put_nowait(None)
            await _turns(300)
        assert harness.write_starts == expected, "shared passes replayed a ready slider"
        if session.done():
            await session
    finally:
        if gate is not None:
            gate.release.set()
        session.cancel()
        await asyncio.gather(session, return_exceptions=True)
