"""A new mesh slider recovers its original binding after an uncertain acquisition."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any
from unittest.mock import create_autospec

import pytest

import brilliant_mqtt.__main__ as main_module
from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.mesh_leader import MeshLeader
from brilliant_mqtt.protocols import VirtualPeripheralHostProtocol
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from brilliant_mqtt.virtual_sliders import VirtualSliderController, encode_slider_config
from tests.fakes import FakeMqtt, _RawDevice, _RawPeripheral, _StartHarness
from tests.test_main import _hot_poll_settings, _install_session_loop_clock, _SessionLoopClock


@pytest.mark.parametrize("initial", ["empty", "overflow"])
async def test_new_slider_retries_backup_after_uncertain_acquisition(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, initial: str
) -> None:
    original = encode_slider_config("ble_mesh", "abc")
    sliders = [{"slider_id": "mesh_slider", "name": "Mesh slider", "switch_id": "abc"}]
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    load = _RawPeripheral()
    load.peripheral_type = 27
    config = _RawPeripheral(original, "slider_config")
    config.peripheral_type = 20
    members = {"load": load, "switch_config:abc": config}
    raw = _RawDevice("ble_mesh", members)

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
    observed: list[tuple[bool, int]] = []
    ready_ticks: list[int] = []
    bridges: dict[str, Bridge] = {}
    healthy_reads: list[str] = []
    first_leader_read = True
    leaders: list[MeshLeader] = []
    controllers: list[VirtualSliderController] = []

    async def on_sleep(number: int) -> None:
        observed.append((leaders[0].is_leader, len(harness.write_starts)))
        if leaders[0].is_leader and healthy_reads:
            ready = getattr(bridges["mesh"], "mesh_native_ready", None)
            if ready is None or ready():
                ready_ticks.append(number)
        for _ in range(300):
            await asyncio.sleep(0)

    clock = _SessionLoopClock(cancel_on_sleep=10, on_sleep=on_sleep)
    _install_session_loop_clock(monkeypatch, clock)
    original_start = adapter.start

    async def start() -> None:
        await original_start()
        observer = harness.observers[0]

        async def get_device(device_id: str) -> _RawDevice:
            nonlocal first_leader_read
            if device_id == "ble_mesh" and leaders[0].is_leader and first_leader_read:
                first_leader_read = False
                if initial == "empty":
                    return _RawDevice(device_id, {})
                extra = {f"extra_{i}": _RawPeripheral() for i in range(255)}
                return _RawDevice(device_id, {**members, **extra})
            if device_id == "ble_mesh" and leaders[0].is_leader:
                healthy_reads.append(device_id)
            return raw if device_id == "ble_mesh" else _RawDevice(device_id, {})

        async def get_peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
            return members.get(peripheral_id) if device_id == "ble_mesh" else None

        monkeypatch.setattr(observer, "get_device", get_device, raising=False)
        monkeypatch.setattr(observer, "get_peripheral", get_peripheral, raising=False)
        native_write = observer.request_set_variables_in_peripheral

        async def reflect(peripheral_id: str, values: dict[str, str], *, device_id: str) -> str:
            result = await native_write(peripheral_id, values, device_id=device_id)
            assert isinstance(result, str)
            for name, value in values.items():
                members[peripheral_id].variables[name].value = value
            return result

        monkeypatch.setattr(observer, "request_set_variables_in_peripheral", reflect)

    def leader_factory(*args: Any, **kwargs: Any) -> MeshLeader:
        kwargs["clock"] = clock
        leader = MeshLeader(*args, **kwargs)
        leaders.append(leader)
        return leader

    def bridge_factory(*args: Any, **kwargs: Any) -> Bridge:
        bridge = Bridge(*args, **kwargs)
        bridges[str(args[2])] = bridge
        return bridge

    def controller_factory(*args: Any, **kwargs: Any) -> VirtualSliderController:
        kwargs["host_factory"] = lambda spec, callback: create_autospec(
            VirtualPeripheralHostProtocol, instance=True
        )
        controller = VirtualSliderController(*args, **kwargs)
        controllers.append(controller)
        return controller

    monkeypatch.setattr(adapter, "start", start)
    monkeypatch.setattr(main_module, "RpcBusAdapter", lambda **kwargs: adapter)
    monkeypatch.setattr(main_module, "AioMqttAdapter", lambda *args, **kwargs: mqtt)
    monkeypatch.setattr(main_module, "MeshLeader", leader_factory)
    monkeypatch.setattr(main_module, "Bridge", bridge_factory)
    monkeypatch.setattr(main_module, "VirtualSliderController", controller_factory)
    settings = _hot_poll_settings(mesh=True, hot_poll_seconds=1)
    object.__setattr__(settings, "mesh_heartbeat_seconds", 1)
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
    object.__setattr__(settings, "motion_desired_state_dir", str(tmp_path))
    object.__setattr__(settings, "virtual_sliders_json", json.dumps(sliders))
    with pytest.raises(asyncio.CancelledError):
        await main_module._run_session(settings, None, None)
    assert not first_leader_read
    availability = [v for t, v, _ in mqtt.published if t == "brilliant/mesh/availability"]
    assert len(healthy_reads) >= 3 and len(ready_ticks) >= 3
    assert availability and availability[-1] == "online"
    assert len(observed) == 10 and observed[0] == (False, 0)
    assert all(leader for leader, _ in observed[-6:])
    state = controllers[0].state_for("mesh_slider")
    assert harness.write_starts == ["ble_mesh"], "no slider binding after fitting recovery"
    assert state.binding_ready
    assert state.original_slider_config == original
    backup = json.loads((tmp_path / "virtual-sliders.json").read_text())
    assert backup["mesh_slider"]["original_slider_config"] == original
    assert all(starts == 1 for _, starts in observed[-3:])
