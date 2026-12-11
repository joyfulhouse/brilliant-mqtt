"""Healthy mesh polls must not replay unverified slider writes."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any
from unittest.mock import create_autospec

import pytest

import brilliant_mqtt.__main__ as main_module
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.mesh_leader import MeshLeader
from brilliant_mqtt.protocols import VirtualPeripheralHostProtocol
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from brilliant_mqtt.virtual_sliders import VirtualSliderController, encode_slider_config
from tests.fakes import FakeMqtt, _RawDevice, _RawPeripheral, _StartHarness
from tests.test_main import _hot_poll_settings, _install_session_loop_clock, _SessionLoopClock


async def _run_slider_session(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    mesh_config: str | None = None,
    sliders: str = "",
    cancel_after_issue: bool = False,
) -> tuple[list[tuple[bool, int]], list[str], VirtualSliderController]:
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    load = _RawPeripheral()
    load.peripheral_type = 27
    members = {"load": load}
    if mesh_config is not None:
        config = _RawPeripheral(mesh_config, "slider_config")
        config.peripheral_type = 20
        members["switch_config:abc"] = config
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
    leaders: list[MeshLeader] = []
    controllers: list[VirtualSliderController] = []

    async def on_sleep(number: int) -> None:
        observed.append((leaders[0].is_leader, len(harness.write_starts)))
        if mesh_config is not None:
            if number == 4:
                assert "brilliant/mesh/load/set" in mqtt.subscriptions
            for _ in range(300):
                await asyncio.sleep(0)

    clock = _SessionLoopClock(cancel_on_sleep=7 if mesh_config is None else 10, on_sleep=on_sleep)
    _install_session_loop_clock(monkeypatch, clock)
    original_start = adapter.start

    async def start() -> None:
        await original_start()
        observer = harness.observers[0]

        async def get_device(device_id: str) -> _RawDevice:
            return raw if device_id == "ble_mesh" else _RawDevice(device_id, {})

        async def get_peripheral(device_id: str, peripheral_id: str) -> _RawPeripheral | None:
            if mesh_config is not None:
                # The fake accepts writes but keeps returning the previous binding.
                return members.get(peripheral_id) if device_id == "ble_mesh" else None
            assert (device_id, peripheral_id) == ("own-device", "faceplate_peripheral")
            return None

        monkeypatch.setattr(observer, "get_device", get_device, raising=False)
        monkeypatch.setattr(observer, "get_peripheral", get_peripheral, raising=False)
        if cancel_after_issue:
            native_write = observer.request_set_variables_in_peripheral

            async def cancel_write(
                peripheral_id: str, values: dict[str, str], *, device_id: str
            ) -> None:
                await native_write(peripheral_id, values, device_id=device_id)
                raise asyncio.CancelledError

            monkeypatch.setattr(observer, "request_set_variables_in_peripheral", cancel_write)

    def leader_factory(*args: Any, **kwargs: Any) -> MeshLeader:
        kwargs["clock"] = clock
        leader = MeshLeader(*args, **kwargs)
        leaders.append(leader)
        return leader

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
    monkeypatch.setattr(main_module, "VirtualSliderController", controller_factory)
    settings = _hot_poll_settings(mesh=True, hot_poll_seconds=1)
    object.__setattr__(settings, "mesh_heartbeat_seconds", 1)
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
    object.__setattr__(settings, "motion_desired_state_dir", str(tmp_path))
    object.__setattr__(settings, "virtual_sliders_json", sliders)
    with pytest.raises(asyncio.CancelledError):
        await main_module._run_session(settings, None, None)
    return observed, harness.write_starts, controllers[0]


async def test_ready_mesh_ticks_leave_panel_orphan_alone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    backup = {
        "old": {
            "orphaned": True,
            "slider_id": "old",
            "config_device_id": "own-device",
            "config_peripheral_id": "faceplate_peripheral",
            "config_var_name": "slider_config:0",
            "original_slider_config": encode_slider_config("own-device", "load"),
        }
    }
    path = tmp_path / "virtual-sliders.json"
    path.write_text(json.dumps(backup))
    observed, writes, _ = await _run_slider_session(monkeypatch, tmp_path)
    assert len(observed) == 7 and all(leader for leader, _ in observed[-4:])
    assert json.loads(path.read_text()) == backup
    assert writes == ["own-device", "own-device"], (
        "expected startup and acquisition only for wired orphan"
    )
    assert observed[0] == (False, 1)
    assert all(starts == 2 for _, starts in observed[-4:])


async def test_mesh_orphan_is_not_replayed_after_acquisition(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    backup = {
        "old": {
            "orphaned": True,
            "slider_id": "old",
            "config_device_id": "ble_mesh",
            "config_peripheral_id": "switch_config:abc",
            "config_var_name": "slider_config",
            "original_slider_config": encode_slider_config("ble_mesh", "abc"),
        }
    }
    path = tmp_path / "virtual-sliders.json"
    path.write_text(json.dumps(backup))
    observed, writes, controller = await _run_slider_session(
        monkeypatch, tmp_path, mesh_config=encode_slider_config("own-device", "old-virtual")
    )
    assert len(observed) == 10 and observed[0] == (False, 0)
    assert controller._orphaned_bindings
    assert json.loads(path.read_text()) == backup
    assert writes == ["ble_mesh"]
    assert observed[3:] == [(True, 1)] * 7


async def test_unverified_configured_mesh_slider_is_not_replayed_after_acquisition(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    original = encode_slider_config("ble_mesh", "abc")
    sliders = [{"slider_id": "mesh_slider", "name": "Mesh slider", "switch_id": "abc"}]
    observed, writes, controller = await _run_slider_session(
        monkeypatch, tmp_path, mesh_config=original, sliders=json.dumps(sliders)
    )
    assert len(observed) == 10 and observed[0] == (False, 0)
    state = controller.state_for("mesh_slider")
    assert not state.binding_ready
    assert state.original_slider_config == original
    backup = json.loads((tmp_path / "virtual-sliders.json").read_text())
    assert backup["mesh_slider"]["original_slider_config"] == original
    assert writes == ["ble_mesh"]
    assert observed[3:] == [(True, 1)] * 7


async def test_cancelled_native_slider_write_is_not_replayed_after_issue(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    original = encode_slider_config("ble_mesh", "abc")
    sliders = [{"slider_id": "mesh_slider", "name": "Mesh slider", "switch_id": "abc"}]
    observed, writes, controller = await _run_slider_session(
        monkeypatch,
        tmp_path,
        mesh_config=original,
        sliders=json.dumps(sliders),
        cancel_after_issue=True,
    )
    state = controller.state_for("mesh_slider")
    assert not state.binding_ready
    assert state.original_slider_config == original
    assert writes == ["ble_mesh"]
    assert observed[3:] == [(True, 1)] * 7
