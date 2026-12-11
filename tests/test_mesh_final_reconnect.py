"""Final mesh shutdown remains closed until the adapters disconnect."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

import brilliant_mqtt.__main__ as main
from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.mesh_leader import MeshLeader
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from tests.fakes import FakeMqtt, _RawDevice, _StartHarness
from tests.test_main import _hot_poll_settings, _install_session_loop_clock, _SessionLoopClock
from tests.test_mesh_availability_ownership import _turns
from tests.test_mesh_capacity_removal import _load, _until


async def test_reconnect_during_final_exit(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    bus = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    raw = _RawDevice("ble_mesh", {"load": _load()})
    after_mesh, finish_panel, release, online = [asyncio.Event() for _ in range(4)]

    class Mqtt(FakeMqtt):
        def consume_transport_overload(self) -> bool:
            return False

        async def publish(
            self, topic: str, payload: str, retain: bool = False, qos: int = 0
        ) -> None:
            if (
                after_mesh.is_set()
                and topic == "brilliant/mesh/availability"
                and payload == "online"
            ):
                online.set()
                await release.wait()
            await super().publish(topic, payload, retain, qos)

    mqtt = Mqtt()

    class Ledger(RetainedTopicLedger):
        async def async_load(self) -> None:
            self._loaded = self._state.loaded = True

        async def _async_persist(self, payload: str, topics: frozenset[str]) -> None:
            self._state.topics = topics
            self._state.disk_stale = False

    class GatedBridge(Bridge):
        async def shutdown_wired_feedback(self) -> None:
            await super().shutdown_wired_feedback()
            if self._panel != "mesh":
                after_mesh.set()
                await finish_panel.wait()

    start = bus.start

    async def fake_start() -> None:
        await start()

        async def read(did: str) -> _RawDevice:
            return raw if did == "ble_mesh" else _RawDevice(did, {})

        monkeypatch.setattr(harness.observers[0], "get_device", read, raising=False)

    monkeypatch.setattr(bus, "start", fake_start)
    monkeypatch.setattr(main, "RpcBusAdapter", lambda **kw: bus)
    monkeypatch.setattr(main, "AioMqttAdapter", lambda *a, **kw: mqtt)
    monkeypatch.setattr(main, "RetainedTopicLedger", Ledger)
    bridges: dict[str, Bridge] = {}

    def make(*a: Any, **kw: Any) -> Bridge:
        result = GatedBridge(*a, **kw)
        bridges[a[2]] = result
        return result

    monkeypatch.setattr(main, "Bridge", make)
    clock = _SessionLoopClock(cancel_on_sleep=3)
    _install_session_loop_clock(monkeypatch, clock)

    def leader_factory(*args: Any, **kwargs: Any) -> MeshLeader:
        kwargs["clock"] = clock
        return MeshLeader(*args, **kwargs)

    monkeypatch.setattr(main, "MeshLeader", leader_factory)
    settings = _hot_poll_settings(mesh=True, hot_poll_seconds=1)
    object.__setattr__(settings, "mesh_heartbeat_seconds", 1)
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
    object.__setattr__(settings, "motion_desired_state_dir", str(tmp_path / "desired"))
    session = asyncio.create_task(main._run_session(settings, None, None))
    try:
        await _until(after_mesh.is_set)
        assert not bridges["mesh"]._mesh_feedback_tasks
        assert ("brilliant/mesh/availability", "online", True) in mqtt.published
        bus._on_proc_reconnect()
        await _turns(300)
        finish_panel.set()
        with pytest.raises(asyncio.CancelledError):
            await session
        tasks = [t.get_name() for t in bridges["mesh"]._mesh_feedback_tasks if not t.done()]
        assert mqtt.disconnect_count == 1
        assert not tasks and not online.is_set()
    finally:
        finish_panel.set()
        release.set()
        await _turns()
        await asyncio.gather(session, return_exceptions=True)
