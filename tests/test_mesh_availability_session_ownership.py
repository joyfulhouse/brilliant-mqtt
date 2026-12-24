"""Actual session callback wiring, election ticks and withdrawal exit barrier."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest

import brilliant_mqtt.__main__ as main_module
from brilliant_mqtt.bridge import Bridge
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.mesh_leader import MESH_LEADER_TOPIC, MeshLeader
from brilliant_mqtt.model import BrilliantDevice
from tests.fakes import FakeMqtt, _RawDevice, _StartHarness
from tests.test_main import _hot_poll_settings, _install_session_loop_clock, _SessionLoopClock
from tests.test_mesh_availability_ownership import _BrokerGate, _closed, _fault, _native, _turns
from tests.test_mesh_capacity_removal import _load, _Rig


@pytest.mark.parametrize("outcome", ["reconcile", "shutdown", "reconnect", "resync"])
async def test_actual_loss_tick_keeps_panel_loop_running_and_joins_old_owner_at_exit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, outcome: str
) -> None:
    harness = _StartHarness(monkeypatch, gated_writes=True)
    harness.write_release.set()
    adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
    raw = _RawDevice("ble_mesh", {"load": _load(), "blocker": _load()})

    class SessionMqtt(FakeMqtt):
        def consume_transport_overload(self) -> bool:
            return False

    mqtt = SessionMqtt()
    permits: asyncio.Queue[None] = asyncio.Queue()
    loop_ready = asyncio.Event()
    sleeping: list[int] = []
    panel_polls: list[int] = []
    bridges: dict[str, Bridge] = {}
    leaders: list[MeshLeader] = []

    async def on_sleep(number: int) -> None:
        sleeping.append(number)
        loop_ready.set()
        await permits.get()

    clock = _SessionLoopClock(on_sleep=on_sleep)
    _install_session_loop_clock(monkeypatch, clock)
    original_start = adapter.start

    async def start() -> None:
        await original_start()

        async def get_device(device_id: str) -> _RawDevice:
            return raw if device_id == "ble_mesh" else _RawDevice(device_id, {})

        monkeypatch.setattr(harness.observers[0], "get_device", get_device, raising=False)

    monkeypatch.setattr(adapter, "start", start)
    monkeypatch.setattr(main_module, "RpcBusAdapter", lambda **kwargs: adapter)
    monkeypatch.setattr(main_module, "AioMqttAdapter", lambda *args, **kwargs: mqtt)

    def bridge_factory(*args: Any, **kwargs: Any) -> Bridge:
        bridge = Bridge(*args, **kwargs)
        panel = str(args[2])
        bridges[panel] = bridge
        if panel != "mesh":
            poll = bridge.poll_once

            async def panel_poll(devices: list[BrilliantDevice] | None = None) -> None:
                await poll(devices)
                panel_polls.append(len(sleeping))

            monkeypatch.setattr(bridge, "poll_once", panel_poll)
        return bridge

    def leader_factory(*args: Any, **kwargs: Any) -> MeshLeader:
        kwargs["clock"] = clock
        leader = MeshLeader(*args, **kwargs)
        leaders.append(leader)
        return leader

    monkeypatch.setattr(main_module, "Bridge", bridge_factory)
    monkeypatch.setattr(main_module, "MeshLeader", leader_factory)
    settings = _hot_poll_settings(mesh=True, hot_poll_seconds=1)
    object.__setattr__(settings, "mesh_heartbeat_seconds", 1)
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
    object.__setattr__(settings, "motion_desired_state_dir", str(tmp_path / "desired"))
    session = asyncio.create_task(main_module._run_session(settings, None, None))
    gate: _BrokerGate | None = None

    async def tick() -> None:
        previous = len(sleeping)
        permits.put_nowait(None)
        await _turns(300)
        if session.done():
            await session
        assert len(sleeping) == previous + 1, "real leader.tick blocked the shared panel loop"

    try:
        await asyncio.wait_for(loop_ready.wait(), 2)
        assert sleeping == [1], "session did not reach the shared loop"
        await tick()
        await tick()
        leader = leaders[0]
        assert leader.is_leader
        rig = _Rig(harness, adapter, bridges["mesh"], mqtt, raw)
        assert rig.bridge._mesh_availability == "online"
        offset = len(mqtt.published)
        await mqtt.inject("brilliant/mesh/availability", "offline")
        await _turns()
        assert rig.availability(offset) == ["online"]
        gate = _BrokerGate(rig, monkeypatch, "offline", resistant=True)
        await _fault(rig)
        await gate.started()
        await mqtt.inject(MESH_LEADER_TOPIC, json.dumps({"panel": "attic", "priority": 1}))
        polls_before_loss = len(panel_polls)
        await tick()
        assert not leader.is_leader
        assert rig.bridge._mesh_availability is None
        await _closed(rig)
        assert len(panel_polls) == polls_before_loss + 1
        assert gate.cancelled.is_set(), "lifecycle teardown did not cancel the owner"
        assert gate.active == 1
        assert rig.bridge._mesh_feedback_tasks, "teardown forgot its cancellation-resistant owner"
        await tick()
        assert len(panel_polls) == polls_before_loss + 2
        # The election changes is_leader before invoking on_acquire. The Bridge
        # itself must reject reads/pushes/starts while the old lifecycle lives.
        clock.advance(4)
        await tick()
        await tick()
        assert leader.is_leader
        attempts = list(gate.attempts)
        await rig.bridge.reconcile()
        adapter._dispatch_raw_device(raw)
        await _turns()
        await _closed(rig)
        assert gate.attempts == attempts
        assert gate.maximum == 1
        assert rig.bridge._mesh_availability is None
        if outcome == "shutdown":
            session.cancel()
            await _turns()
            assert not session.done(), "final shutdown abandoned the actual-exit barrier"
            assert mqtt.disconnect_count == 0
            assert not harness.observers[0].shut_down
            gate.release.set()
            with pytest.raises(asyncio.CancelledError):
                await session
            assert mqtt.disconnect_count == 1
            assert not rig.bridge._mesh_feedback_tasks
        else:
            gate.release.set()
            await _turns()
            assert rig.bridge._mesh_availability is None
            assert not rig.bridge._mesh_feedback_tasks
            if outcome == "reconcile":
                await rig.bridge.reconcile()
                await _turns()
            else:
                members = raw.peripherals
                raw.peripherals = {}
                if outcome == "reconnect":
                    adapter._on_proc_reconnect()
                    await _turns(300)
                else:
                    clock.advance(settings.resync_seconds)
                    await tick()
                assert not rig.bridge.mesh_native_ready()
                primary = "brilliant/mesh/load/set"
                assert primary not in mqtt.subscriptions
                raw.peripherals = members
                await tick()
                assert leader.is_leader
                assert primary in mqtt.subscriptions
                assert primary + "_enable_motion_score" in mqtt.subscriptions
                await mqtt.inject(primary, '{"state":"OFF"}')
                assert harness.write_starts == ["ble_mesh"]
            assert rig.availability()[-1] == "online"
            assert rig.bridge._mesh_availability == "online"
            await _native(rig)
            assert gate.maximum == 1
            assert not rig.bridge._mesh_feedback_tasks
    finally:
        if gate is not None:
            gate.release.set()
        session.cancel()
        await asyncio.gather(session, return_exceptions=True)
