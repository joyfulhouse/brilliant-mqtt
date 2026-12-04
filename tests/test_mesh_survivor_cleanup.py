"""Healthy mesh observations remain usable beside bounded retirement debt."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace

import pytest

from brilliant_mqtt.desired_state import DesiredState
from tests.fakes import FakeClock, FakeSleeper
from tests.test_mesh_capacity_removal import (
    _load,
    _report,
    _Rig,
    _thirty_fields,
    _track_work,
    _until,
    _Work,
)
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


async def _pushes(rig: _Rig) -> None:
    while rig.adapter._push_tasks:
        await asyncio.wait_for(asyncio.gather(*tuple(rig.adapter._push_tasks.values())), 2)


async def _notify(rig: _Rig, reports: list[SimpleNamespace]) -> None:
    await rig.harness.observers[0].handle_notification(
        notification=SimpleNamespace(
            updated_device=rig.raw, deleted=False, modified_peripherals=reports
        )
    )


def _positive(rig: _Rig, pid: str, value: str) -> SimpleNamespace:
    assert rig.raw.peripherals is not None
    rig.raw.peripherals[pid].variables["on"].value = value
    report = _report(pid)
    report.modified_variables[0].variable.value = value
    return report


def _states(rig: _Rig, pid: str, offset: int = 0) -> list[dict[str, object]]:
    return [
        json.loads(payload)
        for topic, payload, _ in rig.mqtt.published[offset:]
        if topic == f"brilliant/mesh/{pid}/state" and payload
    ]


@dataclass
class _Cleanup:
    mode: str
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    retry_allowed: bool = False
    attempts: int = 0

    def install(self, rig: _Rig, patch: pytest.MonkeyPatch) -> None:
        original = rig.mqtt.unsubscribe

        async def unsubscribe(topic: str) -> None:
            if topic == "brilliant/mesh/load/set" and not self.retry_allowed:
                self.attempts += 1
                self.entered.set()
                if self.mode == "failed":
                    raise RuntimeError("synthetic unsubscribe failure")
                await self.release.wait()
            await original(topic)

        patch.setattr(rig.mqtt, "unsubscribe", unsubscribe)

    async def finish(self, rig: _Rig) -> None:
        self.retry_allowed = True
        self.release.set()
        await rig.drain()
        await rig.bridge.reconcile()


@pytest.mark.parametrize("write", ("auxiliary", "maintenance"))
@pytest.mark.parametrize("cleanup", ("blocked", "failed"))
@pytest.mark.parametrize("new_source", (False, True))
async def test_healthy_issued_completion_keeps_binding_across_unrelated_retirement(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    write: str,
    cleanup: str,
    new_source: bool,
) -> None:
    rig = capacity_rig
    debt = _Cleanup(cleanup)
    debt.install(rig, monkeypatch)
    generation = rig.bridge._command_generation["blocker"]
    key = ("blocker", "enable_motion_score")
    rig.harness.write_release.clear()
    if write == "maintenance":
        desired = DesiredState(tmp_path / "desired.json")
        desired.record("blocker", "enable_motion_score", "0")
        rig.bridge._desired = desired
        rig.bridge._reassert_retry_interval_s[key] = 120.0
        issued = asyncio.create_task(rig.bridge.poll_once())
    else:
        issued = asyncio.create_task(
            rig.mqtt.inject("brilliant/mesh/blocker/set_enable_motion_score", "OFF")
        )
    try:
        await _until(lambda: rig.harness.writes_in_flight == 1)
        (native,) = rig.adapter._write_tasks
        assert rig.raw.peripherals is not None
        rig.raw.peripherals.pop("load")
        await _notify(rig, [_report("load", deleted=True)])
        await asyncio.wait_for(debt.entered.wait(), 2)
        if new_source:
            rig.adapter._on_proc_reconnect()
            await _notify(rig, [_positive(rig, "blocker", "1")])
            await _pushes(rig)
        rig.harness.write_release.set()
        assert await asyncio.wait_for(native, 2) == repr("ok")
        await asyncio.wait_for(issued, 2)
        assert rig.bridge._command_generation["blocker"] == generation
        expected = "1" if new_source else "0"
        assert rig.bridge._devices["blocker"].variables["enable_motion_score"].value == expected
        assert _states(rig, "blocker")[-1]["enable_motion_score"] is new_source
        if write == "maintenance":
            if new_source:
                assert rig.bridge._reassert_retry_interval_s[key] == 120.0
            else:
                assert key not in rig.bridge._reassert_retry_interval_s
        assert rig.availability()[-1] == "online"
        await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}')
        assert rig.harness.write_starts == ["ble_mesh", "ble_mesh"]
    finally:
        rig.harness.write_release.set()
        await asyncio.gather(issued, return_exceptions=True)
        rig.bridge._desired = None
        await debt.finish(rig)


@pytest.mark.parametrize("cleanup", ("blocked", "failed"))
@pytest.mark.parametrize("observation", ("telemetry", "matching", "contradicting"))
@pytest.mark.parametrize("gate", (False, True), ids=("portable", "retirement-gated"))
async def test_healthy_observation_and_command_survive_unrelated_cleanup(
    capacity_rig: _Rig,
    monkeypatch: pytest.MonkeyPatch,
    cleanup: str,
    observation: str,
    gate: bool,
) -> None:
    rig = capacity_rig
    debt = _Cleanup(cleanup)
    debt.install(rig, monkeypatch)
    clock, sleeper = FakeClock(), FakeSleeper()
    rig.bridge._clock = clock
    rig.bridge._sleep = sleeper
    assert rig.raw.peripherals is not None
    if observation != "telemetry":
        await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}')
        assert rig.bridge._pending_mesh["blocker"].last_observed_at is None
        # Main delivers this copied mirror too; keep it toward the accepted OFF.
        rig.raw.peripherals["blocker"].variables["on"].value = "0"
    clock.advance(1)
    rig.raw.peripherals.pop("load")
    await _notify(rig, [_report("load", deleted=True)])
    try:
        if gate:
            await asyncio.wait_for(debt.entered.wait(), 2)
        else:
            # Main has no native retirement callback; do not require that gate.
            await _pushes(rig)
            await asyncio.sleep(0)
        observed_before = (
            rig.bridge._pending_mesh["blocker"].last_observed_at
            if observation != "telemetry"
            else None
        )
        clock.advance(80)
        value = "1" if observation == "contradicting" else "0"
        await _notify(rig, [_positive(rig, "blocker", value)])
        await _pushes(rig)
        state = _states(rig, "blocker")[-1]
        if observation == "matching":
            assert rig.bridge._pending_mesh["blocker"].last_observed_at is not None
            assert rig.bridge._pending_mesh["blocker"].last_observed_at != observed_before
            assert state["state"] is None
            assert state["mesh_write_status"] == "pending"
            timer = rig.bridge._mesh_confirm_tasks["blocker"]
            await sleeper.release_all()
            await asyncio.wait_for(timer, 2)
            assert "blocker" not in rig.bridge._pending_mesh
            assert _states(rig, "blocker")[-1]["state"] == "OFF"
            assert _states(rig, "blocker")[-1]["mesh_write_status"] == "idle"
        elif observation == "contradicting":
            assert "blocker" not in rig.bridge._pending_mesh
            assert state["state"] == "ON"
            assert state["mesh_write_status"] == "contradicted"
        else:
            assert state["state"] == "OFF"
        assert rig.availability()[-1] == "online"
        assert "brilliant/mesh/blocker/set" in rig.mqtt.subscriptions
        starts = len(rig.harness.write_starts)
        await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"ON"}')
        assert len(rig.harness.write_starts) == starts + 1
        assert rig.bridge._pending_mesh["blocker"].targets == {"on": "1"}
        if gate:
            assert debt.attempts >= 1
            assert "brilliant/mesh/load/set" not in rig.bridge._by_cmd_topic
    finally:
        await debt.finish(rig)


@pytest.mark.parametrize("cleanup", ("blocked", "failed"))
async def test_retiring_positive_member_stays_rejected_until_cleanup_and_readmission(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, cleanup: str
) -> None:
    rig = capacity_rig
    debt = _Cleanup(cleanup)
    debt.install(rig, monkeypatch)
    assert rig.raw.peripherals is not None
    retired = rig.bridge._devices["load"]
    raw = rig.raw.peripherals.pop("load")
    await _notify(rig, [_report("load", deleted=True)])
    try:
        await asyncio.wait_for(debt.entered.wait(), 2)
        rig.raw.peripherals["load"] = raw
        offset = len(rig.mqtt.published)
        await _notify(rig, [_positive(rig, "load", "0"), _positive(rig, "blocker", "0")])
        await _pushes(rig)
        assert rig.bridge._devices["load"] is retired
        assert _states(rig, "load", offset) == []
        await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
        await rig.mqtt.inject("brilliant/mesh/load/set_enable_motion_score", "OFF")
        assert rig.harness.write_starts == []
        assert "load" not in rig.bridge._pending_mesh
        assert _states(rig, "blocker")[-1]["state"] == "OFF"
        assert rig.availability()[-1] == "online"
    finally:
        await debt.finish(rig)
    states = [
        payload
        for topic, payload, _ in rig.mqtt.published[offset:]
        if topic == "brilliant/mesh/load/state"
    ]
    assert states[0] == ""
    assert json.loads(states[-1])["state"] == "OFF"
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"ON"}')
    assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("cleanup", ("blocked", "failed"))
@pytest.mark.parametrize("incoming", (255, 256))
async def test_cleanup_debt_counts_in_fitting_and_overflow_union_before_fields(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, cleanup: str, incoming: int
) -> None:
    rig = capacity_rig
    debt = _Cleanup(cleanup)
    debt.install(rig, monkeypatch)
    assert rig.raw.peripherals is not None
    rig.raw.peripherals.pop("load")
    await _notify(rig, [_report("load", deleted=True)])
    try:
        await asyncio.wait_for(debt.entered.wait(), 2)
        work = _Work()
        inventory, reports = _thirty_fields(incoming, work)
        inventory["candidate"] = inventory.pop("load")
        reports[0].peripheral_id = "candidate"
        rig.raw.peripherals = inventory
        work.raw = work.delta = 0
        _track_work(rig, monkeypatch, work)
        await _notify(rig, reports)
        await _pushes(rig)
        if incoming == 255:
            assert work.raw > 0 and work.delta > 0
            assert work.variables >= 255 * 30
            assert set(rig.bridge._devices) == {"load", *inventory}
            assert len(rig.bridge._devices) == 256
            assert rig.availability()[-1] == "online"
            await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}')
            assert rig.harness.write_starts == ["ble_mesh"]
        else:
            assert (
                work.raw,
                work.delta,
                work.normalized,
                work.variables,
                work.devices,
                work.holders,
                work.remembered,
                work.routed,
            ) == (0, 0, 0, 0, 0, 0, 0, 0), work
            assert rig.bridge._by_cmd_topic == {}
            await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}')
            assert rig.harness.write_starts == []
    finally:
        debt.retry_allowed = True
        debt.release.set()
        await rig.drain()
    if incoming == 256:
        assert rig.availability()[-1] == "offline"
        assert rig.bridge._devices == {}


@pytest.mark.parametrize("cleanup", ("blocked", "failed"))
async def test_same_frame_deletion_delivers_coherent_survivor_value(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, cleanup: str
) -> None:
    rig = capacity_rig
    debt = _Cleanup(cleanup)
    debt.install(rig, monkeypatch)
    assert rig.raw.peripherals is not None
    rig.raw.peripherals.pop("load")
    await _notify(rig, [_report("load", deleted=True), _positive(rig, "blocker", "0")])
    try:
        await asyncio.wait_for(debt.entered.wait(), 2)
        await _pushes(rig)
        assert _states(rig, "blocker")[-1]["state"] == "OFF"
        assert rig.availability()[-1] == "online"
        await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
        assert rig.harness.write_starts == []
        await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}')
        assert rig.harness.write_starts == ["ble_mesh"]
    finally:
        await debt.finish(rig)


@pytest.mark.parametrize("cleanup", ("blocked", "failed"))
@pytest.mark.parametrize("copied", ("0", "1"))
async def test_deletion_only_frame_does_not_settle_copied_survivor_pending_write(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, cleanup: str, copied: str
) -> None:
    rig = capacity_rig
    debt = _Cleanup(cleanup)
    debt.install(rig, monkeypatch)
    await rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}')
    pending = rig.bridge._pending_mesh["blocker"]
    assert pending.last_observed_at is None
    assert rig.raw.peripherals is not None
    rig.raw.peripherals.pop("load")
    rig.raw.peripherals["blocker"].variables["on"].value = copied
    await _notify(rig, [_report("load", deleted=True)])
    try:
        await asyncio.wait_for(debt.entered.wait(), 2)
        await _pushes(rig)
        assert rig.bridge._pending_mesh.get("blocker") is pending
        assert pending.last_observed_at is None
        assert _states(rig, "blocker")[-1]["mesh_write_status"] == "pending"
        await _notify(rig, [_positive(rig, "blocker", "0")])
        await _pushes(rig)
        assert rig.bridge._pending_mesh.get("blocker") is pending
        assert pending.last_observed_at is not None
        assert _states(rig, "blocker")[-1]["state"] is None
        assert rig.availability()[-1] == "online"
    finally:
        await debt.finish(rig)


@pytest.mark.parametrize("boundary", ("deletion", "overflow"))
async def test_retirement_boundary_still_rejects_older_capture_and_full_overflow(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    entered, release = asyncio.Event(), asyncio.Event()
    original = rig.mqtt.publish

    async def publish(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == "brilliant/mesh/load/state" and payload:
            entered.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
        await original(topic, payload, retain, qos)

    monkeypatch.setattr(rig.mqtt, "publish", publish)
    offset = len(rig.mqtt.published)
    await _notify(rig, [_positive(rig, "load", "0"), _positive(rig, "blocker", "0")])
    try:
        await asyncio.wait_for(entered.wait(), 2)
        if boundary == "deletion":
            rig.raw.peripherals.pop("load")
            await _notify(rig, [_report("load", deleted=True), _positive(rig, "blocker", "1")])
        else:
            rig.raw.peripherals = {f"overflow-{i}": _load() for i in range(257)}
            await _notify(rig, [_report(pid) for pid in rig.raw.peripherals])
    finally:
        release.set()
    await rig.drain()
    assert all(state["state"] != "OFF" for state in _states(rig, "blocker", offset))
    if boundary == "deletion":
        assert _states(rig, "blocker")[-1]["state"] == "ON"
        assert rig.availability()[-1] == "online"
        assert "brilliant/mesh/blocker/set" in rig.mqtt.subscriptions
    else:
        assert rig.availability()[-1] == "offline"
        assert rig.bridge._devices == {}
        assert rig.bridge._by_cmd_topic == {}
