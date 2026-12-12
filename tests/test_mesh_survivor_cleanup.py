"""Healthy mesh observations remain usable beside bounded retirement debt."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field
from types import SimpleNamespace

import pytest

from tests.test_mesh_capacity_removal import (
    _load,
    _report,
    _Rig,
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


@pytest.mark.parametrize("boundary", ("overflow",))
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
