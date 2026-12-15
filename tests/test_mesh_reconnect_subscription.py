"""A notification-fed mirror cannot prove a mesh subscription after reconnect."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from brilliant_mqtt import bus as bus_module
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.write_admission import WriteCancelled
from tests.fakes import _RawDevice
from tests.test_mesh_availability_ownership import (
    INFRASTRUCTURE,
    _add_infrastructure,
    _closed,
    _turns,
)
from tests.test_mesh_capacity_removal import _Rig, _until
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


@pytest.mark.parametrize("fault", ["error", "timeout", "blocked"])
async def test_partial_subscription_preserves_panel_and_fences_mesh(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    rig = capacity_rig
    _add_infrastructure(rig)
    await rig.bridge.reconcile()
    stale = await rig.adapter.get_all()
    await rig.bridge.poll_once(stale)
    await rig.drain()
    offset = len(rig.mqtt.published)
    observer = rig.harness.observers[0]
    subscribe = observer.subscribe
    attempts: list[str] = []
    blocked = asyncio.Event()
    release = asyncio.Event()
    recovered = asyncio.Event()
    monkeypatch.setattr(bus_module, "_RESUBSCRIBE_BACKOFF_S", 0)

    async def gated(request: Any) -> None:
        attempts.append(request.device_id)
        if request.device_id == "ble_mesh":
            if attempts.count("ble_mesh") == 1:
                if fault == "error":
                    raise RuntimeError("synthetic mesh subscription failure")
                if fault == "timeout":
                    raise asyncio.TimeoutError
            blocked.set()
            await release.wait()
        await subscribe(request)
        if request.device_id == "ble_mesh":
            recovered.set()

    monkeypatch.setattr(observer, "subscribe", gated)
    try:
        rig.harness.procs[0].reconnect_cbs[0]()
        await _until(blocked.is_set)
        await rig.bridge.poll_once(stale)
        for _ in range(2):
            await observer.handle_notification(
                notification=SimpleNamespace(
                    updated_device=_RawDevice("own-device", {}),
                    deleted=False,
                    modified_peripherals=[],
                )
            )
            await rig.bridge.poll_once(await rig.adapter.get_all())
            await rig.bridge.reconcile()
        await rig.drain()
        assert rig.availability(offset) and set(rig.availability(offset)) == {"offline"}
        assert not rig.bridge.mesh_native_ready()
        await _closed(rig)
        await _closed(rig, INFRASTRUCTURE)
        with pytest.raises(WriteCancelled):
            await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
        await rig.adapter.set_variables("own-device", "wired", [VarSet("on", "1")])
        assert rig.harness.write_starts == ["own-device"]

        release.set()
        await _until(recovered.is_set)
        await _turns()
        assert attempts == ["own-device"] + ["ble_mesh"] * (1 if fault == "blocked" else 2)
        await _closed(rig)
        # A successful subscribe cannot recycle an older snapshot or an empty one.
        await rig.bridge.poll_once(stale)
        fitting = rig.raw.peripherals
        rig.raw.peripherals = {}
        await rig.bridge.poll_once()
        await _closed(rig)
        rig.raw.peripherals = fitting
        await rig.bridge.poll_once()
        await rig.drain()
        assert rig.availability(offset)[-1] == "online"
        await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
        assert rig.harness.write_starts == ["own-device", "ble_mesh"]
    finally:
        release.set()


async def test_obsolete_subscription_success_cannot_reopen_newer_generation(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    observer = rig.harness.observers[0]
    subscribe = observer.subscribe
    releases = [asyncio.Event(), asyncio.Event()]
    started: list[asyncio.Event] = []

    async def gated(request: Any) -> None:
        if request.device_id == "ble_mesh":
            gate = releases[len(started)]
            started.append(gate)
            await gate.wait()
        await subscribe(request)

    monkeypatch.setattr(observer, "subscribe", gated)
    rig.adapter.on_reconnect(rig.bridge.reconcile)
    try:
        rig.adapter._on_proc_reconnect()
        await _until(lambda: len(started) == 1)
        rig.adapter._on_proc_reconnect()
        await _until(lambda: len(started) == 2)
        releases[0].set()
        await _turns()
        await rig.bridge.reconcile()
        await rig.drain()
        assert rig.availability()[-1] == "offline"
        await _closed(rig)
        releases[1].set()
        await _until(rig.bridge.mesh_native_ready)
        assert rig.availability()[-1] == "online"
    finally:
        for gate in releases:
            gate.set()
