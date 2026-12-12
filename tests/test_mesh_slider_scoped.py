"""Scoped slider verification cannot admit new or changed mesh bindings."""

from __future__ import annotations

import pytest

from tests.fakes import _RawVariable
from tests.test_mesh_boundary_review import _config, _install_config
from tests.test_mesh_capacity_removal import _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


@pytest.mark.parametrize(
    "case", ["unknown", "incoming", "changed_type", "motion", "admitted_motion", "load", "wrong_id"]
)
async def test_healthy_read_withholds_unqualified_slider_snapshots(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    pid = "switch_config:abc"
    if case in ("changed_type", "motion"):
        await _install_config(rig)
    elif case == "admitted_motion":
        config = _config()
        config.peripheral_type = 20
        rig.raw.peripherals[pid] = config
        await rig.bridge.reconcile()
    elif case == "incoming":
        rig.raw.peripherals[pid] = _config()
    elif case == "load":
        rig.raw.peripherals[pid] = rig.raw.peripherals["load"]
        await rig.bridge.reconcile()
    elif case == "wrong_id":
        pid = "other:abc"
        rig.raw.peripherals[pid] = _config()
        await rig.bridge.reconcile()

    touched: list[str] = []

    class Candidate:
        name = "Scoped configuration"
        peripheral_type = {"changed_type": 27, "motion": 20}.get(case, 72)

        @property
        def variables(self) -> dict[str, _RawVariable]:
            touched.append("variables")
            return {"slider_config": _RawVariable("unexpected")}

    async def read(device_id: str, peripheral_id: str) -> Candidate:
        return Candidate()

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", read, raising=False)
    assert await rig.adapter.get_slider_readback(pid) is None
    devices = await rig.adapter.get_all()
    tracked = rig.bridge._tracked_mesh_ids()
    assert await rig.adapter.get_peripheral("ble_mesh", pid) is None
    assert await rig.adapter.get_slider_readback(pid) is None
    assert not touched
    assert rig.bridge._tracked_mesh_ids() == tracked
    await rig.bridge.poll_once(devices)


async def test_healthy_scoped_slider_read_does_not_mutate_the_binding_or_settle_delivery(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    config = await _install_config(rig)
    pid = "switch_config:abc"
    assert rig.raw.peripherals is not None
    devices = await rig.adapter.get_all()
    before = rig.bridge._devices[pid]
    generation = rig.bridge._command_generation[pid]

    async def read(device_id: str, peripheral_id: str) -> object:
        return config

    monkeypatch.setattr(rig.harness.observers[0], "get_peripheral", read, raising=False)
    assert await rig.adapter.get_peripheral("ble_mesh", pid) is None
    verification = await rig.adapter.get_slider_readback(pid)
    assert verification is not None
    assert verification.variables["slider_config"].value == config.variables["slider_config"].value
    assert rig.bridge._devices[pid] is before
    assert rig.bridge._command_generation[pid] == generation
    assert not rig.bridge.mesh_native_ready()
    await rig.bridge.poll_once(devices)
    assert rig.bridge.mesh_native_ready()
