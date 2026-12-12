"""Quality-review races on the native adapter and existing Bridge lifecycle."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from tests.test_mesh_capacity_removal import _load, _report, _Rig
from tests.test_mesh_capacity_removal import capacity_rig as capacity_rig


def _positive_reports(rig: _Rig) -> list[SimpleNamespace]:
    assert rig.raw.peripherals is not None
    reports = []
    for pid, raw in rig.raw.peripherals.items():
        report = _report(pid)
        report.modified_variables[0].variable.value = str(raw.variables["on"].value)
        reports.append(report)
    return reports


@pytest.mark.parametrize("new_source", (False, True))
async def test_quality_overflow_current_read_still_revokes_fitting_service(
    capacity_rig: _Rig, new_source: bool
) -> None:
    rig = capacity_rig
    assert rig.raw.peripherals is not None
    rig.raw.peripherals["new"] = _load()
    await rig.notify(_positive_reports(rig))
    if new_source:
        rig.adapter._on_proc_reconnect()
    rig.raw.peripherals = {f"current-{i}": _load() for i in range(257)}
    await rig.adapter.get_all()
    await rig.drain()
    assert rig.availability()[-1] == "offline"
    assert not rig.bridge._by_cmd_topic
    assert not rig.bridge._devices
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    assert rig.harness.write_starts == []
