"""Connected observer, admission and retained availability schedules for #297."""

import copy
from types import SimpleNamespace

import pytest

from tests.fakes import _RawDevice, _RawPeripheral
from tests.mesh_regression_support import turns
from tests.test_mesh_bridge_integration import Connected
from tests.test_mesh_bridge_integration import connected as connected
from tests.test_mesh_bus_ingress import delta
from tests.test_mesh_review_corrections import delayed_poll
from tests.test_mesh_round5_corrections import availability

COMMAND = "brilliant/mesh/load/set"


async def push(rig: Connected, raw: _RawDevice, changes: list[object] | None) -> None:
    await rig.harness.observers[0].handle_notification(
        SimpleNamespace(updated_device=raw, deleted=False, modified_peripherals=changes)
    )
    await turns(100)


@pytest.mark.parametrize("size", [256, 257])
@pytest.mark.parametrize("prefix", ["deletion", "mixed"])
async def test_deletion_before_positive_inventory(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, size: int, prefix: str
) -> None:
    rig = connected
    registry = rig.bridge.mesh_registry
    assert registry is not None and rig.raw.peripherals is not None
    raw = rig.raw.peripherals
    raw.update({f"new-{i}": copy.deepcopy(raw["blocker"]) for i in range(size - 2)})
    changes = [delta("gone", deleted=True)]
    if prefix == "mixed":
        changes.extend(delta(f"missing-{i}", "on") for i in range(300))
        raw["copied"] = copy.deepcopy(raw["blocker"])
        changes.append(SimpleNamespace(peripheral_id="copied", modified_variables=None))
    changes.extend(delta(pid, "on") for pid in raw if pid != "copied")
    reads: list[str] = []

    async def unexpected_read(device_id: str) -> None:
        reads.append(device_id)

    monkeypatch.setattr(rig.harness.observers[0], "get_device", unexpected_read)
    await push(rig, rig.raw, changes)
    rig.harness.write_release.set()
    await rig.mqtt.inject(COMMAND, '{"state":"OFF"}')
    assert not reads and not rig.adapter.consume_mesh_fatal()
    assert registry.current("copied") is None
    if size == 257:
        assert not rig.harness.write_starts
        assert registry.disabled and not registry.owners
        assert registry.inventory_count == 257
    else:
        assert not registry.disabled and len(registry.owners) == 256
        assert rig.harness.write_starts == ["ble_mesh"]


@pytest.mark.parametrize("duplicate", [False, True])
async def test_truncated_batch_must_not_drop_explicit_known_load_removal(
    connected: Connected,
    duplicate: bool,
) -> None:
    rig = connected
    registry = rig.bridge.mesh_registry
    assert registry is not None and rig.raw.peripherals is not None
    del rig.raw.peripherals["load"]
    changes = [delta(f"gone-{i}", deleted=True) for i in range(257)]
    if duplicate:
        changes.extend([delta("blocker", "on"), delta("blocker", "power")])
    await push(rig, rig.raw, [*changes, delta("load", deleted=True)])
    rig.harness.write_release.set()
    await rig.mqtt.inject(COMMAND, '{"state":"OFF"}')
    assert not rig.harness.write_starts
    assert not registry.disabled and registry.current("load") is None
    assert COMMAND not in rig.mqtt.subscriptions
    assert rig.bridge._resolve_mesh_owner("brilliant/mesh/blocker/set") is rig.owner("blocker")


@pytest.mark.parametrize("shape", ["unmarked", "other", "malformed", "explicit", "read"])
async def test_retyped_known_pid_needs_positive_binding_evidence(
    connected: Connected, shape: str
) -> None:
    rig = connected
    assert rig.raw.peripherals is not None
    light = rig.raw.peripherals["load"]
    sensor = _RawPeripheral("1", "movement_detected")
    sensor.peripheral_type = 5
    rig.raw.peripherals["load"] = sensor
    await rig.bridge.poll_once()
    owner = rig.owner()
    assert COMMAND not in rig.mqtt.subscriptions
    mirror = copy.deepcopy(rig.raw)
    assert mirror.peripherals is not None
    mirror.peripherals["load"] = light
    if shape in ("explicit", "read"):
        rig.raw.peripherals["load"] = light
    if shape == "read":
        await rig.bridge.poll_once()
    else:
        changes = {
            "other": [delta("blocker", "on")],
            "malformed": [delta("load", "on", "on")],
            "explicit": [delta("load", "on")],
        }.get(shape)
        await push(rig, mirror, changes)
    rig.harness.write_release.set()
    await rig.mqtt.inject(COMMAND, '{"state":"OFF"}')
    if shape in ("explicit", "read"):
        assert rig.owner() is not owner and rig.owner().metadata.peripheral_type == 27
        assert COMMAND in rig.mqtt.subscriptions and rig.harness.write_starts == ["ble_mesh"]
    else:
        assert not rig.harness.write_starts
        assert rig.owner() is owner and owner.metadata.peripheral_type == 5
        assert COMMAND not in rig.mqtt.subscriptions


@pytest.mark.parametrize("change", ["absence", "unsupported"])
async def test_neutral_mirror_cannot_fence_a_trusted_removal(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    rig = connected
    registry = rig.bridge.mesh_registry
    assert registry is not None
    snapshot = copy.deepcopy(rig.raw)
    assert snapshot.peripherals is not None
    if change == "absence":
        del snapshot.peripherals["load"]
    else:
        snapshot.peripherals["load"].peripheral_type = 0
    async with delayed_poll(rig, monkeypatch, snapshot):
        await push(rig, rig.raw, None)
    rig.harness.write_release.set()
    await rig.mqtt.inject(COMMAND, '{"state":"OFF"}')
    assert not rig.harness.write_starts
    assert registry.current("load") is None and COMMAND not in rig.mqtt.subscriptions


@pytest.mark.parametrize("infrastructure", [False, True])
async def test_warm_readiness_survives_native_return_without_offline_pulse(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, infrastructure: bool
) -> None:
    rig = connected
    registry = rig.bridge.mesh_registry
    assert registry is not None and rig.raw.peripherals is not None
    if infrastructure:
        config = _RawPeripheral()
        config.peripheral_type = 0
        rig.raw.peripherals["switch_configuration"] = config
        await rig.bridge.poll_once()
    owners = registry.owners
    assert availability(rig) == "online" and len(owners) == 2
    start = len(rig.mqtt.published)
    rig.harness.write_release.set()
    async with delayed_poll(rig, monkeypatch, copy.deepcopy(rig.raw)):
        await rig.mqtt.inject("brilliant/mesh/load/set_enable_motion_score", "ON")
        assert rig.harness.write_starts == ["ble_mesh"]
    await turns(100)
    assert registry.owners == owners and not registry.retired
    assert registry.inventory_count == len(rig.raw.peripherals)
    assert registry.inventory_ready and availability(rig) == "online"
    assert all(
        payload == "online" and retain
        for topic, payload, retain in rig.mqtt.published[start:]
        if topic == "brilliant/mesh/availability"
    )
