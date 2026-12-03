"""Round-five production adapter regressions: admission, retirement and repair."""

import asyncio
import copy
import threading
from types import SimpleNamespace

import pytest

from tests.mesh_regression_support import turns
from tests.test_mesh_bridge_integration import Connected
from tests.test_mesh_bridge_integration import connected as connected
from tests.test_mesh_bus_ingress import delta
from tests.test_mesh_review_corrections import delayed_poll, states


def availability(rig: Connected) -> str:
    return [p for t, p, _ in rig.mqtt.published if t == "brilliant/mesh/availability"][-1]


@pytest.mark.parametrize("shape", ["unmarked", "duplicate_other"])
async def test_neutral_mirror_keeps_safe_known_owner_metadata(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, shape: str
) -> None:
    rig = connected
    owner = rig.owner()
    mirror = copy.deepcopy(rig.raw)
    assert mirror.peripherals is not None
    from tests.fakes import _RawVariable

    mirror.peripherals["load"].variables["display_name"] = _RawVariable("Known renamed load")
    mirror.peripherals["load"].variables["on"].value = "0"
    frame = SimpleNamespace(updated_device=mirror, deleted=False)
    if shape == "duplicate_other":
        frame.modified_peripherals = [delta("blocker", "on"), delta("blocker", "power")]

    async def no_read(device_id: str) -> None:
        raise AssertionError("neutral metadata must not introduce a native read")

    monkeypatch.setattr(rig.harness.observers[0], "get_device", no_read)
    await rig.harness.observers[0].handle_notification(frame)
    await turns(100)
    assert rig.owner() is owner and owner.metadata.name == "Known renamed load"
    assert rig.bridge._resolve_mesh_owner("brilliant/mesh/load/set") is owner
    assert states(rig)[-1]["state"] == "ON"
    assert not rig.harness.write_starts


@pytest.mark.parametrize("shape", ["unmarked", "duplicate_other", "explicit_other"])
async def test_copied_oversize_mirror_cannot_consume_capacity(
    connected: Connected, shape: str
) -> None:
    rig = connected
    registry = rig.bridge.mesh_registry
    assert registry is not None and rig.raw.peripherals is not None
    owners = registry.owners
    mirror = copy.deepcopy(rig.raw)
    assert mirror.peripherals is not None
    mirror.peripherals.update(
        {f"copied-{i}": copy.deepcopy(mirror.peripherals["blocker"]) for i in range(255)}
    )
    frame = SimpleNamespace(updated_device=mirror, deleted=False)
    if shape == "duplicate_other":
        frame.modified_peripherals = [delta("blocker", "on"), delta("blocker", "power")]
    elif shape == "explicit_other":
        frame.modified_peripherals = [delta("blocker", "on")]
    await rig.harness.observers[0].handle_notification(frame)
    await turns(100)
    assert not registry.disabled and registry.owners == owners and not registry.retired
    assert availability(rig) == "online"
    assert not rig.harness.write_starts


@pytest.mark.parametrize("origin", ["inventory", "explicit_push"])
async def test_positive_oversize_membership_still_disables_capacity(
    connected: Connected, origin: str
) -> None:
    rig = connected
    registry = rig.bridge.mesh_registry
    assert registry is not None and rig.raw.peripherals is not None
    rig.raw.peripherals.update(
        {f"new-{i}": copy.deepcopy(rig.raw.peripherals["blocker"]) for i in range(255)}
    )
    if origin == "inventory":
        await rig.adapter.get_all()
    else:
        await rig.harness.observers[0].handle_notification(
            SimpleNamespace(
                updated_device=rig.raw,
                deleted=False,
                modified_peripherals=[delta(pid, "on") for pid in rig.raw.peripherals],
            )
        )
    await turns(100)
    assert registry.disabled and not registry.owners
    assert not rig.harness.write_starts


@pytest.mark.parametrize("shape", ["absent_ids", "deletions", "unreliable"])
async def test_nonpositive_masks_cannot_invent_capacity(connected: Connected, shape: str) -> None:
    rig = connected
    registry = rig.bridge.mesh_registry
    assert registry is not None and rig.raw.peripherals is not None
    owners = registry.owners
    mirror = copy.deepcopy(rig.raw)
    assert mirror.peripherals is not None
    if shape != "absent_ids":
        mirror.peripherals.update(
            {f"copied-{i}": copy.deepcopy(mirror.peripherals["blocker"]) for i in range(255)}
        )
    masks = [delta(f"absent-{i}", "on") for i in range(257)]
    if shape == "deletions":
        masks = [SimpleNamespace(peripheral_id=pid, deleted=True) for pid in mirror.peripherals]
    elif shape == "unreliable":
        masks = [
            SimpleNamespace(peripheral_id=pid, deleted=False, modified_variables=None)
            for pid in mirror.peripherals
        ]
    await rig.harness.observers[0].handle_notification(
        SimpleNamespace(updated_device=mirror, deleted=False, modified_peripherals=masks)
    )
    await turns(100)
    assert not registry.disabled and registry.owners == owners and not registry.retired
    assert not rig.harness.write_starts


async def test_fully_served_inventory_stays_online_during_ordinary_native_return(
    connected: Connected, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = connected
    assert rig.raw.peripherals is not None
    assert rig.bridge.mesh_registry is not None
    registry = rig.bridge.mesh_registry
    original = registry.owners
    snapshot = copy.deepcopy(rig.raw)
    rig.harness.write_release.set()
    async with delayed_poll(rig, monkeypatch, snapshot):
        await rig.mqtt.inject("brilliant/mesh/load/set_enable_motion_score", "ON")
        assert len(rig.harness.write_starts) == 1
    assert registry.owners == original and not registry.retired and not registry.disabled
    assert rig.bridge._resolve_mesh_owner("brilliant/mesh/blocker/set") is rig.owner("blocker")
    assert rig.bridge._resolve_mesh_owner("brilliant/mesh/load/set") is rig.owner("load")
    assert (registry.inventory_ready, availability(rig)) == (True, "online")


async def test_acknowledged_tombstone_can_be_forgotten_after_descriptor_aba(
    connected: Connected, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = connected
    assert rig.raw.peripherals is not None
    assert rig.bridge.mesh_registry is not None
    cfg = "homeassistant/switch/brilliant_mesh_load_enable_motion_score/config"
    cmd = "brilliant/mesh/load/set_enable_motion_score"
    fields = rig.raw.peripherals["load"].variables
    aux = fields.pop("enable_motion_score")
    config_enter, config_release, sub_enter, sub_release = (asyncio.Event() for _ in range(4))
    publish, unsub = rig.mqtt.publish, rig.mqtt.unsubscribe

    async def hold_config(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == cfg and payload == "":
            config_enter.set()
            await config_release.wait()
        await publish(topic, payload, retain, qos)

    async def hold_unsub(topic: str) -> None:
        if topic == cmd:
            sub_enter.set()
            await sub_release.wait()
        await unsub(topic)

    monkeypatch.setattr(rig.mqtt, "publish", hold_config)
    monkeypatch.setattr(rig.mqtt, "unsubscribe", hold_unsub)
    sweep = asyncio.create_task(rig.bridge.poll_once())
    try:
        for gate in (config_enter, sub_enter):
            await asyncio.wait_for(gate.wait(), 2)
        fields["enable_motion_score"] = aux
        await rig.adapter.get_all()
        config_release.set()
        await turns(120)
        assert [p for t, p, _ in rig.mqtt.published if t == cfg][-1] == ""
        accepted_tombstones = sum(t == cfg and p == "" for t, p, _ in rig.mqtt.published)
        fields.pop("enable_motion_score")
        await rig.adapter.get_all()
    finally:
        config_release.set()
        sub_release.set()
        await asyncio.wait_for(sweep, 2)
    for _ in range(2):
        await rig.bridge.poll_once()
        assert cfg not in rig.bridge._mesh_routing.records
        assert cfg not in rig.bridge._mesh_routing.topics("load")
        assert sum(t == cfg and p == "" for t, p, _ in rig.mqtt.published) == accepted_tombstones
    record = rig.bridge._mesh_routing.records.get(cfg)
    result = (cmd in rig.mqtt.subscriptions, record is not None, availability(rig))
    if record is not None:
        assert record.desired.forget and record.applied is record.desired and record.desired.valid()
        assert record.worker is not None and record.worker.done()
    await rig.bridge.reconcile()
    assert cfg not in rig.bridge._mesh_routing.records and availability(rig) == "online"
    assert result == (False, False, "online"), result


@pytest.mark.parametrize(
    "notification", ["unmarked_mirror", "explicit_other_load", "explicit_reappearance"]
)
async def test_removed_binding_needs_explicit_creation_before_native_command(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, notification: str
) -> None:
    rig = connected
    assert rig.raw.peripherals is not None
    assert rig.bridge.mesh_registry is not None
    observer = rig.harness.observers[0]
    original_mirror = copy.deepcopy(rig.raw)
    assert original_mirror.peripherals is not None
    rig.raw.peripherals.pop("load")
    await rig.bridge.poll_once()
    await turns(120)
    registry = rig.bridge.mesh_registry
    assert registry.current("load") is None and "load" not in registry.retired
    assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
    # Another device-level notification can include copied peripheral entries;
    # only the explicit-reappearance control reports anything for 'load'.
    frame = SimpleNamespace(updated_device=original_mirror, deleted=False)
    if notification == "explicit_other_load":
        frame.modified_peripherals = [delta("blocker", "on")]
    if notification == "explicit_reappearance":
        rig.raw.peripherals["load"] = original_mirror.peripherals["load"]
        frame.modified_peripherals = [delta("load", "on")]
    await observer.handle_notification(frame)
    await turns(150)
    rig.harness.write_release.set()
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    actual = (
        registry.current("load") is not None,
        "brilliant/mesh/load/set" in rig.mqtt.subscriptions,
        len(rig.harness.write_starts),
    )
    assert actual == (
        (True, True, 1) if notification == "explicit_reappearance" else (False, False, 0)
    ), actual


async def test_duplicate_other_pid_delta_does_not_recreate_removed_pid(
    connected: Connected,
) -> None:
    rig = connected
    assert rig.raw.peripherals is not None
    assert rig.bridge.mesh_registry is not None
    mirror = copy.deepcopy(rig.raw)
    del rig.raw.peripherals["load"]
    await rig.bridge.poll_once()
    assert rig.bridge.mesh_registry.current("load") is None
    assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
    await rig.harness.observers[0].handle_notification(
        SimpleNamespace(
            updated_device=mirror,
            deleted=False,
            modified_peripherals=[delta("blocker", "on"), delta("blocker", "power")],
        )
    )
    await turns(150)
    rig.harness.write_release.set()
    await rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}')
    actual = (
        rig.bridge.mesh_registry.current("load") is not None,
        "brilliant/mesh/load/set" in rig.mqtt.subscriptions,
        len(rig.harness.write_starts),
    )
    assert actual == (False, False, 0), actual


async def test_genuine_missing_first_sighting_remains_offline_until_later_fitting_read(
    connected: Connected, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = connected
    assert rig.raw.peripherals is not None
    assert rig.bridge.mesh_registry is not None
    snap = copy.deepcopy(rig.raw)
    assert snap.peripherals is not None
    snap.peripherals["new"] = copy.deepcopy(snap.peripherals["blocker"])
    rig.raw.peripherals = snap.peripherals
    rig.harness.write_release.set()
    async with delayed_poll(rig, monkeypatch, snap):
        await rig.mqtt.inject("brilliant/mesh/load/set_enable_motion_score", "ON")
    assert rig.bridge.mesh_registry.current("new") is None and availability(rig) == "offline"
    await rig.bridge.poll_once()
    assert rig.bridge._resolve_mesh_owner("brilliant/mesh/new/set") is rig.owner("new")
    assert availability(rig) == "online"


async def test_two_foreign_hooks_cannot_drop_capacity_absence_publication(
    connected: Connected, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = connected
    registry = rig.bridge.mesh_registry
    driver = rig.bridge.mesh_driver
    adapter = rig.adapter
    assert registry is not None and driver is not None and rig.raw.peripherals is not None
    blocker = copy.deepcopy(rig.raw.peripherals["blocker"])
    rig.raw.peripherals.update({f"overflow-{i}": copy.deepcopy(blocker) for i in range(255)})
    original_revoke = adapter.revoke_mesh_waiting
    calls = 0

    def nested_reconnects() -> None:
        nonlocal calls
        calls += 1
        original_revoke()
        if calls > 2:
            return
        published = threading.Event()

        def foreign_hook() -> None:
            rig.harness.procs[0].reconnect_cbs[0]()
            published.set()

        thread = threading.Thread(target=foreign_hook)
        thread.start()
        assert published.wait(2)
        thread.join(2)
        assert not thread.is_alive()

    with monkeypatch.context() as scope:
        scope.setattr(adapter, "revoke_mesh_waiting", nested_reconnects)
        await adapter.get_all()
    assert calls == 2 and registry.disabled and not registry.owners
    intermediate = [
        (pid, owner.retired, owner.active, owner.generation)
        for pid, owner in registry.retired.items()
    ]
    print("owners after two nested reconnects", intermediate)

    rig.raw.peripherals = {"blocker": blocker}
    for _ in range(3):
        await rig.bridge.poll_once()
    await turns(100)
    actual = (
        registry.disabled,
        registry.inventory_ready,
        list(registry.retired),
        "load" in driver.peripheral_ids,
        "brilliant/mesh/load/set" in rig.mqtt.subscriptions,
        states(rig)[-1]["state"],
        [p for t, p, _ in rig.mqtt.published if t == "brilliant/mesh/availability"][-1],
        len(rig.harness.write_starts),
        adapter.consume_mesh_fatal(),
    )
    print("final", actual)
    assert actual == (False, True, [], False, False, None, "online", 0, False), actual
