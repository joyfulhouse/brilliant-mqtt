"""Independent review schedules; production transitions and registered hooks only."""

import asyncio
import copy
from types import SimpleNamespace

import pytest

from brilliant_mqtt.mesh_routing import DesiredTopic
from brilliant_mqtt.mesh_settlement import MeshSettlement
from brilliant_mqtt.mesh_settlement_types import Effect, MeshMetadata, RevokeEffects
from brilliant_mqtt.model import CaptureProvenance
from tests.fakes import _RawDevice, _RawPeripheral
from tests.mesh_regression_support import turns
from tests.test_mesh_bridge_integration import Connected
from tests.test_mesh_bridge_integration import connected as connected
from tests.test_mesh_bus_ingress import delta
from tests.test_mesh_review_corrections import assert_routing_indexes, states
from tests.test_mesh_round5_retirement_ordering import foreign_reconnect


@pytest.mark.parametrize("size", [2, 256])
@pytest.mark.parametrize("shape", ["unmarked", "duplicate_other", "unreliable_first"])
async def test_unreported_first_sighting_has_no_transient_authority(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, size: int, shape: str
) -> None:
    rig = connected
    registry = rig.bridge.mesh_registry
    driver = rig.bridge.mesh_driver
    assert registry is not None and driver is not None and rig.raw.peripherals is not None
    if size == 256:
        rig.raw.peripherals.update(
            {f"existing-{i}": copy.deepcopy(rig.raw.peripherals["blocker"]) for i in range(254)}
        )
        await rig.bridge.poll_once()
    owners = registry.owners
    mirror = copy.deepcopy(rig.raw)
    assert mirror.peripherals is not None
    mirror.peripherals["first"] = copy.deepcopy(mirror.peripherals["blocker"])
    created: list[str] = []
    disabled: list[CaptureProvenance] = []
    route_requests: list[str] = []
    reads: list[str | tuple[str, str]] = []
    new, disable, request = registry._new, registry._disable, rig.bridge._mesh_routing.request
    native = rig.harness.observers[0]
    get_device = native.get_device

    def make_owner(
        metadata: MeshMetadata, boundary: CaptureProvenance, *, replaced: bool = False
    ) -> MeshSettlement:
        created.append(metadata.peripheral_id)
        return new(metadata, boundary, replaced=replaced)

    def disable_capacity(boundary: CaptureProvenance) -> None:
        disabled.append(boundary)
        return disable(boundary)

    def routing(
        topic: str, desired: DesiredTopic, *, force: bool = False, revoke: bool = False
    ) -> asyncio.Task[None]:
        if getattr(getattr(desired.owner, "metadata", None), "peripheral_id", None) == "first":
            route_requests.append(topic)
        return request(topic, desired, force=force, revoke=revoke)

    async def read(device_id: str) -> _RawDevice:
        reads.append(device_id)
        result = await get_device(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(registry, "_new", make_owner)
    monkeypatch.setattr(registry, "_disable", disable_capacity)
    monkeypatch.setattr(rig.bridge._mesh_routing, "request", routing)
    monkeypatch.setattr(native, "get_device", read)
    frame = SimpleNamespace(updated_device=mirror, deleted=False)
    if shape == "duplicate_other":
        frame.modified_peripherals = [delta("blocker", "on"), delta("blocker", "power")]
    elif shape == "unreliable_first":
        frame.modified_peripherals = [
            SimpleNamespace(peripheral_id="first", modified_variables=None)
        ]
    await native.handle_notification(frame)
    await turns(100)
    rig.harness.write_release.set()
    await rig.mqtt.inject("brilliant/mesh/first/set", '{"state":"OFF"}')
    assert not created and not disabled and not route_requests and not reads
    assert registry.owners == owners and not registry.retired and not registry.disabled
    assert registry.current("first") is None
    assert "brilliant/mesh/first/set" not in rig.mqtt.subscriptions
    assert not rig.harness.write_starts
    if size == 2:

        async def scoped(device_id: str, pid: str) -> _RawPeripheral:
            reads.append((device_id, pid))
            assert mirror.peripherals is not None
            return mirror.peripherals[pid]

        monkeypatch.setattr(native, "get_peripheral", scoped, raising=False)
        await rig.adapter.get_peripheral("ble_mesh", "first")
        await turns(100)
        assert created == ["first"] and registry.current("first") is not None
        assert reads == [("ble_mesh", "first")]
        rig.raw.peripherals["first"] = mirror.peripherals["first"]
        await rig.bridge.poll_once()
        await rig.mqtt.inject("brilliant/mesh/first/set", '{"state":"OFF"}')
        assert rig.harness.write_starts == ["ble_mesh"]
    assert_routing_indexes(rig)


@pytest.mark.parametrize("hooks", [1, 2, 3])
@pytest.mark.parametrize("point", ["before_revoke", "after_boundary"])
async def test_inline_capacity_with_issued_and_waiting_intent(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, hooks: int, point: str
) -> None:
    await capacity_intents(connected, monkeypatch, hooks, point, through_return=False)


@pytest.mark.parametrize("hooks", [2, 3])
async def test_exact_ticket_returns_through_lane_cleanup(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, hooks: int
) -> None:
    await capacity_intents(connected, monkeypatch, hooks, "after_boundary", through_return=True)


async def capacity_intents(
    rig: Connected, monkeypatch: pytest.MonkeyPatch, hooks: int, point: str, *, through_return: bool
) -> None:
    registry = rig.bridge.mesh_registry
    driver = rig.bridge.mesh_driver
    assert registry is not None and driver is not None and rig.raw.peripherals is not None
    old = rig.owner("blocker")
    issued = asyncio.create_task(rig.mqtt.inject("brilliant/mesh/blocker/set", '{"state":"OFF"}'))
    await turns(100)
    ticket = rig.adapter.outstanding_mesh_ticket("blocker")
    assert ticket is not None and ticket.mesh_owner is old
    waiting = asyncio.create_task(rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}'))
    await turns(100)
    assert rig.bridge._mesh_commands is not None
    associations = rig.bridge._mesh_commands._associations
    waiting_ticket = next(t for t, a in associations.items() if a.owner is rig.owner("load"))
    assert waiting_ticket.issued_at is None
    blocker = copy.deepcopy(rig.raw.peripherals["blocker"])
    rig.raw.peripherals.update({f"overflow-{i}": copy.deepcopy(blocker) for i in range(255)})
    calls = 0
    reserve, revoke = rig.adapter.reserve_mesh_boundary, rig.adapter.revoke_mesh_waiting
    reads: list[str] = []
    native_read = rig.harness.observers[0].get_device

    async def counted_read(device_id: str) -> _RawDevice:
        reads.append(device_id)
        result = await native_read(device_id)
        assert isinstance(result, _RawDevice)
        return result

    monkeypatch.setattr(rig.harness.observers[0], "get_device", counted_read)

    def interrupt() -> None:
        nonlocal calls
        if calls < hooks:
            calls += 1
            foreign_reconnect(rig)

    def before_revoke() -> None:
        interrupt()
        return revoke()

    def after_boundary(origin: str) -> CaptureProvenance:
        boundary = reserve(origin)
        if origin == "capacity_disable":
            interrupt()
        return boundary

    try:
        with monkeypatch.context() as scope:
            if point == "before_revoke":
                scope.setattr(rig.adapter, "revoke_mesh_waiting", before_revoke)
            else:
                scope.setattr(rig.adapter, "reserve_mesh_boundary", after_boundary)
            await rig.adapter.get_all()
            await turns(150)
        assert calls == hooks and registry.disabled and not registry.owners
        assert waiting_ticket.settled and waiting_ticket.issued_at is None
        assert rig.adapter.outstanding_mesh_ticket("blocker") is ticket and not ticket.settled
        assert rig.harness.write_starts == ["ble_mesh"]
        rig.raw.peripherals = {"blocker": blocker}
        await rig.bridge.poll_once()
        successor = rig.owner("blocker")
        assert successor is not old and successor.generation == rig.adapter.capture_generation
        assert successor.view.completion_hold is not None
        assert successor.view.completion_hold.ticket is ticket
        assert successor.render(rig.clock())["state"] is None
        assert states(rig)[-1]["state"] is None
        for sweep in range(3):
            await turns(100)
            print(
                "retirement diagnostic",
                point,
                hooks,
                sweep,
                "retired",
                [
                    (p, o.active, o.retired, o.generation, o.view.ordinary_debt, o.view.terminal)
                    for p, o in registry.retired.items()
                ],
                "lanes",
                [
                    (
                        o.metadata.peripheral_id,
                        o.active,
                        o.retired,
                        o.generation,
                        lane.worker.done() if lane.worker else None,
                    )
                    for o, lane in driver._lanes.items()
                ],
                "availability",
                [p for t, p, _ in rig.mqtt.published if t == "brilliant/mesh/availability"][-1],
            )
            await rig.bridge.poll_once()
        orphan_lanes = [owner for owner in driver._lanes if not owner.active]
        if not through_return:
            assert "load" not in driver.peripheral_ids
            assert not orphan_lanes
        assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
        assert not registry.retired and not registry.disabled
        rig.harness.write_release.set()
        await asyncio.wait_for(issued, 2)
        await asyncio.wait_for(waiting, 2)
        await turns(100)
        assert ticket.settled and ticket.mesh_owner is old and old.view.window is None
        assert successor.view.completion_hold is None and successor.view.window is None
        assert successor.render(rig.clock())["state"] is None
        rig.raw.peripherals["blocker"].variables["on"].value = "0"
        await rig.harness.observers[0].handle_notification(
            SimpleNamespace(
                updated_device=rig.raw, deleted=False, modified_peripherals=[delta("blocker", "on")]
            )
        )
        await turns(100)
        assert successor.render(rig.clock())["state"] == "OFF"
        assert rig.harness.write_starts == ["ble_mesh"] and rig.harness.max_writes_in_flight == 1
        assert not rig.adapter.consume_mesh_fatal()
        assert_routing_indexes(rig)
        assert reads == ["own-device", "ble_mesh"] * 5
        assert not orphan_lanes
        assert all(owner.active for owner in driver._lanes)
    finally:
        rig.harness.write_release.set()
        await asyncio.gather(issued, waiting, return_exceptions=True)


@pytest.mark.parametrize("hooks", [1, 2, 3])
async def test_capacity_fanout_drops_inactive_lanes_before_fitting_256(
    connected: Connected, monkeypatch: pytest.MonkeyPatch, hooks: int
) -> None:
    rig = connected
    registry, driver = rig.bridge.mesh_registry, rig.bridge.mesh_driver
    assert registry is not None and driver is not None and rig.raw.peripherals is not None
    blocker = copy.deepcopy(rig.raw.peripherals["blocker"])
    rig.raw.peripherals.update({f"overflow-{i}": copy.deepcopy(blocker) for i in range(255)})
    reserve = rig.adapter.reserve_mesh_boundary
    calls = 0
    session, processor = rig.adapter._session, rig.harness.procs[0]

    def allocate_then_hook(origin: str) -> CaptureProvenance:
        nonlocal calls
        result = reserve(origin)
        if origin == "capacity_disable" and calls < hooks:
            calls += 1
            foreign_reconnect(rig)
        return result

    with monkeypatch.context() as scope:
        scope.setattr(rig.adapter, "reserve_mesh_boundary", allocate_then_hook)
        await rig.adapter.get_all()
        await turns(150)
    assert calls == hooks and registry.disabled and not registry.owners
    rig.raw.peripherals = {"blocker": blocker}
    for _ in range(4):
        await rig.bridge.poll_once()
        await turns(100)
    assert not registry.disabled and not registry.retired
    assert states(rig)[-1]["state"] is None
    assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
    assert_routing_indexes(rig)
    leaked = [
        (
            o.metadata.peripheral_id,
            o.generation,
            o.active,
            o.retired,
            lane.worker is None,
            lane.child is None,
            lane.timer is None,
        )
        for o, lane in driver._lanes.items()
        if not o.active
    ]
    print("inactive lanes after four ordinary repairs", leaked)
    rig.raw.peripherals.update({f"fitting-{i}": copy.deepcopy(blocker) for i in range(255)})
    assert len(rig.raw.peripherals) == 256
    for _ in range(4):
        await rig.bridge.poll_once()
        await turns(100)
    available = [p for t, p, _ in rig.mqtt.published if t == "brilliant/mesh/availability"][-1]
    actual = (
        registry.inventory_count,
        registry.disabled,
        registry.inventory_ready,
        len(registry.owners),
        len(registry.retired),
        len(driver._lanes),
        available,
    )
    print("fitting 256 result", actual)
    assert not rig.harness.write_starts and not rig.adapter.consume_mesh_fatal()
    assert rig.adapter._session == session and rig.harness.procs == [processor]
    assert not leaked and actual[:5] == (256, False, True, 256, 0) and available == "online"

    assert all(owner.active for owner in driver._lanes)
    assert not rig.bridge._mesh_routing.topics("load")
    assert any("load" in topic and payload == "" for topic, payload, _ in rig.mqtt.published)


async def test_actual_generation_revoke_releases_workerless_exact_lane_inline(
    connected: Connected, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = connected
    registry, driver = rig.bridge.mesh_registry, rig.bridge.mesh_driver
    assert registry is not None and driver is not None and rig.raw.peripherals is not None
    observations: list[tuple[MeshSettlement, bool, bool]] = []
    apply, reserve = driver.apply, rig.adapter.reserve_mesh_boundary
    hooks = 0

    def observe(owner: MeshSettlement, effects: tuple[Effect, ...]) -> None:
        lane = driver._lanes.get(owner)
        quiescent = (
            not owner.active
            and lane is not None
            and lane.worker is None
            and lane.child is None
            and lane.timer is None
            and any(isinstance(effect, RevokeEffects) for effect in effects)
        )
        apply(owner, effects)
        if quiescent:
            assert lane is not None
            observations.append((owner, owner not in driver._lanes, lane.idle.is_set()))

    def allocate_then_hook(origin: str) -> CaptureProvenance:
        nonlocal hooks
        boundary = reserve(origin)
        if origin == "capacity_disable" and hooks < 2:
            hooks += 1
            foreign_reconnect(rig)
        return boundary

    monkeypatch.setattr(registry, "effects", observe)
    rig.raw.peripherals.update(
        {f"overflow-{i}": copy.deepcopy(rig.raw.peripherals["blocker"]) for i in range(255)}
    )
    with monkeypatch.context() as scope:
        scope.setattr(rig.adapter, "reserve_mesh_boundary", allocate_then_hook)
        await rig.adapter.get_all()
        await turns(150)
    assert hooks == 2 and len(observations) == 2
    assert all(not owner.active and released and idle for owner, released, idle in observations)
    assert all(owner not in driver._lanes for owner, _, _ in observations)
    assert all(owner.active for owner in driver._lanes)
    assert all(owner.generation == rig.adapter.capture_generation for owner in driver._lanes)
    rig.raw.peripherals = {"blocker": rig.raw.peripherals["blocker"]}
    await rig.bridge.poll_once()
    current = rig.owner("blocker")
    assert current in driver._lanes and driver.published_fields(current) is not None
    assert current not in {owner for owner, _, _ in observations}
    assert not rig.harness.write_starts and not rig.adapter.consume_mesh_fatal()
    assert_routing_indexes(rig)


@pytest.mark.parametrize("lifecycle", ["reconnect", "remove", "withdraw"])
async def test_real_owner_revocation_keeps_timer_and_worker_cleanup(
    connected: Connected, lifecycle: str
) -> None:
    rig = connected
    registry, driver = rig.bridge.mesh_registry, rig.bridge.mesh_driver
    assert registry is not None and driver is not None and rig.raw.peripherals is not None
    owner = rig.owner()
    command = asyncio.create_task(rig.mqtt.inject("brilliant/mesh/load/set", '{"state":"OFF"}'))
    try:
        await turns(100)
        ticket = rig.adapter.outstanding_mesh_ticket("load")
        assert ticket is not None and ticket.mesh_owner is owner
        rig.harness.write_release.set()
        await asyncio.wait_for(command, 2)
        await turns(100)
        timer = driver.timers["load"]
        lane = driver._lanes[owner]
        assert lane.worker is not None and not lane.worker.done() and not timer.done()
        assert ticket.settled and owner.view.window is not None
        if lifecycle == "reconnect":
            foreign_reconnect(rig)
            await turns(100)
            successor = rig.owner()
            assert successor is not owner and successor.active
            assert successor.view.window is None and successor.view.completion_hold is None
            assert successor in driver._lanes
        elif lifecycle == "remove":
            rig.raw.peripherals.pop("load")
            await rig.bridge.poll_once()
            assert registry.current("load") is None
            assert states(rig)[-1]["state"] is None
            assert "brilliant/mesh/load/set" not in rig.mqtt.subscriptions
        else:
            await rig.bridge.withdraw()
            assert not registry.owners and not registry.retired
        await turns(100)
        assert owner not in driver._lanes and timer.done() and lane.worker.done()
        assert owner.view.window is None and ticket.mesh_owner is owner
        assert all(current.active for current in driver._lanes)
        assert rig.harness.write_starts == ["ble_mesh"]
        assert rig.harness.max_writes_in_flight == 1 and not rig.adapter.consume_mesh_fatal()
    finally:
        rig.harness.write_release.set()
        await asyncio.gather(command, return_exceptions=True)
