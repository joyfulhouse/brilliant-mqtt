"""A leader that cannot read the mesh makes room for a panel that can (#390).

Several real MeshLeaders share one in-memory broker and one FakeClock. A panel's
mesh view is a plain switch here; the Bridge's own count of failed reads and the
session wiring are covered at the end with the real classes.
"""

from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import Any

import pytest

import brilliant_mqtt.__main__ as main_module
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.mesh_leader import (
    MESH_CHECK_SECONDS,
    MESH_LEADER_TOPIC,
    MESH_YIELD_SECONDS,
    MeshLeader,
)
from brilliant_mqtt.protocols import CommandSubscribeError
from tests.fakes import FakeClock, FakeMqtt, _RawDevice, _StartHarness
from tests.test_main import _hot_poll_settings, _install_session_loop_clock, _SessionLoopClock
from tests.test_mesh_capacity_removal import _load, _Rig, capacity_rig

__all__ = ["capacity_rig"]

HB = 10.0
STEP = 2.0
AVAILABILITY = "brilliant/mesh/availability"
# Stale claim, one confirmation heartbeat, and the ticks in between.
TAKEOVER = 4 * HB + 4 * STEP
HOUR = 3600.0
# The longest outage while some panel sees the mesh: the leader's patience, one
# check of the standby, and the takeover.
LIMIT = MESH_YIELD_SECONDS + MESH_CHECK_SECONDS + TAKEOVER


class _Client(FakeMqtt):
    """One panel's connection; publishes reach every subscribed client, echo included."""

    def __init__(self, broker: _Broker) -> None:
        super().__init__()
        self._broker = broker

    async def publish(self, topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        await super().publish(topic, payload, retain=retain, qos=qos)
        self._broker.retained[topic] = payload
        for panel in self._broker.panels:
            if panel.up and topic in panel.mqtt.subscriptions:
                await panel.mqtt.inject(topic, payload)

    async def subscribe(self, topic: str) -> None:
        await super().subscribe(topic)
        if topic in self._broker.retained:
            await self.inject(topic, self._broker.retained[topic], retained=True)


class _Broker:
    def __init__(self) -> None:
        self.clock = FakeClock()
        self.retained: dict[str, str] = {}
        self.panels: list[_Panel] = []
        self.changes: list[str] = []

    async def run(self, seconds: float, step: float = STEP) -> None:
        end = self.clock() + seconds
        while self.clock() < end:
            self.clock.advance(step)
            for panel in self.panels:
                await panel.step()

    async def outage(self, limit: float = 4 * HOUR) -> float:
        """Seconds until the mesh is served, by a panel that sees it."""
        start = self.clock()
        while not (self.online and any(p.sees and p.leader.is_leader for p in self.panels)):
            assert self.clock() - start < limit, f"still offline; leaders were {self.changes}"
            await self.run(STEP)
        return self.clock() - start

    @property
    def leaders(self) -> list[str]:
        return [panel.name for panel in self.panels if panel.leader.is_leader]

    @property
    def online(self) -> bool:
        return self.retained.get(AVAILABILITY) == "online"


class _Panel:
    def __init__(
        self,
        broker: _Broker,
        name: str,
        priority: int,
        *,
        sees: bool,
        old: bool = False,
        read_every: float = STEP,
        looks_fine: bool = False,
    ) -> None:
        self.broker = broker
        self.name = name
        self.priority = priority
        self.sees = sees
        self.old = old
        self.read_every = read_every
        # The standby's check succeeds although leading does not work.
        self.looks_fine = looks_fine
        self.checks = 0
        self.up = True
        self.failed: int | None = None
        self.next_read = 0.0
        self.connect()
        broker.panels.append(self)

    def connect(self) -> None:
        """A new session starts without any memory."""
        self.failed = None
        self.mqtt = _Client(self.broker)
        self.leader = MeshLeader(
            self.mqtt,
            self.name,
            self.priority,
            HB,
            on_acquire=self.acquire,
            on_lose=self.lose,
            clock=self.broker.clock,
            availability_topic=AVAILABILITY,
            failed_reads=None if self.old else lambda: self.failed,
            can_read=None if self.old else self.check,
            read_seconds=self.read_every,
        )

    async def check(self) -> bool:
        self.checks += 1
        return self.sees or self.looks_fine

    async def acquire(self) -> None:
        self.broker.changes.append(self.name)
        await self.read()

    async def lose(self) -> None:
        self.failed = None

    async def read(self) -> None:
        self.next_read = self.broker.clock() + self.read_every
        self.failed = 0 if self.sees else (self.failed or 0) + 1
        state = "online" if self.sees else "offline"
        if self.broker.retained.get(AVAILABILITY) != state:
            await self.mqtt.publish(AVAILABILITY, state, retain=True)

    async def step(self) -> None:
        if not self.up:
            return
        await self.leader.tick()
        if self.leader.is_leader and self.broker.clock() >= self.next_read:
            await self.read()


async def _fleet(broker: _Broker) -> None:
    for panel in broker.panels:
        await panel.leader.start()


async def _goes_blind(broker: _Broker, panel: _Panel) -> None:
    """*panel* leads, then loses its view of the mesh."""
    assert panel.sees
    await _fleet(broker)
    await broker.run(2 * HB)
    assert broker.leaders == [panel.name]
    panel.sees = False


async def test_healthy_standby_takes_over_and_stays() -> None:
    broker = _Broker()
    blind = _Panel(broker, "a", 1, sees=True)
    _Panel(broker, "b", 2, sees=True)
    await _goes_blind(broker, blind)
    await broker.run(2 * STEP)
    assert not broker.online
    assert await broker.outage() <= LIMIT
    assert broker.leaders == ["b"]
    checks = blind.checks

    # Better rank and a recovered view are no reason for another interruption.
    blind.sees = True
    await broker.run(86_400, step=5)
    assert broker.changes == ["a", "b"]
    assert blind.checks == checks, "extra bus reads although the mesh is served"


async def test_without_a_taker_the_leader_keeps_reading_and_recovers_at_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    broker = _Broker()
    only = _Panel(broker, "a", 1, sees=False)
    await _fleet(broker)
    with caplog.at_level(logging.INFO):
        await broker.run(86_400, step=5)
    assert broker.changes == ["a"]
    assert broker.leaders == ["a"]
    # A home without mesh devices looks the same: one line, not one per read.
    assert len([r for r in caplog.records if "no usable view" in r.getMessage()]) == 1

    claims = len([p for p in only.mqtt.published if p[0] == MESH_LEADER_TOPIC])
    only.sees = True
    await broker.run(2 * STEP)
    assert broker.online
    assert len([p for p in only.mqtt.published if p[0] == MESH_LEADER_TOPIC]) == claims + 1


async def test_only_panel_leads_again_after_a_new_session() -> None:
    broker = _Broker()
    only = _Panel(broker, "a", 1, sees=False)
    await _fleet(broker)
    await broker.run(HOUR)
    only.connect()
    await only.leader.start()
    await broker.run(TAKEOVER + HB)
    assert only.leader.is_leader


async def test_leader_whose_sessions_keep_dying_while_blind_does_not_block_the_others() -> None:
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=True)
    _Panel(broker, "b", 2, sees=True)
    await _goes_blind(broker, first)
    for _ in range(4):
        await broker.run(60)
        first.connect()
        await first.leader.start()
    assert broker.leaders == ["b"]
    assert broker.online


@pytest.mark.parametrize("blind", [2, 5])
@pytest.mark.parametrize("hours", [0, 8])
@pytest.mark.parametrize("order", [1, -1])
async def test_the_only_panel_that_sees_gets_its_turn(blind: int, hours: int, order: int) -> None:
    broker = _Broker()
    for rank in range(blind):
        _Panel(broker, "abcde"[rank], rank + 1, sees=False)
    last = _Panel(broker, "z", 9, sees=not hours)
    broker.panels.reverse() if order < 0 else None
    await _fleet(broker)
    if hours:
        await broker.run(hours * HOUR, step=5)
        assert len(broker.changes) <= 1
        last.sees = True
    assert await broker.outage() <= LIMIT
    assert broker.leaders == ["z"]


async def test_second_loss_goes_to_the_panel_that_sees_not_to_the_better_blind_one() -> None:
    broker = _Broker()
    _Panel(broker, "a", 1, sees=False)
    second = _Panel(broker, "b", 2, sees=False)
    third = _Panel(broker, "c", 3, sees=False)
    await _fleet(broker)
    await broker.run(HOUR)
    second.sees = True
    await broker.outage()
    await broker.run(HOUR)
    second.sees, third.sees = False, True
    await broker.run(STEP)
    assert await broker.outage() <= LIMIT
    assert broker.changes == ["a", "b", "c"]


async def test_blind_panel_joining_with_a_better_rank_interrupts_nobody() -> None:
    broker = _Broker()
    best = _Panel(broker, "a", 1, sees=False)
    best.up = False
    _Panel(broker, "b", 2, sees=True)
    await broker.panels[1].leader.start()
    await broker.run(60)
    best.up = True
    await best.leader.start()
    await broker.run(HOUR)
    assert broker.changes == ["b"]
    assert best.checks <= HOUR / MESH_CHECK_SECONDS + 1
    # It is back to normal once it sees the mesh.
    best.sees = True
    await broker.run(MESH_CHECK_SECONDS + 2 * HB)
    assert broker.leaders == ["a"]


@pytest.mark.parametrize("retained", [True, False])
async def test_new_sessions_leave_the_mesh_to_the_panel_that_serves_it(retained: bool) -> None:
    broker = _Broker()
    blind = _Panel(broker, "a", 1, sees=False)
    other = _Panel(broker, "b", 2, sees=True)
    await _fleet(broker)
    await broker.run(HOUR)
    assert broker.leaders == ["b"]
    if not retained:
        broker.retained.clear()  # a broker restart without persistence
        other.connect()
        await other.leader.start()
    blind.connect()
    await blind.leader.start()
    # Only the other panel's own restart costs time.
    await broker.run(HB + 2 * STEP)
    for _ in range(600):
        await broker.run(STEP)
        assert broker.online
    assert broker.leaders == ["b"]


async def test_time_spent_blind_long_ago_does_not_count() -> None:
    broker = _Broker()
    best = _Panel(broker, "a", 1, sees=True)
    best.up = False
    second = _Panel(broker, "b", 2, sees=False)
    third = _Panel(broker, "c", 3, sees=True)
    third.up = False
    await second.leader.start()
    await broker.run(MESH_YIELD_SECONDS)
    second.connect()  # the session dies while blind
    best.up = second.sees = True
    await best.leader.start()
    await second.leader.start()
    await broker.run(2 * HOUR)
    assert broker.leaders == ["a"]
    best.up, third.up = False, True
    await third.leader.start()
    await broker.run(TAKEOVER)
    assert second.leader.is_leader
    second.sees = False
    await broker.run(MESH_YIELD_SECONDS)
    assert broker.changes[-1] == "b"
    assert await broker.outage() <= LIMIT


async def test_a_panel_that_only_seems_to_see_the_mesh_does_not_block_the_others() -> None:
    broker = _Broker()
    _Panel(broker, "a", 1, sees=False, looks_fine=True)
    _Panel(broker, "b", 2, sees=False, looks_fine=True)
    last = _Panel(broker, "c", 3, sees=False)
    await _fleet(broker)
    await broker.run(24 * HOUR, step=5)
    last.sees = True
    assert await broker.outage() <= 2 * LIMIT
    await broker.run(24 * HOUR, step=5)
    assert broker.changes[-1] == "c"


@pytest.mark.parametrize("successor_is_old", [False, True])
@pytest.mark.parametrize("served_for", [2 * STEP, 300.0])
async def test_no_long_wait_after_a_check_that_only_looked_fine(
    successor_is_old: bool, served_for: float
) -> None:
    """0.18.8 would simply have kept the first panel, which recovered."""
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=False, looks_fine=True)
    second = _Panel(broker, "b", 2, sees=True, old=successor_is_old)
    await _fleet(broker)
    await broker.outage()
    assert broker.leaders == ["b"]
    first.sees = True
    await broker.run(served_for)
    second.sees = False
    await broker.run(STEP)
    # The successor's turn, and one takeover.
    assert await broker.outage() <= MESH_YIELD_SECONDS + 9 * HB + 2 * STEP
    assert broker.leaders == ["a"]


async def test_a_recovered_panel_takes_over_from_a_dead_one_without_delay() -> None:
    """Its check noticed the fault back then, so a good one counts now."""
    broker = _Broker()
    better = _Panel(broker, "a", 1, sees=True)
    second = _Panel(broker, "b", 2, sees=False)
    better.up = False
    await second.leader.start()
    await broker.run(MESH_YIELD_SECONDS + 8 * HB)
    assert broker.leaders == ["b"]
    better.up = True
    await better.leader.start()
    await broker.outage()
    assert broker.leaders == ["a"]
    second.sees = True
    await broker.run(HOUR)
    better.up = False
    await better.mqtt.publish(AVAILABILITY, "offline", retain=True)
    await broker.run(TAKEOVER)
    assert second.leader.is_leader


async def test_a_view_that_works_only_briefly_does_not_block_a_healthy_panel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = _Broker()
    brief = _Panel(broker, "a", 1, sees=True, looks_fine=True)
    _Panel(broker, "b", 2, sees=True)
    read = brief.read

    async def one_good_read() -> None:
        await read()
        brief.sees = False

    async def acquire() -> None:
        broker.changes.append("a")
        brief.sees = True
        await one_good_read()

    monkeypatch.setattr(brief, "read", one_good_read)
    monkeypatch.setattr(brief.leader, "_on_acquire", acquire)
    await _fleet(broker)
    await broker.run(3 * HOUR)
    assert broker.changes == ["a", "b"]
    assert broker.online


async def test_first_check_that_fails_costs_little_time() -> None:
    broker = _Broker()
    only = _Panel(broker, "a", 1, sees=False)
    await _fleet(broker)
    await broker.run(2 * STEP)
    only.sees = True
    assert await broker.outage() <= 2 * HB + STEP


@pytest.fixture
def no_availability(monkeypatch: pytest.MonkeyPatch) -> None:
    """The broker refuses the subscription to the shared availability topic."""
    subscribe = _Client.subscribe

    async def refuse(self: _Client, topic: str) -> None:
        if topic == AVAILABILITY:
            raise CommandSubscribeError("refused")
        await subscribe(self, topic)

    monkeypatch.setattr(_Client, "subscribe", refuse)


@pytest.mark.usefixtures("no_availability")
async def test_leftover_online_is_replaced_without_the_availability_subscription() -> None:
    broker = _Broker()
    broker.retained[MESH_LEADER_TOPIC] = json.dumps({"panel": "z", "priority": 0})
    broker.retained[AVAILABILITY] = "online"
    _Panel(broker, "a", 1, sees=False)
    _Panel(broker, "b", 2, sees=False)
    await _fleet(broker)
    await broker.run(TAKEOVER + 2 * HB)
    assert not broker.online
    await broker.run(24 * HOUR, step=5)
    assert len(broker.changes) <= 2, "blind panels swapped"


@pytest.mark.usefixtures("no_availability")
async def test_recovered_panel_replaces_a_blind_old_agent_without_the_subscription() -> None:
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=True)
    second = _Panel(broker, "b", 2, sees=True, old=True)
    await _goes_blind(broker, first)
    await broker.run(STEP)
    await broker.outage()
    assert broker.leaders == ["b"]
    second.sees = False
    first.sees = True
    assert await broker.outage() <= 3 * HB


async def test_every_panel_gets_its_turn_if_the_mesh_is_read_rarely() -> None:
    """HOT_POLL_SECONDS=0: a leader needs three resyncs to notice that it is blind."""
    broker = _Broker()
    for name, priority in (("a", 1), ("b", 2)):
        _Panel(broker, name, priority, sees=False, looks_fine=True, read_every=300.0)
    _Panel(broker, "c", 3, sees=True, read_every=300.0)
    await _fleet(broker)
    await broker.outage()
    assert broker.changes == ["a", "b", "c"]


async def test_wait_behind_a_blind_old_agent_ends_with_slow_ticks() -> None:
    """HOT_POLL_SECONDS=0 ticks every 30 s, so each heartbeat arrives a bit too late."""
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=False, looks_fine=True, read_every=300.0)
    old = _Panel(broker, "b", 2, sees=False, old=True, read_every=300.0)
    await _fleet(broker)

    async def run(seconds: float) -> None:
        end = broker.clock() + seconds
        while broker.clock() < end:
            # The panels don't tick at the same moment.
            broker.clock.advance(20.0)
            await first.step()
            broker.clock.advance(10.0)
            await old.step()

    await run(HOUR)
    assert broker.changes[:3] == ["a", "b", "a"]
    first.sees = True
    await run(2 * 300.0 + 12 * HB)
    assert broker.online
    assert first.leader.is_leader


async def test_blind_time_starts_anew_with_each_leadership() -> None:
    broker = _Broker()
    best = _Panel(broker, "a", 1, sees=True)
    second = _Panel(broker, "b", 2, sees=True)
    best.up = False
    await _goes_blind(broker, second)
    await broker.run(MESH_YIELD_SECONDS / 2)
    best.up = True
    await best.leader.start()
    await broker.run(2 * HB)
    assert broker.leaders == ["a"]
    best.up = False
    await broker.run(HOUR)
    assert broker.changes == ["b", "a", "b"]
    lines = [p for p in second.mqtt.published if p[0] == MESH_LEADER_TOPIC]
    # Two leaderships of 12 to 13 heartbeats each, the first one cut short.
    assert len(lines) >= 1.5 * MESH_YIELD_SECONDS / HB


@pytest.mark.parametrize("old_rank", [1, 3])
async def test_blind_old_agent_does_not_make_leadership_bounce(old_rank: int) -> None:
    broker = _Broker()
    first = _Panel(broker, "a", 2, sees=False)
    _Panel(broker, "b", old_rank, sees=False, old=True)
    await _fleet(broker)
    await broker.run(24 * HOUR, step=5)
    assert len(broker.changes) <= 3
    first.sees = True
    if old_rank == 3:
        assert await broker.outage() <= LIMIT


async def test_dead_leader_does_not_leave_online_behind_when_only_blind_panels_remain() -> None:
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=True)
    _Panel(broker, "b", 2, sees=False)
    _Panel(broker, "c", 3, sees=False)
    await _fleet(broker)
    await broker.run(HOUR)
    first.up = False
    await broker.run(TAKEOVER + HB)
    assert not broker.online
    await broker.run(24 * HOUR, step=5)
    assert broker.changes == ["a", "b"]


@pytest.mark.usefixtures("no_availability")
async def test_without_the_subscription_a_recovered_panel_returns_once() -> None:
    """It can't tell whether the other one still serves the mesh."""
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=True)
    _Panel(broker, "b", 2, sees=True)
    await _goes_blind(broker, first)
    await broker.run(HOUR)
    assert broker.changes == ["a", "b"]
    first.sees = True
    await broker.run(24 * HOUR, step=5)
    assert broker.changes == ["a", "b", "a"]


async def test_recovered_panel_helps_when_its_successor_goes_blind_too() -> None:
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=True)
    second = _Panel(broker, "b", 2, sees=True)
    await _goes_blind(broker, first)
    await broker.run(LIMIT)
    assert broker.leaders == ["b"]
    second.sees = False
    first.sees = True
    await broker.run(STEP)
    assert await broker.outage() <= LIMIT
    assert broker.leaders == ["a"]


async def test_recovered_panel_helps_when_the_better_one_it_made_room_for_fails() -> None:
    """Rank kept it from checking its own view, so nothing had confirmed that it was blind."""
    broker = _Broker()
    best = _Panel(broker, "a", 1, sees=True)
    second = _Panel(broker, "b", 2, sees=True)
    best.up = False
    await second.leader.start()
    await broker.run(TAKEOVER)
    second.sees = False
    await broker.run(MESH_YIELD_SECONDS + HB)
    best.up = True
    best.connect()
    await best.leader.start()
    await broker.run(TAKEOVER)
    assert broker.leaders == ["a"]
    second.sees = True
    best.sees = False
    await best.read()  # its session dies and leaves "offline"
    best.up = False
    best.connect()
    assert await broker.outage() <= LIMIT
    assert broker.leaders == ["b"]


async def test_recovered_panel_helps_with_a_slow_tick() -> None:
    """The successor is online before the first check, so nothing had confirmed the blindness."""
    broker = _Broker()
    tick = 15.0
    first = _Panel(broker, "a", 1, sees=True, read_every=tick)
    second = _Panel(broker, "b", 2, sees=True, read_every=tick)
    await _fleet(broker)
    await broker.run(4 * tick, step=tick)
    assert broker.leaders == ["a"]
    first.sees = False
    await broker.run(MESH_YIELD_SECONDS + 10 * tick, step=tick)
    assert broker.leaders == ["b"]
    assert broker.online
    first.sees = True
    second.sees = False
    await broker.run(2 * MESH_YIELD_SECONDS, step=tick)
    assert broker.leaders == ["a"]
    assert broker.online


async def test_slow_check_does_not_shorten_the_time_to_object(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    broker = _Broker()
    panel = _Panel(broker, "b", 2, sees=True)

    async def slow() -> bool:
        broker.clock.advance(HB + STEP)
        return True

    monkeypatch.setattr(panel.leader, "_can_read", slow)
    await _fleet(broker)
    await broker.run(STEP)  # claims after the check
    await broker.run(STEP)
    assert not panel.leader.is_leader
    await broker.run(HB)
    assert panel.leader.is_leader


async def test_failing_check_counts_as_blind(monkeypatch: pytest.MonkeyPatch) -> None:
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=True)
    _Panel(broker, "b", 2, sees=True)

    async def fail() -> bool:
        raise TimeoutError("no answer")

    monkeypatch.setattr(first.leader, "_can_read", fail)
    await _fleet(broker)
    await broker.run(HOUR)
    assert broker.changes == ["b"]


async def test_bus_check_reaches_no_bridge(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    await rig.drain()
    published, sequence = len(rig.mqtt.published), rig.adapter.capture_sequence
    members = rig.raw.peripherals
    assert await rig.adapter.mesh_readable()
    for unusable in (None, {}, {str(n): _load() for n in range(257)}):
        rig.raw.peripherals = unusable
        assert not await rig.adapter.mesh_readable()
    rig.raw.peripherals = members
    rig.adapter._mesh_subscription_pending = True
    assert not await rig.adapter.mesh_readable()
    await rig.drain()
    assert rig.adapter.capture_sequence == sequence
    assert len(rig.mqtt.published) == published
    assert rig.bridge.mesh_native_ready()


async def test_two_bad_reads_or_a_short_gap_keep_the_leader() -> None:
    broker = _Broker()
    leader = _Panel(broker, "a", 1, sees=True, read_every=300)
    _Panel(broker, "b", 2, sees=True)
    await _fleet(broker)
    await broker.run(2 * HB)
    leader.sees = False
    await broker.run(2 * 300)  # two failed reads, far longer than the yield time
    leader.sees = True
    await broker.run(300)
    leader.read_every = leader.next_read = 0
    for _ in range(5):
        leader.sees = False
        await broker.run(MESH_YIELD_SECONDS - HB)
        leader.sees = True
        await broker.run(STEP)
    assert broker.changes == ["a"]


async def test_without_hot_poll_the_third_failed_resync_yields() -> None:
    broker = _Broker()
    leader = _Panel(broker, "a", 1, sees=True, read_every=900)
    _Panel(broker, "b", 2, sees=True)
    await _goes_blind(broker, leader)
    await broker.run(3 * 900 - 2 * HB)
    assert broker.leaders == ["a"]
    await broker.run(3 * HB + TAKEOVER)
    assert broker.leaders == ["b"]


async def test_yielded_panel_returns_when_the_other_goes_silent() -> None:
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=True)
    second = _Panel(broker, "b", 2, sees=True)
    await _goes_blind(broker, first)
    await broker.run(600)
    assert broker.leaders == ["b"]
    first.sees = True
    second.up = False
    await broker.run(TAKEOVER + HB)
    assert first.leader.is_leader


async def test_old_standby_takes_over_from_a_new_blind_leader() -> None:
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=True)
    _Panel(broker, "b", 2, sees=True, old=True)
    await _goes_blind(broker, first)
    await broker.run(7_200)
    assert broker.changes == ["a", "b"]
    assert broker.online


@pytest.mark.parametrize("fault", ["missing", "empty"])
async def test_bridge_counts_reads_without_a_usable_mesh(capacity_rig: _Rig, fault: str) -> None:
    rig = capacity_rig
    await rig.drain()
    assert rig.bridge.mesh_failed_reads() == 0
    members = rig.raw.peripherals
    if fault == "missing":
        rig.raw.peripherals = None
    else:
        # Known-good loads survive an empty read; after a reconnect they don't.
        rig.raw.peripherals = {}
        await rig.bridge.poll_once()
        assert rig.bridge.mesh_failed_reads() == 0
        rig.adapter._advance_capture_generation()
    for count in (1, 2, 3):
        await rig.bridge.poll_once()
        await rig.drain()
        assert rig.bridge.mesh_failed_reads() == count
    rig.raw.peripherals = members
    await rig.bridge.poll_once()
    await rig.drain()
    assert rig.bridge.mesh_failed_reads() == 0


async def test_bridge_does_not_blame_the_mesh_for_a_broker_fault(
    capacity_rig: _Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = capacity_rig
    await rig.drain()
    publish = rig.mqtt.publish

    async def refuse(topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        if topic == AVAILABILITY:
            raise ConnectionError("refused")
        await publish(topic, payload, retain=retain, qos=qos)

    monkeypatch.setattr(rig.mqtt, "publish", refuse)
    rig.adapter._advance_capture_generation()
    for _ in range(4):
        await rig.bridge.reconcile()
        await rig.drain()
        assert not rig.bridge.mesh_native_ready()
        assert rig.bridge.mesh_failed_reads() == 0


async def test_withdrawn_bridge_has_no_verdict_on_the_mesh(capacity_rig: _Rig) -> None:
    rig = capacity_rig
    await rig.drain()
    rig.raw.peripherals = None
    await rig.bridge.poll_once()
    assert rig.bridge.mesh_failed_reads() == 1
    await rig.bridge.withdraw()
    assert rig.bridge.mesh_failed_reads() is None


async def test_session_hands_the_mesh_over_and_its_successor_session_defers(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The real loop: bus without ble_mesh -> silence -> hand-over -> new session."""
    harness = _StartHarness(monkeypatch, gated_writes=True)
    leaders: list[MeshLeader] = []
    log: list[tuple[int, bool, int]] = []
    handover: list[int] = []

    class SessionMqtt(FakeMqtt):
        def consume_transport_overload(self) -> bool:
            return False

    mqtt = SessionMqtt()

    def claims() -> int:
        return len([p for p in mqtt.published if p[0] == MESH_LEADER_TOPIC])

    async def on_sleep(number: int) -> None:
        for _ in range(50):
            await asyncio.sleep(0)
        log.append((number, leaders[-1].is_leader, claims()))
        if number >= 30:
            if number == 30:
                # The successor's value can arrive before this panel's next tick.
                await mqtt.inject(AVAILABILITY, "online")
                handover.append(len(mqtt.published))
            await mqtt.inject(MESH_LEADER_TOPIC, json.dumps({"panel": "zz", "priority": 9}))
        if number in (40, 50):
            raise ConnectionError("session ends")

    clock = _SessionLoopClock(on_sleep=on_sleep)
    _install_session_loop_clock(monkeypatch, clock)

    def adapter_factory(**kwargs: Any) -> RpcBusAdapter:
        adapter = RpcBusAdapter(extra_device_ids=("ble_mesh",))
        start = adapter.start

        async def started() -> None:
            await start()

            async def get_device(device_id: str) -> _RawDevice | None:
                return None if device_id == "ble_mesh" else _RawDevice(device_id, {"l": _load()})

            monkeypatch.setattr(harness.observers[-1], "get_device", get_device, raising=False)

        monkeypatch.setattr(adapter, "start", started)
        return adapter

    def leader_factory(*args: Any, **kwargs: Any) -> MeshLeader:
        leaders.append(MeshLeader(*args, **{**kwargs, "clock": clock}))
        return leaders[-1]

    monkeypatch.setattr(main_module, "RpcBusAdapter", adapter_factory)
    monkeypatch.setattr(main_module, "AioMqttAdapter", lambda *args, **kwargs: mqtt)
    monkeypatch.setattr(main_module, "MeshLeader", leader_factory)
    settings = _hot_poll_settings(mesh=True, hot_poll_seconds=HB)
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
    object.__setattr__(settings, "motion_desired_state_dir", str(tmp_path / "desired"))
    for _ in range(2):
        with pytest.raises(ConnectionError, match="session ends"):
            await main_module._run_session(settings, None, None)

    by_sleep = {number: (leading, count) for number, leading, count in log}
    assert by_sleep[29][0], "the leader keeps reading until somebody takes over"
    assert by_sleep[29][1] == by_sleep[20][1], "a blind leader still renews its claim"
    assert not by_sleep[33][0], "the claim of a worse-ranked panel was ignored"
    assert (AVAILABILITY, "offline", True) in mqtt.published[: handover[0]]
    later = [topic for topic, _, _ in mqtt.published[handover[0] :]]
    assert AVAILABILITY not in later, "the successor's online was overwritten"
    assert len(leaders) == 2
    assert not by_sleep[50][0], "the new session took the mesh back"
