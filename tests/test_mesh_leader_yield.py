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
    MESH_LEADER_TOPIC,
    MESH_YIELD_MAX_SECONDS,
    MESH_YIELD_SECONDS,
    MeshLeader,
    MeshYield,
)
from tests.fakes import FakeClock, FakeMqtt, _RawDevice, _StartHarness
from tests.test_main import _hot_poll_settings, _install_session_loop_clock, _SessionLoopClock
from tests.test_mesh_capacity_removal import _load, _Rig, capacity_rig

__all__ = ["capacity_rig"]

HB = 10.0
STEP = 2.0
AVAILABILITY = "brilliant/mesh/availability"
# Stale claim, one confirmation heartbeat, and the ticks in between.
TAKEOVER = 4 * HB + 4 * STEP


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
    ) -> None:
        self.broker = broker
        self.name = name
        self.priority = priority
        self.sees = sees
        self.old = old
        self.read_every = read_every
        self.up = True
        self.failed: int | None = None
        self.next_read = 0.0
        self.mesh_yield = MeshYield()
        self.connect()
        broker.panels.append(self)

    def connect(self) -> None:
        """A new session: only what the process keeps survives."""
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
            mesh_yield=self.mesh_yield,
        )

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


async def test_healthy_standby_takes_over_and_stays() -> None:
    broker = _Broker()
    blind = _Panel(broker, "a", 1, sees=False)
    _Panel(broker, "b", 2, sees=True)
    await _fleet(broker)
    await broker.run(2 * HB)
    assert broker.leaders == ["a"]

    await broker.run(MESH_YIELD_SECONDS + TAKEOVER)
    assert broker.leaders == ["b"]
    assert broker.online

    # Better rank and a recovered view are no reason for another outage.
    blind.sees = True
    await broker.run(86_400, step=5)
    assert broker.changes == ["a", "b"]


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
    _Panel(broker, "a", 1, sees=False, read_every=900)
    _Panel(broker, "b", 2, sees=True)
    await _fleet(broker)
    await broker.run(2 * 900 - HB)
    assert broker.leaders == ["a"]
    await broker.run(3 * HB + TAKEOVER)
    assert broker.leaders == ["b"]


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
    # A home without mesh devices looks the same: one line, not one per try.
    assert len([r for r in caplog.records if "no usable view" in r.getMessage()]) == 1

    claims = len([p for p in only.mqtt.published if p[0] == MESH_LEADER_TOPIC])
    only.sees = True
    await broker.run(2 * STEP)
    assert broker.online
    assert len([p for p in only.mqtt.published if p[0] == MESH_LEADER_TOPIC]) == claims + 1


@pytest.mark.parametrize("rebuilt", [False, True])
async def test_a_panel_that_joins_later_can_still_take_over(rebuilt: bool) -> None:
    broker = _Broker()
    blind = _Panel(broker, "a", 1, sees=False)
    late = _Panel(broker, "b", 2, sees=True)
    late.up = False
    await broker.panels[0].leader.start()
    await broker.run(7_200)
    if rebuilt:
        blind.failed = None
        blind.connect()
        await blind.leader.start()
    late.up = True
    await late.leader.start()
    await broker.run(TAKEOVER + rebuilt * 2 * HB)
    assert broker.leaders == ["b"]
    assert broker.online


@pytest.mark.parametrize("old", [False, True], ids=["updated", "one old agent"])
async def test_leadership_does_not_bounce_when_nobody_sees_the_mesh(old: bool) -> None:
    broker = _Broker()
    _Panel(broker, "a", 1, sees=False)
    _Panel(broker, "b", 2, sees=False)
    _Panel(broker, "c", 3, sees=False, old=old)
    await _fleet(broker)
    await broker.run(86_400, step=5)
    assert {"a", "b", "c"} <= set(broker.changes)
    assert len(broker.changes) <= 60
    before = len(broker.changes)
    await broker.run(86_400, step=5)
    assert len(broker.changes) - before <= 48


async def test_yield_time_grows_to_a_cap_and_resets_after_a_lasting_view() -> None:
    broker = _Broker()
    panels = [_Panel(broker, "a", 1, sees=False), _Panel(broker, "b", 2, sees=False)]
    await _fleet(broker)
    await broker.run(86_400, step=5)
    assert [p.mesh_yield.hold_seconds for p in panels] == [MESH_YIELD_MAX_SECONDS] * 2

    leader = next(p for p in panels if p.leader.is_leader)
    leader.sees = True
    await broker.run(MESH_YIELD_SECONDS / 2)
    leader.sees = False
    await broker.run(STEP)
    assert leader.mesh_yield.hold_seconds == MESH_YIELD_MAX_SECONDS
    leader.sees = True
    await broker.run(MESH_YIELD_SECONDS + 2 * STEP)
    assert leader.mesh_yield.hold_seconds == MESH_YIELD_SECONDS


async def test_served_mesh_resets_the_yield_time_of_the_panel_that_made_room() -> None:
    broker = _Broker()
    blind = _Panel(broker, "a", 1, sees=False)
    _Panel(broker, "b", 2, sees=True)
    await _fleet(broker)
    await broker.run(MESH_YIELD_SECONDS + TAKEOVER + 2 * HB)
    assert broker.leaders == ["b"]
    assert blind.mesh_yield.hold_seconds == 2 * MESH_YIELD_SECONDS
    await broker.run(MESH_YIELD_SECONDS)
    assert blind.mesh_yield.hold_seconds == MESH_YIELD_SECONDS


async def test_yielded_panel_returns_when_the_other_goes_silent() -> None:
    broker = _Broker()
    first = _Panel(broker, "a", 1, sees=False)
    second = _Panel(broker, "b", 2, sees=True)
    await _fleet(broker)
    await broker.run(600)
    assert broker.leaders == ["b"]
    first.sees = True
    second.up = False
    await broker.run(TAKEOVER + HB)
    assert first.leader.is_leader


async def test_a_third_panel_gets_the_first_try_before_the_yielded_one() -> None:
    broker = _Broker()
    _Panel(broker, "a", 1, sees=False)
    second = _Panel(broker, "b", 2, sees=True)
    _Panel(broker, "c", 3, sees=True)
    await _fleet(broker)
    await broker.run(600)
    second.up = False
    await broker.run(600)
    assert broker.changes == ["a", "b", "c"]


async def test_old_standby_takes_over_from_a_new_blind_leader() -> None:
    broker = _Broker()
    _Panel(broker, "a", 1, sees=False)
    _Panel(broker, "b", 2, sees=True, old=True)
    await _fleet(broker)
    await broker.run(7_200)
    assert broker.changes == ["a", "b"]
    assert broker.online


async def test_blind_old_successor_is_preempted_again_after_the_yield_time() -> None:
    broker = _Broker()
    recovered = _Panel(broker, "a", 1, sees=False)
    _Panel(broker, "b", 2, sees=False, old=True)
    await _fleet(broker)
    await broker.run(MESH_YIELD_SECONDS + TAKEOVER + 2 * HB)
    assert broker.leaders == ["b"]
    recovered.sees = True
    await broker.run(2 * MESH_YIELD_SECONDS + TAKEOVER)
    assert broker.leaders == ["a"]
    assert broker.online


async def test_new_session_of_the_same_process_does_not_take_the_mesh_back() -> None:
    broker = _Broker()
    blind = _Panel(broker, "a", 1, sees=False)
    _Panel(broker, "b", 2, sees=True)
    await _fleet(broker)
    await broker.run(600)
    blind.connect()
    await blind.leader.start()
    await broker.run(3_600)
    assert broker.changes == ["a", "b"]


async def test_session_rebuilds_do_not_restart_the_blind_time() -> None:
    broker = _Broker()
    blind = _Panel(broker, "a", 1, sees=False)
    _Panel(broker, "b", 2, sees=True)
    await _fleet(broker)
    for _ in range(4):
        await broker.run(MESH_YIELD_SECONDS / 2)
        if broker.leaders == ["b"]:
            break
        blind.failed = None
        blind.connect()
        await blind.leader.start()
    await broker.run(TAKEOVER + HB)
    assert broker.leaders == ["b"]


async def test_refused_availability_watch_never_ends_the_deferral_early() -> None:
    broker = _Broker()
    blind = _Panel(broker, "a", 1, sees=False)
    _Panel(broker, "b", 2, sees=True)
    await _fleet(broker)
    await blind.mqtt.unsubscribe(AVAILABILITY)
    await broker.run(86_400, step=5)
    assert broker.changes == ["a", "b"]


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
    progress = main_module._SessionProgress()
    for _ in range(2):
        with pytest.raises(ConnectionError, match="session ends"):
            await main_module._run_session(settings, None, None, None, progress)

    by_sleep = {number: (leading, count) for number, leading, count in log}
    assert by_sleep[29][0], "the leader keeps reading until somebody takes over"
    assert by_sleep[29][1] == by_sleep[20][1], "a blind leader still renews its claim"
    assert not by_sleep[33][0], "the claim of a worse-ranked panel was ignored"
    assert (AVAILABILITY, "offline", True) in mqtt.published[: handover[0]]
    later = [topic for topic, _, _ in mqtt.published[handover[0] :]]
    assert AVAILABILITY not in later, "the successor's online was overwritten"
    assert len(leaders) == 2
    assert not by_sleep[50][0], "the new session took the mesh back"
