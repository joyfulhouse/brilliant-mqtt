"""Mesh leader election: one fleet-wide publisher for the ble_mesh namespace.

Every panel's bus exposes the SAME whole-home ble_mesh devices, so any panel
can serve them — but exactly one may publish ``brilliant/mesh/...`` at a time
or the retained topics and command handling would fight. This module elects
that one panel over plain MQTT: each participant maintains a retained claim
(``{"panel": ..., "priority": ...}``) on :data:`MESH_LEADER_TOPIC` and
heartbeats it; standbys watch the topic and take over when the incumbent's
claim goes stale (3 x heartbeat) or when they outrank it. The retained claim
plus heartbeat gives deterministic, observable ownership with no extra
infrastructure, and preemption (lower priority number wins; the
lexicographically smaller panel name breaks ties) returns control to the
preferred panel after it recovers.

Accepted trade-offs, documented in docs/CONFIGURATION.md (BLE mesh loads
section): commands
are lost during a takeover window of up to 3 x heartbeat; a cold-starting
standby honors a dead leader's retained ghost claim for one stale window; and
the claim carries no MQTT LWT — the panel's single MQTT Will is already used
by its own availability topic.

A panel that cannot hear the leader's heartbeats elects itself. If its session
then dies, it can leave a retained ``offline`` on the shared availability topic
that the healthy leader never published. The leader therefore also watches that
topic and corrects it on its next tick instead of at its next resync (#390).

A leader that cannot read the mesh is no use to anybody. After a while it stops
renewing its claim, so that any other panel takes over, with older agents too:
to them it simply looks silent. Until somebody does, it keeps leading and
reading, so a home where nobody else can help loses nothing. A panel that made
room this way does not use its better rank to get the mesh back while the other
panel serves it.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from brilliant_mqtt.protocols import CommandSubscribeError, MqttClient

logger = logging.getLogger(__name__)

# Retained leadership claim topic, shared by every participating panel.
MESH_LEADER_TOPIC = "brilliant/mesh/leader"

# How long a leader without a usable view of the mesh waits before it makes room.
# Every try doubles the time up to the maximum, so that leadership does not
# bounce when no panel can see the mesh.
MESH_YIELD_SECONDS = 120.0
MESH_YIELD_MAX_SECONDS = 3600.0
# With the hot poll off, minutes pass between two reads; time alone would give
# up before the next read had a chance.
MESH_YIELD_MIN_FAILED_READS = 3


@dataclass
class MeshYield:
    """What a panel remembers about its mesh view and about making room.

    Owned by the process: a session rebuild must neither restart the time a
    blind leader has already waited nor let it take the mesh straight back.
    """

    # Current waiting time before this panel makes room.
    hold_seconds: float = MESH_YIELD_SECONDS
    # While leader: since when the view has been unusable, or usable.
    blind_since: float | None = None
    usable_since: float | None = None
    # While leader: since when the claim is no longer renewed.
    offered_at: float | None = None
    # Another panel took over; leave it in charge while it serves the mesh.
    deferring: bool = False
    # Last value on the shared availability topic, and since when.
    shared_online: bool | None = None
    shared_since: float = 0.0


class MeshLeader:
    """Priority-based leader election over a retained MQTT claim topic.

    Three states, advanced by :meth:`tick` from the run loop:

    - STANDBY: no claim outstanding; claims as soon as no live better claim
      from another panel is known.
    - PENDING: claimed, waiting one heartbeat for a better claimant to object
      before taking over (keeps a simultaneous fleet start from flapping
      ownership).
    - LEADER: owns the mesh namespace; republishes the retained claim every
      heartbeat and steps down the moment a better fresh claim appears. While
      it cannot read the mesh for long, it is silent and steps down for any
      claim.

    All timing derives from the injectable *clock* (monotonic seconds), so the
    machine is fully deterministic under test and indifferent to tick cadence.
    """

    def __init__(
        self,
        mqtt: MqttClient,
        panel: str,
        priority: int,
        heartbeat_seconds: float,
        on_acquire: Callable[[], Awaitable[None]],
        on_lose: Callable[[], Awaitable[None]],
        clock: Callable[[], float] = time.monotonic,
        claim_topic: str = MESH_LEADER_TOPIC,
        availability_topic: str | None = None,
        on_offline: Callable[[], None] | None = None,
        failed_reads: Callable[[], int | None] | None = None,
        mesh_yield: MeshYield | None = None,
    ) -> None:
        self._mqtt = mqtt
        self._panel = panel
        self._priority = priority
        self._heartbeat_seconds = heartbeat_seconds
        self._on_acquire = on_acquire
        self._on_lose = on_lose
        self._clock = clock
        self._claim_topic = claim_topic
        self._availability_topic = availability_topic
        self._on_offline = on_offline
        # Mesh reads in a row without a usable view: 0 = usable, None = not known.
        self._failed_reads = failed_reads
        self._yield = mesh_yield if mesh_yield is not None else MeshYield()
        # Someone put "offline" on the shared topic since the last leader tick.
        self._offline_seen = False

        self._is_leader = False
        # Set while a claim awaits its confirmation heartbeat (PENDING state).
        self._pending_since: float | None = None
        # clock() of the last heartbeat publish while leader.
        self._last_beat = 0.0
        # Freshest claim seen from ANOTHER panel: ((priority, panel), received_at).
        self._other_claim: tuple[tuple[int, str], float] | None = None

    @property
    def is_leader(self) -> bool:
        """True while this panel owns the mesh namespace."""
        return self._is_leader

    async def start(self) -> None:
        """Join the election by watching the claim topic.

        priority < 1 means this panel must never publish mesh data, so it
        stays fully inert — no callback, no subscription — and :meth:`tick`
        is a no-op forever.
        """
        if self._priority < 1:
            return
        # Register BEFORE subscribing so the retained claim the broker
        # delivers on subscribe cannot race past us.
        self._mqtt.on_command(self._on_message)
        await self._mqtt.subscribe(self._claim_topic)
        if self._availability_topic is not None:
            try:
                await self._mqtt.subscribe(self._availability_topic)
            except CommandSubscribeError as error:
                # Only the fast correction is lost; every resync still repeats
                # the leader's own availability.
                logger.warning("cannot watch %s: %s", self._availability_topic, error)
                self._yield.shared_online = None

    async def _on_message(self, topic: str, payload: str) -> None:
        """Record another panel's claim, or an ``offline`` on the shared topic.

        The MQTT adapter fans EVERY inbound message to all registered
        callbacks, so anything off these topics is ignored here.
        """
        if topic == self._availability_topic:
            online = payload == "online"
            if online is not self._yield.shared_online:
                self._yield.shared_online = online
                self._yield.shared_since = self._clock()
            # Answered by tick(), once it is clear that no better panel leads.
            # "online" is never answered, so two leaders cannot keep triggering
            # each other.
            if payload == "offline" and self._is_leader:
                self._offline_seen = True
            return
        if topic != self._claim_topic:
            return
        try:
            parsed = json.loads(payload)
        except (json.JSONDecodeError, ValueError):
            logger.debug("ignoring non-JSON mesh leader claim %r", payload)
            return
        if not isinstance(parsed, dict):
            logger.debug("ignoring non-object mesh leader claim %r", payload)
            return
        panel = parsed.get("panel")
        priority = parsed.get("priority")
        # bool subclasses int, but a JSON true/false is not a priority.
        if (
            not isinstance(panel, str)
            or isinstance(priority, bool)
            or not isinstance(priority, int)
        ):
            logger.debug("ignoring malformed mesh leader claim %r", payload)
            return
        if panel == self._panel:
            # Our own echo — or our own ghost retained claim from a previous
            # process. A dead leader's retained ghost must never block its own
            # restart from re-claiming, so own-panel claims carry no signal.
            return
        self._other_claim = ((priority, panel), self._clock())

    async def tick(self) -> None:
        """Advance the election state machine (call every couple of seconds).

        Every decision depends only on clock() deltas, never on call counts,
        so the cadence the run loop happens to achieve cannot change the
        protocol's timing.
        """
        if self._priority < 1:
            return
        now = self._clock()
        other = self._live_other()
        mine = (self._priority, self._panel)

        if self._is_leader:
            self._check_view(now)
            if other is not None and (other < mine or self._claimed_since_offer()):
                # A better claimant is alive, or this panel is blind and any
                # claimant will do: step down. The retained claim is
                # deliberately NOT cleared or republished — the new
                # claimant overwrites it with its own.
                self._is_leader = False
                self._offline_seen = False
                self._forget_view(now)
                await self._invoke("on_lose", self._on_lose)
                logger.warning("lost mesh leadership to panel %s (priority %d)", other[1], other[0])
                return
            # Before the claim publish: a better claim could arrive during that
            # await, and the check above would be out of date.
            if self._offline_seen:
                self._offline_seen = False
                if self._on_offline is not None:
                    self._on_offline()
            if self._yield.offered_at is None and now - self._last_beat >= self._heartbeat_seconds:
                await self._publish_claim()
                self._last_beat = now
            return

        if self._yield.offered_at is not None and other is not None:
            # The session was rebuilt while this blind panel was making room,
            # and somebody has taken over since.
            self._pending_since = None
            self._forget_view(now)
        if self._yield.deferring and self._defers(other, now):
            return

        if self._pending_since is not None:
            if other is not None and other < mine:
                self._pending_since = None
                logger.info(
                    "yielding pending mesh claim to panel %s (priority %d)", other[1], other[0]
                )
            elif now - self._pending_since >= self._heartbeat_seconds:
                # Nobody better objected for a full heartbeat: take over. The
                # confirmation publish doubles as the first heartbeat.
                self._pending_since = None
                self._is_leader = True
                await self._publish_claim()
                self._last_beat = now
                await self._invoke("on_acquire", self._on_acquire)
                logger.warning(
                    "acquired mesh leadership as panel %s (priority %d)",
                    self._panel,
                    self._priority,
                )
            return

        # STANDBY: claim unless somebody better is demonstrably alive.
        if other is None or mine < other:
            await self._publish_claim()
            self._pending_since = now
            logger.info(
                "claiming mesh leadership as panel %s (priority %d)",
                self._panel,
                self._priority,
            )

    def _check_view(self, now: float) -> None:
        """Stop or resume renewing the claim, depending on this leader's mesh view."""
        failed = self._failed_reads() if self._failed_reads is not None else None
        if failed is None:
            return
        state = self._yield
        if failed == 0:
            state.blind_since = None
            if state.usable_since is None:
                state.usable_since = now
            elif now - state.usable_since >= MESH_YIELD_SECONDS:
                state.hold_seconds = MESH_YIELD_SECONDS
            if state.offered_at is not None:
                state.offered_at = None
                logger.info("mesh is readable again; keeping mesh leadership")
            return
        state.usable_since = None
        if state.blind_since is None:
            state.blind_since = now
        if (
            state.offered_at is None
            and failed >= MESH_YIELD_MIN_FAILED_READS
            and now - state.blind_since >= state.hold_seconds
        ):
            state.offered_at = now
            state.hold_seconds = min(2 * state.hold_seconds, MESH_YIELD_MAX_SECONDS)
            logger.warning(
                "no usable view of the mesh for %.0f s; any other panel may now take it over",
                now - state.blind_since,
            )

    def _claimed_since_offer(self) -> bool:
        offered_at = self._yield.offered_at
        return (
            offered_at is not None
            and self._other_claim is not None
            and self._other_claim[1] >= offered_at
        )

    def _forget_view(self, now: float) -> None:
        """No longer leader: this panel stops reading the mesh."""
        state = self._yield
        state.deferring = state.offered_at is not None
        state.blind_since = state.usable_since = state.offered_at = None
        if state.shared_online is False:
            # That was our own value. Give the new leader its full time.
            state.shared_since = now

    def _defers(self, other: tuple[int, str] | None, now: float) -> bool:
        """Whether a panel that made room still leaves the mesh to the others."""
        state = self._yield
        if other is not None:
            if state.shared_online is None:
                return True
            age = now - state.shared_since
            if state.shared_online:
                if age >= MESH_YIELD_SECONDS:
                    state.hold_seconds = MESH_YIELD_SECONDS
                return True
            if age < state.hold_seconds:
                return True
            # The new leader (an older agent, perhaps) serves nothing either.
        elif (
            self._other_claim is not None
            and now - self._other_claim[1] < 4 * self._heartbeat_seconds
        ):
            # The new leader fell silent. A panel that can see the mesh goes first.
            return True
        state.deferring = False
        return False

    def _live_other(self) -> tuple[int, str] | None:
        """The freshest other-panel claim's rank, or None when absent/stale.

        Stale means 3 heartbeats old: the incumbent gets to miss two beats
        before standbys treat it as dead.
        """
        if self._other_claim is None:
            return None
        rank, received_at = self._other_claim
        if self._clock() - received_at >= 3 * self._heartbeat_seconds:
            return None
        return rank

    async def _publish_claim(self) -> None:
        """Publish our retained claim (sorted keys keep the payload byte-stable)."""
        payload = json.dumps({"panel": self._panel, "priority": self._priority}, sort_keys=True)
        await self._mqtt.publish(self._claim_topic, payload, retain=True)

    async def _invoke(self, name: str, cb: Callable[[], Awaitable[None]]) -> None:
        """Await a transition callback, isolating its exceptions.

        A failing on_acquire/on_lose must not wedge the election: the state
        transition has already happened, a failed reconcile is repaired by
        the next leader-resync, and a failed withdraw leaves only harmless
        subscriptions behind.
        """
        try:
            await cb()
        except Exception:
            logger.exception("mesh leadership %s callback failed; continuing", name)
