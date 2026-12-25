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

A panel that cannot read the mesh is no use as its leader (#390):

- A leader that has been blind for a while stops renewing its claim. To every
  other panel, older agents included, it then looks silent. It keeps leading and
  reading until somebody claims, so a home without a better panel loses nothing.
- A standby reads the mesh once before it claims. If it is blind, it leaves the
  mesh to the others. So leadership does not move at all between blind panels,
  and rank never keeps the one panel that can see the mesh from its turn.
"""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Awaitable, Callable

from brilliant_mqtt.protocols import CommandSubscribeError, MqttClient

logger = logging.getLogger(__name__)

# Retained leadership claim topic, shared by every participating panel.
MESH_LEADER_TOPIC = "brilliant/mesh/leader"

# How long a leader stays blind before it makes room. With the hot poll off,
# minutes pass between two reads, so time alone would not be enough.
MESH_YIELD_SECONDS = 120.0
MESH_YIELD_MIN_FAILED_READS = 3
# How often a blind standby that would like to claim reads the mesh again.
MESH_CHECK_SECONDS = 10.0


class MeshLeader:
    """Priority-based leader election over a retained MQTT claim topic.

    Three states, advanced by :meth:`tick` from the run loop:

    - STANDBY: no claim outstanding; claims as soon as no live better claim
      from another panel is known.
    - PENDING: claimed, waiting one heartbeat for a better claimant to object
      before taking over (keeps a simultaneous fleet start from flapping
      ownership).
    - LEADER: owns the mesh namespace; republishes the retained claim every
      heartbeat and steps down the moment a better fresh claim appears. Once
      blind for long, it is silent and steps down for any claim.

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
        can_read: Callable[[], Awaitable[bool]] | None = None,
        read_seconds: float = 0.0,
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
        # While leader: failed mesh reads in a row; 0 = usable, None = not known.
        self._failed_reads = failed_reads
        # While standby: whether this panel could read the mesh right now.
        self._can_read = can_read
        # How long a leader without a view needs to fall silent, if the other
        # panels read the mesh as often as this one (every *read_seconds*).
        self._yield_seconds = max(
            MESH_YIELD_SECONDS, (MESH_YIELD_MIN_FAILED_READS - 1) * read_seconds
        )
        # Someone put "offline" on the shared topic since the last leader tick.
        self._offline_seen = False

        self._is_leader = False
        # Set while a claim awaits its confirmation heartbeat (PENDING state).
        self._pending_since: float | None = None
        # clock() of the last heartbeat publish while leader.
        self._last_beat = 0.0
        # Freshest claim seen from ANOTHER panel: ((priority, panel), received_at).
        self._other_claim: tuple[tuple[int, str], float] | None = None
        # Since when no other panel has been heard.
        self._quiet_since = 0.0
        # Since when the other panel heard last has been claiming.
        self._other_since = 0.0
        # Last value on the shared availability topic.
        self._shared_online: bool | None = None
        # While leader: since when the mesh is unreadable, and the claim silent.
        self._blind_since: float | None = None
        self._silent_since: float | None = None
        # Made room and has not led since.
        self._made_room = False
        # The check looked fine even right after this panel had led without a
        # view, and has not failed since. So a good check proves nothing.
        self._check_in_doubt = False
        self._next_check = 0.0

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
        self._quiet_since = self._clock()
        await self._mqtt.subscribe(self._claim_topic)
        if self._availability_topic is not None:
            try:
                await self._mqtt.subscribe(self._availability_topic)
            except CommandSubscribeError as error:
                # Only the fast correction is lost; every resync still repeats
                # the leader's own availability.
                logger.warning("cannot watch %s: %s", self._availability_topic, error)

    async def _on_message(self, topic: str, payload: str) -> None:
        """Record another panel's claim, or an ``offline`` on the shared topic.

        The MQTT adapter fans EVERY inbound message to all registered
        callbacks, so anything off these topics is ignored here.
        """
        if topic == self._availability_topic:
            self._shared_online = payload == "online"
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
        now = self._clock()
        if (
            self._other_claim is None
            or self._other_claim[0][1] != panel
            # Without a hot poll a healthy leader ticks only every 30 s, so its
            # heartbeats can arrive later than a claim counts as live.
            or now - self._quiet_since >= 6 * self._heartbeat_seconds
        ):
            self._other_since = now
        self._quiet_since = now
        self._other_claim = ((priority, panel), now)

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
            if other is not None and (other < mine or self._claimed_since_silent()):
                # A better claimant is alive, or this panel is blind and any
                # claimant will do: step down. The retained claim is
                # deliberately NOT cleared or republished — the new claimant
                # overwrites it with its own.
                self._made_room = self._silent_since is not None
                self._is_leader = False
                self._offline_seen = False
                self._blind_since = self._silent_since = None
                await self._invoke("on_lose", self._on_lose)
                logger.warning("lost mesh leadership to panel %s (priority %d)", other[1], other[0])
                if self._made_room:
                    if self._shared_online is None:
                        # This topic can't be watched, but this panel itself
                        # has put "offline" there.
                        self._shared_online = False
                    self._check_in_doubt = await self._sees_mesh()
                return
            # Before the claim publish: a better claim could arrive during that
            # await, and the check above would be out of date.
            if self._offline_seen:
                self._offline_seen = False
                if self._on_offline is not None:
                    self._on_offline()
            if self._silent_since is None and now - self._last_beat >= self._heartbeat_seconds:
                await self._publish_claim()
                self._last_beat = now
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
                self._made_room = self._check_in_doubt = False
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
        if (other is None or mine < other) and await self._may_claim(now):
            await self._publish_claim()
            # Not *now*: the check before the claim can take seconds.
            self._pending_since = self._clock()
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
        if failed == 0:
            if self._silent_since is not None:
                logger.info("mesh is readable again; keeping mesh leadership")
            self._blind_since = self._silent_since = None
            return
        if self._blind_since is None:
            self._blind_since = now
        if (
            self._silent_since is None
            and failed >= MESH_YIELD_MIN_FAILED_READS
            and now - self._blind_since >= MESH_YIELD_SECONDS
        ):
            self._silent_since = now
            logger.warning(
                "no usable view of the mesh for %.0f s; any panel that has one may take it over",
                now - self._blind_since,
            )

    def _claimed_since_silent(self) -> bool:
        return (
            self._silent_since is not None
            and self._other_claim is not None
            and self._other_claim[1] >= self._silent_since
        )

    async def _may_claim(self, now: float) -> bool:
        """Whether this standby, which rank would let claim, is any use as leader."""
        if self._can_read is None:
            return True
        if self._made_room and self._live_other() is not None and self._shared_online is not False:
            # Do not interrupt a panel that serves the mesh.
            return False
        if now >= self._next_check:
            if not await self._sees_mesh():
                self._check_in_doubt = False
            elif not self._check_in_doubt or self._others_had_their_turn(now):
                return True
            self._next_check = now + MESH_CHECK_SECONDS
        # Blind. Lead only if no panel that can see the mesh came forward, and
        # only where it is of use: nobody else takes part, or a leader that is
        # gone left "online" behind.
        return now - self._quiet_since >= 4 * self._heartbeat_seconds and (
            self._other_claim is None or self._shared_online is not False
        )

    def _others_had_their_turn(self, now: float) -> bool:
        """Whether every other panel could have led since this one made room."""
        if self._live_other() is None:
            # A standby claims after 3 heartbeats, or one check later.
            return now - self._quiet_since >= 4 * self._heartbeat_seconds + MESH_CHECK_SECONDS
        # Time for the other one to fall silent, and for the next standby to
        # claim. Never wait any longer: an older agent does not make room at all.
        return now - self._other_since >= self._yield_seconds + 8 * self._heartbeat_seconds

    async def _sees_mesh(self) -> bool:
        if self._can_read is None:
            return True
        try:
            return await self._can_read()
        except Exception as error:
            logger.debug("mesh check failed: %s", error)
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
