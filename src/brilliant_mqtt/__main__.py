"""Entrypoint: wire the real adapters and run the supervised bridge loop.

``python -m brilliant_mqtt`` on the panel. The process is also under systemd
``Restart=always`` — the in-process supervisor loop here is belt-and-braces so a
transient bus/broker drop does not require a full process restart.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import NoReturn

from brilliant_mqtt import __version__
from brilliant_mqtt.ambilight import (
    AmbilightController,
    GStreamerCameraAdapter,
    retire_ambilight_topics,
)
from brilliant_mqtt.atmosphere import (
    AlsaMicrophoneAdapter,
    AtmosphereController,
    CastV2PhotoClient,
    HttpAtmosphereCurator,
    retire_atmosphere_topics,
)
from brilliant_mqtt.bridge import Bridge, HotPollReadTimeout, WriteThrottle
from brilliant_mqtt.bus import (
    BusStartFencedError,
    HostedVirtualPeripheralAdapter,
    RpcBusAdapter,
)
from brilliant_mqtt.bus_fence import RESOURCE_CLOSE_TASKS, run_bounded
from brilliant_mqtt.config import Settings
from brilliant_mqtt.desired_state import DesiredState
from brilliant_mqtt.diagnostics import ResponseDiagnostics, SessionRebuildReason
from brilliant_mqtt.discovery import availability_topic, meta_topic
from brilliant_mqtt.heartbeat import MAX_SESSION_RETRY_BACKOFF_S, write_heartbeat, write_phase
from brilliant_mqtt.mesh_leader import MeshLeader
from brilliant_mqtt.motion_derive import MotionDeriver
from brilliant_mqtt.mqttio import AioMqttAdapter
from brilliant_mqtt.protocols import BusClient, CommandSubscribeError
from brilliant_mqtt.retained_topics import RetainedLedgerError, RetainedTopicLedger
from brilliant_mqtt.scene_bridge import SceneBridge
from brilliant_mqtt.virtual_sliders import (
    VirtualSliderController,
    has_persisted_slider_backups,
    parse_virtual_slider_specs,
)

log = logging.getLogger(__name__)

# Backoff before reconnecting after a failed/ended session.
_BACKOFF_S = 5
# A session goes on without Atmosphere after this many failed starts in a row, but not
# before they have failed for this long: a panel that is still booting recovers.
_ATMOSPHERE_START_ATTEMPTS = 3
_ATMOSPHERE_START_PATIENCE_S = 120.0
# How long a start that was cancelled may take to end before it counts as stuck.
_ATMOSPHERE_LATE_START_S = 15.0
# A ledger failure requires operator action (repair the file/filesystem), not a
# hot reconnect loop. Keep retrying so recovery is automatic, but slowly enough
# that one affected panel cannot churn the broker.
_LEDGER_BACKOFF_S = MAX_SESSION_RETRY_BACKOFF_S
# Loop tick when the hot poll is disabled (stale checks still need a cadence).
_IDLE_TICK_S = 30.0
# Version 0.9.2 detected a dead bus in roughly 1.5 hot-poll cycles (~12-20s,
# cadence-dependent). This quiet period moves detection to ~30s plus one poll
# cycle and read deadline (~40-45s). The stale-stream watchdog keeps running,
# but its 900s default means hot polling remains the first detector.
_HOT_POLL_TIMEOUT_BACKOFF_S = 30.0

# One total limit for starting the virtual sliders. The session polls nothing
# until they are up, and every unanswered bus read or write adds its own wait
# (#391, #394). Healthy starts only make a few short bus calls per slider.
_SLIDER_START_TIMEOUT_S = 60.0

# The virtual bus device carrying whole-home mesh loads. Published under the
# reserved "mesh" pseudo-panel by the elected leader, never the panel bridge.
_MESH_DEVICE_ID = "ble_mesh"


def _clock_ms() -> int:
    """Current wall-clock time in milliseconds for scene protocol timestamps."""
    return int(time.time() * 1_000)


class MqttConnectError(RuntimeError):
    """The MQTT connection attempt failed before session startup."""


@dataclass
class _SessionProgress:
    connect_failures: int = 0
    fenced_starts: int = 0
    atmosphere_failures: int = 0
    atmosphere_failing_since: float = 0.0

    def reconciled(self) -> None:
        self.connect_failures = 0

    def bus_started(self) -> None:
        # Also called for nonfenced start failures: the fence streak is broken.
        self.fenced_starts = 0


def _exit_fenced_process(count: int) -> NoReturn:
    log.error("bus start fenced %d consecutive times; restarting process", count)
    # asyncio.run() gathers cancelled tasks on exit. Resource-close stragglers
    # can resist cancellation forever, so graceful unwinding cannot restart us.
    os._exit(1)


class MqttReaderDeadError(RuntimeError):
    """The MQTT receive loop stopped unexpectedly, so rebuild the session."""


class BusStaleError(RuntimeError):
    """No bus push for longer than BUS_STALE_SECONDS — session presumed dead."""


class BusWriteStuckError(RuntimeError):
    """A bus write missed its deadline — rebuild the possibly poisoned session."""


class BusReconnectStormError(RuntimeError):
    """Bus reconnected past the rate threshold — session torn down to break the
    self-reinforcing storm (live incident, 2026-06-13)."""


class MqttTransportOverloadError(RuntimeError):
    """Inbound MQTT transport backlog exceeded its count/byte bound — shed the
    excess commands and rebuild the session, instead of aiomqtt silently
    discarding them (#90). This is admission control, not a lossless promise:
    QoS-0 inbound has no broker acknowledgment or retry semantics at all, so a
    shed message is simply gone — never redelivered by the broker regardless of
    session persistence. The excess is genuinely dropped, but observably, via a
    loud fail + reconnect, not silently. The detached reader task never surfaces
    this; only the session-loop accessor check does."""


_REBUILD_REASONS: dict[type[Exception], SessionRebuildReason] = {
    MqttReaderDeadError: "mqtt_reader_dead",
    BusStaleError: "bus_stale",
    BusWriteStuckError: "bus_write_stuck",
    BusReconnectStormError: "bus_reconnect_storm",
    MqttTransportOverloadError: "mqtt_transport_overload",
}


class _CoalescingCallback:
    """Collapse requests received during one callback into one trailing run."""

    def __init__(self, callback: Callable[[], Awaitable[None]]) -> None:
        self._callback = callback
        self._running = False
        self._dirty = False

    async def __call__(self) -> None:
        if self._running:
            self._dirty = True
            return
        self._running = True
        first_error: Exception | None = None
        try:
            while True:
                self._dirty = False
                try:
                    await self._callback()
                except Exception as error:
                    if first_error is None:
                        first_error = error
                if not self._dirty:
                    break
        finally:
            self._running = False
        if first_error is not None:
            raise first_error


def _is_reconnect_storm(bus: BusClient, settings: Settings) -> bool:
    """True when bus reconnects in the window meet/exceed the threshold.

    A reconnect storm — the lib auto-reconnecting many times/sec when the panel
    bus server drops the peer under load — is invisible to the stale watchdog
    because every reconnect also resets the push clock. It is detected by RATE
    instead, and the proven recovery is a full session rebuild after backoff
    (what a manual ``systemctl restart`` did in that incident). Threshold <= 0
    disables the breaker.
    """
    if settings.reconnect_storm_threshold <= 0:
        return False
    count = bus.recent_reconnects(settings.reconnect_storm_window_seconds)
    return count >= settings.reconnect_storm_threshold


def _make_desired(settings: Settings, name: str) -> DesiredState | None:
    """A loaded DesiredState for one bridge scope, or None when disabled."""
    if not settings.motion_reconcile_enabled:
        return None
    ds = DesiredState(Path(settings.motion_desired_state_dir) / f"{name}.json")
    ds.load()
    return ds


def _is_panel_device(device_id: str) -> bool:
    """Panel-bridge scope: every bus device EXCEPT the virtual mesh device.

    Keyed by device id so ONE predicate serves as both the bridge's include
    check and the bus ``want_device`` pre-filter (issue #98). The mesh device
    belongs to the elected fleet-wide leader under the "mesh" pseudo-panel;
    letting it leak into the panel namespace would duplicate every mesh entity
    on every participating panel. The scene bridge shares this same panel scope
    (its execution peripheral lives on the panel's own device, never on mesh).
    """
    return device_id != _MESH_DEVICE_ID


async def _run_session(
    settings: Settings,
    desired_panel: DesiredState | None,
    desired_mesh: DesiredState | None,
    diagnostics: ResponseDiagnostics | None = None,
    progress: _SessionProgress | None = None,
) -> None:
    """Run ONE bridge session: construct the adapters, serve forever, tear down.

    A module-level function (not a body inlined in :func:`run`'s while-loop)
    so the callbacks defined here close over stable function locals instead of
    loop variables (ruff B023). It owns the session's adapters end to end: the
    ``finally`` teardown runs on any exit, including cancellation.

    The desired-state stores are constructed by :func:`run` (process scope)
    and only wired here — see the comment there for why.
    """
    write_phase(settings.bus_phase_file, "pre_bus")
    participating = settings.mesh_priority >= 1
    mqtt = AioMqttAdapter(settings, diagnostics=diagnostics)
    bus = RpcBusAdapter(
        extra_device_ids=(_MESH_DEVICE_ID,) if participating else (), diagnostics=diagnostics
    )
    panel_bridge: Bridge | None = None
    mesh_bridge: Bridge | None = None
    leader: MeshLeader | None = None
    scene_bridge: SceneBridge | None = None
    virtual_slider_controller: VirtualSliderController | None = None
    ambilight_controller: AmbilightController | None = None
    atmosphere_controller: AtmosphereController | None = None
    mqtt_connected = False
    closing = False
    phase_marker_failure_logged = False
    try:
        owned_topics = RetainedTopicLedger(
            settings.panel,
            Path(settings.retained_topics_file),
        )
        await owned_topics.async_load()

        # Shared write-throttle: both Bridge instances in this process use the
        # same Thrift bus, so the global min-write-spacing must be enforced
        # bus-wide, not per-bridge.  A single WriteThrottle shared here
        # prevents the combined rate from exceeding the intended limit.
        write_throttle = WriteThrottle()

        # ONE deriver per session, shared by both bridges like the throttle:
        # hold state is keyed by peripheral_id and the two scopes never
        # overlap, so sharing is safe and keeps construction symmetric.
        deriver = (
            MotionDeriver(
                settings.motion_derived_hold_s,
                native_passthrough=settings.motion_native_passthrough,
            )
            if settings.motion_derived_enabled
            else None
        )

        def _beat() -> None:
            nonlocal phase_marker_failure_logged
            write_heartbeat(settings.bus_heartbeat_file, time.time)
            if not write_phase(settings.bus_phase_file, "bus", bus_read_succeeded=True):
                log.log(
                    logging.DEBUG if phase_marker_failure_logged else logging.ERROR,
                    "bus phase marker unavailable; reboot guard disabled",
                )
                phase_marker_failure_logged = True

        # Bridges register their bus/mqtt callbacks in __init__, BEFORE any I/O
        # starts — so no early change/command event is missed.
        panel_bridge = Bridge(
            bus,
            mqtt,
            settings.panel,
            include=_is_panel_device,
            desired=desired_panel,
            deriver=deriver,
            heartbeat=_beat,
            reconcile_min_interval_s=settings.motion_reconcile_min_interval_s,
            reconcile_max_writes_per_tick=settings.motion_reconcile_max_writes_per_tick,
            reconcile_min_write_spacing_s=settings.motion_reconcile_min_write_spacing_s,
            write_throttle=write_throttle,
            owned_topics=owned_topics,
            deployment_id=settings.deployment_id,
            diagnostics=diagnostics,
            motion_native_passthrough=settings.motion_native_passthrough,
            motion_default_high_threshold=settings.motion_default_high_threshold,
            motion_default_low_threshold=settings.motion_default_low_threshold,
        )

        if participating:

            def _mesh_in_scope(device_id: str) -> bool:
                # Leadership gates pushes AND polls: a non-leader (or fresh
                # ex-leader, whose _on_change stays registered after
                # withdraw()) must publish nothing on the mesh namespace.
                # `leader` is late-bound on purpose — callbacks first fire
                # after bus.start(), by which time it is assigned below. The bus
                # consults this SAME live closure as want_device (issue #98), so
                # the first push after leader.tick() flips is_leader is admitted
                # and normalized — no stale cached leadership snapshot.
                return device_id == _MESH_DEVICE_ID and leader is not None and leader.is_leader

            mesh_bridge_instance = Bridge(
                bus,
                mqtt,
                "mesh",
                include=_mesh_in_scope,
                desired=desired_mesh,
                deriver=deriver,
                heartbeat=_beat,
                reconcile_min_interval_s=settings.motion_reconcile_min_interval_s,
                reconcile_max_writes_per_tick=settings.motion_reconcile_max_writes_per_tick,
                reconcile_min_write_spacing_s=settings.motion_reconcile_min_write_spacing_s,
                write_throttle=write_throttle,
                owned_topics=None,
                motion_native_passthrough=settings.motion_native_passthrough,
                motion_default_high_threshold=settings.motion_default_high_threshold,
                motion_default_low_threshold=settings.motion_default_low_threshold,
            )
            mesh_bridge = mesh_bridge_instance

            async def _on_mesh_acquire() -> None:
                await mesh_bridge_instance.reconcile()
                if virtual_slider_controller is not None:
                    await virtual_slider_controller.on_mesh_leadership_acquired()

            async def _on_mesh_lose() -> None:
                await mesh_bridge_instance.request_mesh_withdraw()

            leader = MeshLeader(
                mqtt,
                settings.panel,
                settings.mesh_priority,
                settings.mesh_heartbeat_seconds,
                on_acquire=_on_mesh_acquire,
                on_lose=_on_mesh_lose,
                availability_topic=availability_topic("mesh"),
                on_offline=mesh_bridge_instance.repair_mesh_availability,
                failed_reads=mesh_bridge_instance.mesh_failed_reads,
                can_read=bus.mesh_readable,
                read_seconds=(
                    settings.hot_poll_seconds
                    if settings.hot_poll_seconds > 0
                    else settings.resync_seconds
                ),
            )

        scene_bridge = (
            SceneBridge(
                bus,
                mqtt,
                settings.panel,
                Path(settings.scene_watermark_file),
                _clock_ms,
                # Same panel scope as the panel bridge (issue #98): the scene
                # execution peripheral lives on the panel's own device, never on
                # the mesh device, so a mesh push is skipped before normalization
                # instead of normalized and then dropped by the peripheral-id
                # filter. Admits the own device (never under-admits an execution).
                want_device=_is_panel_device,
                # #113: the session's own QoS-1 acknowledgements and drop
                # signal attribute a poison frame; details go to diag meta.
                session_signals=mqtt,
                diagnostics=diagnostics,
            )
            if settings.scene_bridge_enabled
            else None
        )

        async def _reconcile_after_bus_reconnect() -> None:
            # After a bus reconnect, pushes (and the observer's get_all mirror)
            # may have missed changes — re-reconcile to republish the truth.
            if closing:
                return
            await panel_bridge.reconcile_after_reconnect()
            if not closing and mesh_bridge is not None and leader is not None and leader.is_leader:
                await mesh_bridge.reconcile()

        bus.on_reconnect(_CoalescingCallback(_reconcile_after_bus_reconnect))

        try:
            await mqtt.connect()
        except Exception as error:
            raise MqttConnectError("MQTT connection failed") from error
        mqtt_connected = True
        if participating and leader is not None:
            # Join the election before bus data flows; the FIRST mesh
            # reconcile is acquisition's job (on_acquire), not startup's.
            await leader.start()
        # Stamped right at the local-bus handshake boundary: a failure here
        # (or in bus.start() itself) is a genuine bus-side failure and must
        # leave the phase at "bus" (contract: sustained handshake failures
        # still qualify for the reboot guard). Anything that fails BEFORE
        # this line — mqtt.connect(), the mesh-election join — is an
        # MQTT/mesh-side startup failure, not a bus failure, and must leave
        # the phase at "pre_bus".
        if not write_phase(settings.bus_phase_file, "bus"):
            log.error("bus phase marker unavailable; reboot guard disabled")
            phase_marker_failure_logged = True
        try:
            await bus.start()
        except BusStartFencedError:
            raise
        except Exception:
            if progress is not None:
                progress.bus_started()
            raise
        else:
            if progress is not None:
                progress.bus_started()
        await panel_bridge.reconcile()
        if progress is not None:
            progress.reconciled()
        if scene_bridge is not None:
            await scene_bridge.async_start()

        vs_state_path = (
            Path(settings.motion_desired_state_dir) / "virtual-sliders.json"
            if settings.motion_desired_state_dir
            else None
        )
        raw_vs_json = settings.virtual_sliders_json.strip()
        if raw_vs_json or has_persisted_slider_backups(vs_state_path):
            try:
                own_dev = bus.own_device_id or ""
                vs_specs = parse_virtual_slider_specs(raw_vs_json, own_dev) if raw_vs_json else []
                if vs_specs or has_persisted_slider_backups(vs_state_path):
                    virtual_slider_controller = VirtualSliderController(
                        bus=bus,
                        mqtt=mqtt,
                        panel=settings.panel,
                        own_device_id=own_dev,
                        specs=vs_specs,
                        host_factory=lambda vspec, on_ext: HostedVirtualPeripheralAdapter(
                            vspec, on_ext
                        ),
                        state_path=vs_state_path,
                        owned_topics=owned_topics,
                        want_device=_is_panel_device,
                        is_mesh_leader=lambda: leader is not None and leader.is_leader,
                        mesh_native_ready=lambda: (
                            mesh_bridge is not None and mesh_bridge.mesh_native_ready()
                        ),
                    )
                    await run_bounded(
                        virtual_slider_controller.start(),
                        _SLIDER_START_TIMEOUT_S,
                        "virtual slider start",
                        virtual_slider_controller.shutdown,
                    )
            except Exception:
                log.exception("virtual slider controller startup failed; continuing without it")
                if virtual_slider_controller is not None:
                    await virtual_slider_controller.shutdown()
                virtual_slider_controller = None
        if settings.ambilight_enabled:
            try:
                amb_state_path = (
                    Path(settings.motion_desired_state_dir) / "ambilight.json"
                    if settings.motion_desired_state_dir
                    else None
                )
                ambilight_controller = AmbilightController(
                    mqtt=mqtt,
                    panel=settings.panel,
                    camera=GStreamerCameraAdapter(
                        privacy_off=panel_bridge.is_privacy_off,
                        privacy_epoch=panel_bridge.camera_privacy_epoch,
                    ),
                    state_path=amb_state_path,
                    default_enabled=False,
                    default_interval_s=settings.ambilight_interval_s,
                    owned_topics=owned_topics,
                    privacy_off=panel_bridge.is_privacy_off,
                    privacy_epoch=panel_bridge.camera_privacy_epoch,
                )
                await ambilight_controller.start()
            except Exception:
                log.exception("ambilight controller startup failed; rebuilding session")
                raise
        else:
            await retire_ambilight_topics(mqtt, settings.panel, owned_topics)

        if settings.atmosphere_enabled:
            try:
                atm_dir = (
                    Path(settings.motion_desired_state_dir)
                    if settings.motion_desired_state_dir
                    else None
                )
                atm_state_path = atm_dir / "atmosphere.json" if atm_dir else None
                atm_cache_path = atm_dir / "atmosphere-album-cache.json" if atm_dir else None

                async def _on_atm_ambiled(turn_on: bool) -> None:
                    if ambilight_controller is not None:
                        await ambilight_controller.on_mqtt_command(
                            f"brilliant/{settings.panel}/ambilight/set_enabled",
                            "ON" if turn_on else "OFF",
                        )

                atmosphere_controller = AtmosphereController(
                    mqtt=mqtt,
                    panel=settings.panel,
                    display=CastV2PhotoClient(
                        settings.atmosphere_cast_host,
                        settings.atmosphere_cast_port,
                    ),
                    mic=AlsaMicrophoneAdapter(
                        device=settings.atmosphere_mic_device,
                        privacy_off=panel_bridge.is_privacy_off,
                        privacy_epoch=panel_bridge.camera_privacy_epoch,
                    ),
                    curator=HttpAtmosphereCurator(
                        gemini_api_key=settings.atmosphere_gemini_api_key,
                        gemini_model=settings.atmosphere_gemini_model,
                        pexels_api_key=settings.atmosphere_pexels_api_key,
                        personal_album_url=settings.atmosphere_personal_album_url,
                        stt_url=settings.atmosphere_stt_url,
                        curate_url=settings.atmosphere_curate_url,
                        album_cache_path=atm_cache_path,
                    ),
                    bus=bus,
                    host_factory=lambda vspec, on_ext: HostedVirtualPeripheralAdapter(
                        vspec, on_ext
                    ),
                    peripheral_id=settings.atmosphere_peripheral_id,
                    display_name=settings.atmosphere_name,
                    room_ids=(settings.atmosphere_room_id,) if settings.atmosphere_room_id else (),
                    ambiled_peripheral_id=settings.atmosphere_ambiled_peripheral_id,
                    ambiled_brightness_pct=settings.atmosphere_ambiled_brightness_pct,
                    on_ambiled_coupled=_on_atm_ambiled,
                    state_path=atm_state_path,
                    owned_topics=owned_topics,
                    privacy_off=panel_bridge.is_privacy_off,
                    privacy_epoch=panel_bridge.camera_privacy_epoch,
                )
                await atmosphere_controller.start()
                if progress is not None:
                    progress.atmosphere_failures = 0
            except RetainedLedgerError:
                raise
            except Exception:
                if progress is None:
                    raise
                now = asyncio.get_running_loop().time()
                if progress.atmosphere_failures == 0:
                    progress.atmosphere_failing_since = now
                progress.atmosphere_failures += 1
                if RESOURCE_CLOSE_TASKS:
                    await asyncio.wait(set(RESOURCE_CLOSE_TASKS), timeout=_ATMOSPHERE_LATE_START_S)
                # A start that is still stuck would block the next bus start too.
                if not RESOURCE_CLOSE_TASKS and (
                    progress.atmosphere_failures < _ATMOSPHERE_START_ATTEMPTS
                    or now - progress.atmosphere_failing_since < _ATMOSPHERE_START_PATIENCE_S
                ):
                    log.exception("atmosphere controller startup failed; rebuilding session")
                    raise
                log.exception(
                    "atmosphere controller startup failed; continuing without it until the "
                    "next bus or MQTT session"
                )
                if atmosphere_controller is not None:
                    await atmosphere_controller.shutdown()
                atmosphere_controller = None
                await retire_atmosphere_topics(mqtt, settings.panel, owned_topics)
        else:
            await retire_atmosphere_topics(mqtt, settings.panel, owned_topics)

        tick = settings.hot_poll_seconds if settings.hot_poll_seconds > 0 else _IDLE_TICK_S
        next_resync = time.monotonic() + settings.resync_seconds
        # Set after a first hot-poll read timeout: the earliest monotonic time
        # the single retry may run. None means no retry is pending.
        hot_poll_retry_at: float | None = None
        consecutive_resync_failures = 0
        while True:
            await asyncio.sleep(tick)

            # The wired feedback publisher runs detached and cannot propagate a
            # ledger failure to its caller; fail closed here instead (#177).
            # First, so an unrelated fault in this tick cannot discard it.
            ledger_failure = owned_topics.consume_failure()
            if ledger_failure is not None:
                raise ledger_failure

            # The MQTT reader is intended to remain alive for the whole
            # session; either an exception or a plain return requires rebuild.
            if mqtt.consume_reader_failure():
                raise MqttReaderDeadError("MQTT reader stopped — rebuilding session")

            # An (uncancelled) closed-source write exceeded the bus adapter's
            # fixed hard cap without settling — a wedged transport, so rebuild
            # even if pushes remain healthy (#72).
            if bus.consume_write_timeout():
                raise BusWriteStuckError("bus write timed out — rebuilding session")

            # Inbound MQTT transport backlog exceeded its count/byte bound: a
            # stalled command lane backpressured the sole broker reader while
            # commands kept arriving (#90). Fail loudly and rebuild — shedding the
            # excess — rather than letting aiomqtt silently discard. The rebuild
            # takes run()'s outer _BACKOFF_S like every session-ending fault, so a
            # sustained flood cannot spin the rebuild loop unbounded.
            if mqtt.consume_transport_overload():
                raise MqttTransportOverloadError(
                    "MQTT transport backlog exceeded its bound — rebuilding session"
                )

            # Stale-stream watchdog: a silently dead notification stream
            # freezes pushes AND get_all (pilot finding 2026-06-12) — only
            # a full session rebuild restores a trustworthy view.
            if settings.bus_stale_seconds > 0:
                age = bus.seconds_since_last_push()
                if age is not None and age > settings.bus_stale_seconds:
                    raise BusStaleError(
                        f"no bus push for {age:.0f}s (threshold {settings.bus_stale_seconds:.0f}s)"
                    )

            # Reconnect-storm breaker: a saturated panel bus server drops our
            # peer repeatedly; the lib's aggressive auto-reconnect + our
            # re-reconcile feed the loop (incident 2026-06-13). Tear the session
            # down so the supervisor backoff gives the bus server a breather.
            if _is_reconnect_storm(bus, settings):
                raise BusReconnectStormError(
                    f"bus reconnected >={settings.reconnect_storm_threshold} times in "
                    f"{settings.reconnect_storm_window_seconds:.0f}s — rebuilding session"
                )

            if participating and leader is not None:
                await leader.tick()

            # Hot poll: bounds state staleness at the poll cadence; the
            # bridge's diff cache keeps unchanged payloads off MQTT.
            if settings.hot_poll_seconds > 0 and (
                hot_poll_retry_at is None or time.monotonic() >= hot_poll_retry_at
            ):
                try:
                    try:
                        devices = await bus.get_all(
                            include_extras=participating and leader is not None and leader.is_leader
                        )
                    except (TimeoutError, asyncio.TimeoutError) as error:
                        # Type only the shared scoped read. Neither bridge sees
                        # this tick unless the complete snapshot is available.
                        raise HotPollReadTimeout("hot poll bus read timed out") from error
                    _beat()
                    await panel_bridge.poll_once(devices)
                    if mesh_bridge is not None and leader is not None and leader.is_leader:
                        await mesh_bridge.poll_once(devices)
                    if scene_bridge is not None:
                        await scene_bridge.poll_executions(devices)
                except HotPollReadTimeout:
                    # A timeout on the retry itself is the second consecutive
                    # miss: rebuild the session.
                    if hot_poll_retry_at is not None:
                        raise
                    hot_poll_retry_at = time.monotonic() + _HOT_POLL_TIMEOUT_BACKOFF_S
                    log.warning(
                        "hot poll bus read timed out; backing off for %.0fs before retrying once",
                        _HOT_POLL_TIMEOUT_BACKOFF_S,
                    )
                    # Treat panel + elected-mesh polling as one atomic health
                    # cycle. Leave a due resync deferred while this known-stall
                    # retry remains pending instead of spending resync strikes.
                    continue
                else:
                    # Only a fully successful combined cycle earns fresh grace.
                    hot_poll_retry_at = None

            # Periodic level-triggered resync: republishes retained discovery
            # + state, covering any push notifications that were missed.
            # A single missed bus read retries after the bounded stall window;
            # a missed SUBACK retains its next-tick retry from #76. A due resync
            # stays deferred while a hot-poll retry marks the bus known-stalled.
            if hot_poll_retry_at is None and time.monotonic() >= next_resync:
                try:
                    await panel_bridge.reconcile()
                    if mesh_bridge is not None and leader is not None and leader.is_leader:
                        await mesh_bridge.reconcile()
                except (TimeoutError, asyncio.TimeoutError):
                    if consecutive_resync_failures >= 1:
                        raise
                    consecutive_resync_failures = 1
                    next_resync = time.monotonic() + _HOT_POLL_TIMEOUT_BACKOFF_S
                    log.warning(
                        "resync bus read timed out; backing off for %.0fs before retrying once",
                        _HOT_POLL_TIMEOUT_BACKOFF_S,
                    )
                    continue
                except CommandSubscribeError as error:
                    if consecutive_resync_failures >= 1:
                        raise
                    consecutive_resync_failures = 1
                    log.warning("resync %s; retrying once before rebuilding session", error)
                    continue
                consecutive_resync_failures = 0
                next_resync = time.monotonic() + settings.resync_seconds
            if (
                virtual_slider_controller is not None
                and mesh_bridge is not None
                and leader is not None
                and leader.is_leader
                and mesh_bridge.mesh_native_ready()
            ):
                await virtual_slider_controller.reconcile_mesh_bindings()
    except RetainedLedgerError:
        # The ownership ledger is deliberately fail-closed: publishing retained
        # data without a durable ownership record would make later cleanup
        # unsafe. Still expose the cause through the one fixed, panel-owned meta
        # topic so Home Assistant can direct the operator to a meaningful fix.
        # This direct publish intentionally bypasses the unusable ledger.
        try:
            if not mqtt_connected:
                await mqtt.connect()
                mqtt_connected = True
            await mqtt.publish(
                meta_topic(settings.panel),
                json.dumps(
                    {
                        "agent_version": __version__,
                        "degraded": "retained_ledger",
                        **(
                            {"deployment_id": settings.deployment_id}
                            if settings.deployment_id is not None
                            else {}
                        ),
                    },
                    sort_keys=True,
                ),
                retain=True,
                qos=1,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            # Diagnostic delivery is best-effort and must never hide the
            # actionable RetainedLedgerError that caused this session to fail.
            log.exception("could not publish retained-ledger degraded diagnostic")
        raise
    finally:
        closing = True
        # Keep "bus" through teardown: both supervisor backoffs are far shorter
        # than stale_after, and the next attempt writes "pre_bus" at entry.
        # Best-effort teardown; consumers stop before the shared adapters, and
        # every component tolerates a never-fully-started state.
        if mesh_bridge is not None:
            try:
                await mesh_bridge.shutdown_mesh_feedback()
            except Exception:
                log.exception("mesh feedback shutdown failed during cleanup")
        if panel_bridge is not None:
            try:
                await panel_bridge.shutdown_wired_feedback()
            except Exception as error:
                log.error("WIRED_SHUTDOWN_FAILED %s", type(error).__name__)
        if virtual_slider_controller is not None:
            try:
                await virtual_slider_controller.shutdown()
            except Exception:
                log.exception("virtual slider controller shutdown failed during cleanup")
        if atmosphere_controller is not None:
            try:
                await atmosphere_controller.shutdown()
            except Exception:
                log.exception("atmosphere controller shutdown failed during cleanup")
        if ambilight_controller is not None:
            try:
                await ambilight_controller.shutdown()
            except Exception:
                log.exception("ambilight controller shutdown failed during cleanup")
        if scene_bridge is not None:
            try:
                await scene_bridge.async_shutdown()
            except Exception:
                log.exception("scene bridge shutdown failed during cleanup")
        try:
            await bus.shutdown()
        except Exception:
            log.exception("bus shutdown failed during cleanup")
        try:
            await mqtt.disconnect()
        except Exception:
            log.exception("mqtt disconnect failed during cleanup")


async def run(settings: Settings) -> None:
    """Supervise the bridge forever: (re)connect, reconcile, periodically resync."""
    # PROCESS-lifetime like DesiredState: rebuilds must not erase their own
    # diagnostic history. All sessions share this recorder; no disk persistence.
    diagnostics = ResponseDiagnostics()
    # Desired-state stores are PROCESS-lifetime, not session-lifetime: sessions
    # rebuild routinely (stale watchdog / storm breaker), and a rebuild must not
    # discard in-memory intent recorded while persistence was failing, nor
    # resurrect stale disk state over the operator's last command — so load()
    # runs exactly once, here.
    desired_panel = _make_desired(settings, f"{settings.panel}-faceplate")
    desired_mesh = _make_desired(settings, "mesh") if settings.mesh_priority >= 1 else None
    progress = _SessionProgress()
    while True:
        delay = _BACKOFF_S
        try:
            await _run_session(settings, desired_panel, desired_mesh, diagnostics, progress)
        except asyncio.CancelledError:
            raise
        except MqttConnectError:
            progress.connect_failures += 1
            delay = min(_BACKOFF_S * 2 ** min(progress.connect_failures - 1, 4), 60)
            diagnostics.note_session_rebuild("other")
            log.exception("MQTT connection failed; will reconnect after %ss", delay)
        except BusStartFencedError:
            progress.fenced_starts += 1
            diagnostics.note_session_rebuild("other")
            if progress.fenced_starts >= settings.bus_fenced_start_limit:
                _exit_fenced_process(progress.fenced_starts)
            log.exception("bus start fenced; will retry after backoff")
        except RetainedLedgerError:
            diagnostics.note_session_rebuild("other")
            log.exception("retained ledger unavailable; will reconnect after extended backoff")
            await asyncio.sleep(_LEDGER_BACKOFF_S)
            continue
        except Exception as error:
            diagnostics.note_session_rebuild(_REBUILD_REASONS.get(type(error), "other"))
            log.exception("bridge session failed; will reconnect after backoff")
        await asyncio.sleep(delay)


def main() -> None:
    """Read settings from the environment, configure logging, and run."""
    settings = Settings.from_env()
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    asyncio.run(run(settings))


if __name__ == "__main__":
    main()
