"""Off-panel tests for the __main__ session wiring (M11 Step 3).

A real session needs the panel bus and a live broker, so only the pure
pieces are unit-tested here: the panel-scope predicate, and the leadership
gate the session builds — a mesh Bridge whose include predicate consults
``leader.is_leader``, so a non-leader (or fresh ex-leader, whose _on_change
stays registered after withdraw) publishes nothing on the mesh namespace.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import brilliant_mqtt.__main__ as main_mod
from brilliant_mqtt import __version__
from brilliant_mqtt import bus as bus_mod
from brilliant_mqtt import retained_topics as retained_topics_mod
from brilliant_mqtt.__main__ import _is_panel_device, _is_reconnect_storm, _make_desired
from brilliant_mqtt.bridge import Bridge, HotPollReadTimeout
from brilliant_mqtt.bus import RpcBusAdapter
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.config import Settings
from brilliant_mqtt.desired_state import DesiredState
from brilliant_mqtt.ha_control_protocol import mode_command_topic, scene_command_topic
from brilliant_mqtt.mesh_leader import MESH_LEADER_TOPIC, MeshLeader
from brilliant_mqtt.model import (
    BrilliantDevice,
    CaptureProvenance,
    DeviceKind,
    MeshInventory,
    Variable,
)
from brilliant_mqtt.protocols import CommandSubscribeError
from brilliant_mqtt.retained_topics import RetainedLedgerError
from brilliant_mqtt.write_admission import AdmissionTicket, WriteClass
from tests.fakes import (
    FakeBus,
    FakeClock,
    FakeMqtt,
    FakeSleeper,
    HeldWrites,
    _panel_dimmer,
    _settle,
    finishes,
)

HB = 10.0


def _settings(
    reconnect_storm_threshold: int = 20,
    reconnect_storm_window_seconds: float = 60.0,
) -> Settings:
    """A Settings with required fields filled and the breaker knobs overridable.

    The bus heartbeat/phase files are blanked so no session test touches the
    host's real ``/run`` (write_heartbeat/write_phase no-op on an empty path).
    This is the single source: every ``_run_session`` test builds its Settings
    through here (directly or via ``_hot_poll_settings``), so a session can
    never makedirs('/run/brilliant-mqtt') or stamp a pid file on the runner,
    and a failed-stamp WARNING from the real /run can't skew warning counts."""
    return Settings(
        panel="office",
        mqtt_host="h",
        mqtt_username="u",
        mqtt_password="p",
        reconnect_storm_threshold=reconnect_storm_threshold,
        reconnect_storm_window_seconds=reconnect_storm_window_seconds,
        bus_heartbeat_file="",
        bus_phase_file="",
    )


def _mesh_dimmer() -> BrilliantDevice:
    """A mesh load on the virtual ble_mesh bus device (live-verified shape)."""
    return BrilliantDevice(
        device_id="ble_mesh",
        peripheral_id="018691f1749b000701c4e689967b8e62",
        name="Office Desk Lights",
        kind=DeviceKind.LIGHT,
        peripheral_type=27,
        variables={
            "on": Variable("on", "0"),
            "intensity": Variable("intensity", "600"),
            "dimmable": Variable("dimmable", "1"),
        },
    )


class TestPanelScopePredicate:
    def test_panel_device_in_scope(self) -> None:
        assert _is_panel_device(_panel_dimmer().device_id) is True

    def test_mesh_device_out_of_scope(self) -> None:
        assert _is_panel_device(_mesh_dimmer().device_id) is False


class TestReconnectStormBreaker:
    """The run loop trips a session rebuild when the bus reconnects too many
    times in the window — the breaker the stale watchdog can't be (a storm
    keeps resetting the push clock). Threshold <= 0 disables it."""

    def test_trips_at_threshold(self) -> None:
        bus = FakeBus([])
        bus.reconnect_count = 20
        assert _is_reconnect_storm(bus, _settings(reconnect_storm_threshold=20)) is True

    def test_below_threshold_does_not_trip(self) -> None:
        bus = FakeBus([])
        bus.reconnect_count = 19
        assert _is_reconnect_storm(bus, _settings(reconnect_storm_threshold=20)) is False

    def test_zero_threshold_disables_breaker(self) -> None:
        bus = FakeBus([])
        bus.reconnect_count = 10_000
        assert _is_reconnect_storm(bus, _settings(reconnect_storm_threshold=0)) is False

    def test_queries_the_configured_window(self) -> None:
        bus = FakeBus([])
        bus.reconnect_count = 20
        _is_reconnect_storm(bus, _settings(reconnect_storm_window_seconds=42.0))
        assert bus.reconnect_window_queried == 42.0


class TestReconnectReconcileCoalescing:
    async def test_burst_runs_one_in_flight_and_exactly_one_trailing_call(self) -> None:
        first_started = asyncio.Event()
        release_first = asyncio.Event()
        calls = 0
        active = 0
        max_active = 0

        async def reconcile() -> None:
            nonlocal calls, active, max_active
            calls += 1
            active += 1
            max_active = max(max_active, active)
            try:
                if calls == 1:
                    first_started.set()
                    await release_first.wait()
            finally:
                active -= 1

        coalesced = main_mod._CoalescingCallback(reconcile)
        first = asyncio.create_task(coalesced())
        await asyncio.wait_for(first_started.wait(), timeout=0.1)

        await asyncio.gather(coalesced(), coalesced(), coalesced())
        assert calls == 1
        release_first.set()
        await first

        assert calls == 2
        assert max_active == 1

    async def test_request_after_idle_starts_a_new_call(self) -> None:
        calls = 0

        async def reconcile() -> None:
            nonlocal calls
            calls += 1

        coalesced = main_mod._CoalescingCallback(reconcile)

        await coalesced()
        await coalesced()

        assert calls == 2


def _data_topics(mqtt: FakeMqtt) -> list[str]:
    """Topics published OTHER than the leadership claim (the gated output)."""
    return [p[0] for p in mqtt.published if p[0] != MESH_LEADER_TOPIC]


class TestLeadershipGate:
    """The include-predicate gate the session wires for the mesh bridge.

    Step 2 left _on_change registered after withdraw(); checking
    leader.is_leader INSIDE the include predicate is what actually silences a
    non-leader/ex-leader for pushes AND polls — proven here end to end.
    """

    async def test_gate_silences_non_leader_then_opens_then_closes(self) -> None:
        device = _mesh_dimmer()
        bus = FakeBus([device])
        mqtt = FakeMqtt()
        clock = FakeClock()

        def _mesh_in_scope(device_id: str) -> bool:
            # Mirrors the late-binding closure in __main__._run_session.
            return device_id == "ble_mesh" and leader.is_leader

        mesh_bridge = Bridge(bus, mqtt, "mesh", include=_mesh_in_scope)
        leader = MeshLeader(
            mqtt,
            "office",
            1,
            HB,
            on_acquire=mesh_bridge.reconcile,
            on_lose=mesh_bridge.withdraw,
            clock=clock,
        )
        await leader.start()

        # Before leadership: pushes and polls publish NOTHING on the mesh
        # namespace, although the bus fan-out delivers the device here.
        await bus.emit(device)
        await mesh_bridge.poll_once()
        assert _data_topics(mqtt) == []

        # Acquisition (on_acquire = reconcile) opens the gate and publishes.
        await leader.tick()
        clock.advance(HB)
        await leader.tick()
        assert leader.is_leader
        assert any(t.startswith("homeassistant/") for t in _data_topics(mqtt))
        assert f"brilliant/mesh/{device.peripheral_id}/state" in _data_topics(mqtt)

        # A better claim arrives: step-down withdraws — and the gate keeps
        # the STILL-REGISTERED _on_change and the polls silent afterwards.
        await mqtt.inject(MESH_LEADER_TOPIC, json.dumps({"panel": "attic", "priority": 1}))
        await leader.tick()
        assert leader.is_leader is False
        mqtt.published.clear()
        await bus.emit(device)
        await mesh_bridge.poll_once()
        assert _data_topics(mqtt) == []


def _desired_settings(
    motion_reconcile_enabled: bool = True,
    motion_desired_state_dir: str = "/var/brilliant-mqtt/state",
) -> Settings:
    """Build a minimal Settings for _make_desired tests."""
    return Settings(
        panel="office",
        mqtt_host="h",
        mqtt_username="u",
        mqtt_password="p",
        motion_reconcile_enabled=motion_reconcile_enabled,
        motion_desired_state_dir=motion_desired_state_dir,
    )


def test_make_desired_disabled_returns_none(tmp_path: Path) -> None:
    s = _desired_settings(motion_reconcile_enabled=False, motion_desired_state_dir=str(tmp_path))
    assert _make_desired(s, "office-faceplate") is None


def test_make_desired_enabled_builds_loaded_store(tmp_path: Path) -> None:
    s = _desired_settings(motion_reconcile_enabled=True, motion_desired_state_dir=str(tmp_path))
    ds = _make_desired(s, "mesh")
    assert ds is not None
    assert ds.wanted("any") == {}  # loaded (empty) without error


class TestProcessLifetimeDesiredState:
    """Desired-state stores are PROCESS-lifetime, not session-lifetime: a
    session rebuild (stale watchdog / storm breaker — routine on this fleet)
    must not discard in-memory intent recorded while persistence was failing,
    nor resurrect stale disk state over the operator's last command."""

    async def test_run_reuses_desired_state_across_session_rebuilds(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        loads: list[DesiredState] = []
        orig_load = DesiredState.load

        def counting_load(ds: DesiredState) -> None:
            loads.append(ds)
            orig_load(ds)

        monkeypatch.setattr(DesiredState, "load", counting_load)
        monkeypatch.setattr(main_mod, "_BACKOFF_S", 0)

        seen: list[DesiredState | None] = []
        calls = 0

        async def fake_session(
            settings: Settings,
            desired_panel: DesiredState | None = None,
            desired_mesh: DesiredState | None = None,
            diagnostics: object | None = None,
            progress: main_mod._SessionProgress | None = None,
        ) -> None:
            del diagnostics
            nonlocal calls
            calls += 1
            seen.append(desired_panel)
            seen.append(desired_mesh)
            if calls == 1:
                raise RuntimeError("session died (storm)")
            raise asyncio.CancelledError

        monkeypatch.setattr(main_mod, "_run_session", fake_session)

        s = _desired_settings(motion_desired_state_dir=str(tmp_path))
        with pytest.raises(asyncio.CancelledError):
            await main_mod.run(s)

        assert calls == 2
        # The SAME store instance is handed to both sessions...
        assert seen[0] is not None and seen[0] is seen[2]
        assert seen[1] is seen[3]  # mesh not participating -> None both times
        # ...and the disk was read exactly once, at process start — a rebuild
        # must never re-load stale disk state over live in-memory intent.
        assert len(loads) == 1

    async def test_run_builds_separate_stores_when_mesh_participates(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setattr(main_mod, "_BACKOFF_S", 0)
        seen: list[DesiredState | None] = []

        async def fake_session(
            settings: Settings,
            desired_panel: DesiredState | None = None,
            desired_mesh: DesiredState | None = None,
            diagnostics: object | None = None,
            progress: main_mod._SessionProgress | None = None,
        ) -> None:
            del diagnostics
            seen.append(desired_panel)
            seen.append(desired_mesh)
            raise asyncio.CancelledError

        monkeypatch.setattr(main_mod, "_run_session", fake_session)

        s = Settings(
            panel="office",
            mqtt_host="h",
            mqtt_username="u",
            mqtt_password="p",
            mesh_priority=1,
            motion_desired_state_dir=str(tmp_path),
        )
        with pytest.raises(asyncio.CancelledError):
            await main_mod.run(s)

        assert seen[0] is not None and seen[1] is not None
        assert seen[0] is not seen[1]  # faceplate and mesh stores stay separate


class TestSupervisorBackoff:
    async def test_retained_ledger_failure_uses_sixty_second_backoff(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        session_calls = 0
        sleeps: list[float] = []

        async def failing_session(
            settings: Settings,
            desired_panel: DesiredState | None,
            desired_mesh: DesiredState | None,
            diagnostics: object | None = None,
            progress: main_mod._SessionProgress | None = None,
        ) -> None:
            del settings, desired_panel, desired_mesh, diagnostics
            nonlocal session_calls
            session_calls += 1
            raise RetainedLedgerError("persistent ledger failure")

        async def cancel_on_sleep(delay: float) -> None:
            sleeps.append(delay)
            raise asyncio.CancelledError

        monkeypatch.setattr(main_mod, "_run_session", failing_session)
        monkeypatch.setattr(asyncio, "sleep", cancel_on_sleep)

        with pytest.raises(asyncio.CancelledError):
            await main_mod.run(_desired_settings(motion_reconcile_enabled=False))

        assert session_calls == 1
        assert sleeps == [60.0]

    async def test_transient_session_failure_keeps_five_second_backoff(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        sleeps: list[float] = []

        async def failing_session(
            settings: Settings,
            desired_panel: DesiredState | None,
            desired_mesh: DesiredState | None,
            diagnostics: object | None = None,
            progress: main_mod._SessionProgress | None = None,
        ) -> None:
            del settings, desired_panel, desired_mesh, diagnostics
            raise RuntimeError("transient session failure")

        async def cancel_on_sleep(delay: float) -> None:
            sleeps.append(delay)
            raise asyncio.CancelledError

        monkeypatch.setattr(main_mod, "_run_session", failing_session)
        monkeypatch.setattr(asyncio, "sleep", cancel_on_sleep)

        with pytest.raises(asyncio.CancelledError):
            await main_mod.run(_desired_settings(motion_reconcile_enabled=False))

        assert sleeps == [5]

    async def test_sustained_transport_overload_paces_rebuilds_by_backoff(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A sustained flood raises MqttTransportOverloadError every session; the
        supervisor gates each rebuild behind the same outer _BACKOFF_S every
        session-ending fault takes, so the flood cannot spin the rebuild loop
        unbounded (#90 reconnect-storm concern — no new mechanism needed)."""
        # The error must be an ordinary Exception so run()'s outer `except
        # Exception` paces it, rather than a BaseException that would propagate
        # and kill the supervisor — that pacing is the whole storm defense here.
        assert issubclass(main_mod.MqttTransportOverloadError, Exception)
        assert not issubclass(main_mod.MqttTransportOverloadError, asyncio.CancelledError)

        session_calls = 0
        sleeps: list[float] = []

        async def overloaded_session(
            settings: Settings,
            desired_panel: DesiredState | None,
            desired_mesh: DesiredState | None,
            diagnostics: object | None = None,
            progress: main_mod._SessionProgress | None = None,
        ) -> None:
            del settings, desired_panel, desired_mesh, diagnostics
            nonlocal session_calls
            session_calls += 1
            raise main_mod.MqttTransportOverloadError("transport backlog exceeded")

        async def cancel_on_third_sleep(delay: float) -> None:
            sleeps.append(delay)
            if len(sleeps) >= 3:
                raise asyncio.CancelledError

        monkeypatch.setattr(main_mod, "_run_session", overloaded_session)
        monkeypatch.setattr(asyncio, "sleep", cancel_on_third_sleep)

        with pytest.raises(asyncio.CancelledError):
            await main_mod.run(_desired_settings(motion_reconcile_enabled=False))

        # One _BACKOFF_S gate per rebuild — paced, never a tight/unbounded spin.
        assert sleeps == [5, 5, 5]
        assert session_calls == 3


def _scene_settings(enabled: bool, watermark_file: str) -> Settings:
    """Build settings for scene session tests before and after the fields exist."""
    settings = _settings()
    object.__setattr__(settings, "scene_bridge_enabled", enabled)
    object.__setattr__(settings, "scene_watermark_file", watermark_file)
    return settings


class _SessionBus:
    capture_generation = 0
    capture_sequence = 0
    privacy_revocation = None

    def __init__(self, events: list[str]) -> None:
        self.events = events
        self.reconnect_callback: Callable[[], Awaitable[None]] | None = None
        self.snapshot = [_panel_dimmer(), _mesh_dimmer()]
        self.get_all_calls: list[bool] = []
        self.get_all_effects: list[BaseException | None] = []
        self.get_device_calls: list[str] = []
        self.write_timeout_latched = False
        self.write_timeout_checks = 0
        self.last_push_age: float | None = None
        self.commands: list[tuple[str, str, list[VarSet]]] = []
        self._capture_sequence = 0
        self._mesh_inventory_cbs: list[Callable[[MeshInventory], bool]] = []

    async def mesh_readable(self) -> bool:
        return True

    def on_reconnect(self, callback: Callable[[], Awaitable[None]]) -> None:
        self.events.append("bus_reconnect_callback")
        self.reconnect_callback = callback

    def on_change(
        self,
        callback: Callable[[BrilliantDevice], Awaitable[None]],
        *,
        coalesce_pushes: bool = True,
        want_device: Callable[[str], bool] | None = None,
    ) -> None:
        del callback, coalesce_pushes, want_device

    def on_mesh_inventory(
        self,
        callback: Callable[[MeshInventory], bool],
        *,
        tracked_ids: Callable[[], frozenset[str]],
        want_device: Callable[[str], bool],
        can_write: Callable[[str], bool],
    ) -> None:
        def deliver(evidence: MeshInventory) -> bool:
            return callback(evidence) if want_device("ble_mesh") else True

        self._mesh_inventory_cbs.append(deliver)

    async def start(self) -> None:
        self.events.append("bus_start")

    async def shutdown(self) -> None:
        self.events.append("bus_shutdown")

    async def get_all(self, *, include_extras: bool = True) -> list[BrilliantDevice]:
        self.events.append("bus_get_all")
        self._capture_sequence += 1
        boundary = CaptureProvenance(self.capture_generation, self._capture_sequence)
        if include_extras:
            for callback in self._mesh_inventory_cbs:
                callback(MeshInventory(0, provenance=boundary, phase="begin"))
        self.get_all_calls.append(include_extras)
        self.get_device_calls.append("own-device")
        if include_extras:
            self.get_device_calls.append("ble_mesh")
        if self.get_all_effects:
            effect = self.get_all_effects.pop(0)
            if effect is not None:
                raise effect
        devices = self._get_all_snapshot()
        if include_extras:
            ids = frozenset(d.peripheral_id for d in devices if d.device_id == "ble_mesh")
            for device in devices:
                if device.device_id == "ble_mesh":
                    device.capture_provenance = boundary
                    device.capture_complete = True
            evidence = MeshInventory(
                len(ids), ids, complete=True, provenance=boundary, phase="complete"
            )
            accepted = all([callback(evidence) for callback in self._mesh_inventory_cbs])
            return [d for d in devices if accepted or d.device_id != "ble_mesh"]
        return devices

    def _get_all_snapshot(self) -> list[BrilliantDevice]:
        return self.snapshot

    def seconds_since_last_push(self) -> float | None:
        return self.last_push_age

    def recent_reconnects(self, window_seconds: float) -> int:
        del window_seconds
        return 0

    def consume_write_timeout(self) -> bool:
        self.write_timeout_checks += 1
        latched = self.write_timeout_latched
        self.write_timeout_latched = False
        return latched

    def try_supersede(self, ticket: AdmissionTicket, new_payload: list[VarSet]) -> bool:
        return False

    async def set_variables(
        self,
        device_id: str,
        peripheral_id: str,
        sets: list[VarSet],
        *,
        write_class: WriteClass = WriteClass.INTERACTIVE_FIFO,
        ticket: AdmissionTicket | None = None,
    ) -> str:
        self.commands.append((device_id, peripheral_id, list(sets)))
        return "FakeSetVariablesResponse()"


class _SessionMqtt:
    def __init__(self, events: list[str]) -> None:
        self.events = events
        self.subscriptions: list[str] = []
        self.published: list[tuple[str, str, bool, int]] = []
        self.connect_error: Exception | None = None
        self.publish_error: Exception | None = None
        self.subscribe_effects: list[BaseException | None] = []
        self.command_callbacks: list[Callable[[str, str], Awaitable[None]]] = []
        self.reader_failure_latched = False
        self.reader_failure_checks = 0
        self.transport_overload_latched = False
        self.transport_overload_checks = 0

    def consume_transport_overload(self) -> bool:
        self.transport_overload_checks += 1
        latched = self.transport_overload_latched
        self.transport_overload_latched = False
        return latched

    def on_command(self, callback: Callable[[str, str], Awaitable[None]]) -> None:
        self.command_callbacks.append(callback)

    async def inject_command(self, topic: str, payload: str) -> None:
        for callback in self.command_callbacks:
            await callback(topic, payload)

    async def connect(self) -> None:
        self.events.append("mqtt_connect")
        if self.connect_error is not None:
            raise self.connect_error

    async def disconnect(self) -> None:
        self.events.append("mqtt_disconnect")

    def consume_reader_failure(self) -> bool:
        self.reader_failure_checks += 1
        failed = self.reader_failure_latched
        self.reader_failure_latched = False
        return failed

    async def publish(
        self,
        topic: str,
        payload: str,
        retain: bool = False,
        qos: int = 0,
    ) -> None:
        self.events.append("mqtt_publish")
        if self.publish_error is not None:
            raise self.publish_error
        self.published.append((topic, payload, retain, qos))

    async def subscribe(self, topic: str) -> None:
        self.events.append("mqtt_subscribe")
        if self.subscribe_effects:
            effect = self.subscribe_effects.pop(0)
            if effect is not None:
                raise effect
        self.subscriptions.append(topic)


class _SessionHarness:
    def __init__(
        self,
        monkeypatch: pytest.MonkeyPatch,
        *,
        scene_start_error: RuntimeError | None = None,
        scene_shutdown_error: RuntimeError | None = None,
        bridge_reconcile_error: Exception | None = None,
        bridge_reconcile_effects: dict[str, list[BaseException | None]] | None = None,
        bridge_poll_effects: dict[str, list[BaseException | None]] | None = None,
        bus_get_all_effects: list[BaseException | None] | None = None,
        leader_is_leader: bool = True,
        real_bridge: bool = False,
    ) -> None:
        self.events: list[str] = []
        self.ready = asyncio.Event()
        self.bus = _SessionBus(self.events)
        self.bus.get_all_effects = list(bus_get_all_effects or ())
        self.mqtt = _SessionMqtt(self.events)
        self.scene_start_error = scene_start_error
        self.scene_shutdown_error = scene_shutdown_error
        self.bridge_reconcile_error = bridge_reconcile_error
        self.bridge_reconcile_effects = {
            scope: list(effects) for scope, effects in (bridge_reconcile_effects or {}).items()
        }
        self.bridge_poll_effects = {
            scope: list(effects) for scope, effects in (bridge_poll_effects or {}).items()
        }
        self.poll_snapshots: dict[str, list[list[BrilliantDevice] | None]] = {
            "panel": [],
            "mesh": [],
        }
        self.scene_poll_snapshots: list[list[BrilliantDevice]] = []
        self.scene_instances: list[object] = []
        self.scene_bus: object | None = None
        self.scene_mqtt: object | None = None
        self.scene_panel: str | None = None
        self.scene_watermark_path: object | None = None
        self.scene_clock_ms: Callable[[], int] | None = None
        self.scene_want_device: Callable[[str], bool] | None = None
        self.scene_session_signals: object = None
        self.scene_diagnostics: object = None

        harness = self

        class SessionBridge:
            def __init__(self, *args: object, **kwargs: object) -> None:
                del kwargs
                self._scope = "mesh" if args[2] == "mesh" else "panel"
                harness.events.append(f"{self._scope}_bridge_construct")

            async def reconcile(self) -> None:
                harness.events.append(f"{self._scope}_reconcile")
                if self._scope == "panel" and harness.bridge_reconcile_error is not None:
                    raise harness.bridge_reconcile_error
                effects = harness.bridge_reconcile_effects.get(self._scope)
                if effects:
                    effect = effects.pop(0)
                    if effect is not None:
                        raise effect
                if self._scope == "panel":
                    harness.ready.set()

            async def reconcile_after_reconnect(self) -> None:
                await self.reconcile()

            async def poll_once(self, devices: list[BrilliantDevice] | None = None) -> None:
                harness.events.append(f"{self._scope}_poll")
                harness.poll_snapshots[self._scope].append(devices)
                effects = harness.bridge_poll_effects.get(self._scope)
                if effects:
                    effect = effects.pop(0)
                    if effect is not None:
                        raise effect

            def repair_mesh_availability(self) -> None:
                return

            def mesh_failed_reads(self) -> int:
                return 0

            async def withdraw(self) -> None:
                return

            async def shutdown_mesh_feedback(self) -> None:
                return

            async def shutdown_wired_feedback(self) -> None:
                return

        self.bridge_type = SessionBridge

        class SessionLeader:
            def __init__(self, *args: object, **kwargs: object) -> None:
                del args, kwargs
                self.is_leader = leader_is_leader

            async def start(self) -> None:
                harness.events.append("leader_start")

            async def tick(self) -> None:
                harness.events.append("leader_tick")

        class SessionSceneBridge:
            def __init__(
                self,
                bus: object,
                mqtt: object,
                panel: str,
                watermark_path: str | Path,
                clock_ms: Callable[[], int],
                want_device: Callable[[str], bool] | None = None,
                *,
                session_signals: object = None,
                diagnostics: object = None,
            ) -> None:
                harness.events.append("scene_bridge_construct")
                harness.scene_session_signals = session_signals
                harness.scene_diagnostics = diagnostics
                harness.scene_instances.append(self)
                harness.scene_bus = bus
                harness.scene_mqtt = mqtt
                harness.scene_panel = panel
                harness.scene_watermark_path = watermark_path
                harness.scene_clock_ms = clock_ms
                harness.scene_want_device = want_device

            async def async_start(self) -> None:
                harness.events.append("scene_bridge_start")
                if harness.scene_start_error is not None:
                    raise harness.scene_start_error

            async def async_shutdown(self) -> None:
                harness.events.append("scene_bridge_shutdown")
                if harness.scene_shutdown_error is not None:
                    raise harness.scene_shutdown_error

            async def poll_executions(self, devices: list[BrilliantDevice]) -> None:
                harness.events.append("scene_poll")
                harness.scene_poll_snapshots.append(devices)

        def mqtt_factory(settings: Settings, **kwargs: object) -> _SessionMqtt:
            del settings, kwargs
            self.events.append("mqtt_construct")
            return self.mqtt

        def bus_factory(*, extra_device_ids: tuple[str, ...], **kwargs: object) -> _SessionBus:
            del extra_device_ids, kwargs
            self.events.append("bus_construct")
            return self.bus

        monkeypatch.setattr(main_mod, "AioMqttAdapter", mqtt_factory)
        monkeypatch.setattr(main_mod, "RpcBusAdapter", bus_factory)
        if not real_bridge:
            monkeypatch.setattr(main_mod, "Bridge", SessionBridge)
        monkeypatch.setattr(main_mod, "MeshLeader", SessionLeader)
        monkeypatch.setattr(main_mod, "SceneBridge", SessionSceneBridge, raising=False)


async def _cancel_ready_session(harness: _SessionHarness, settings: Settings) -> None:
    task = asyncio.create_task(main_mod._run_session(settings, None, None))
    await asyncio.wait_for(harness.ready.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_session_joins_mesh_feedback_before_adapters_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _SessionHarness(monkeypatch)

    async def tracked_shutdown(bridge: Bridge) -> None:
        del bridge
        assert "bus_shutdown" not in harness.events
        assert "mqtt_disconnect" not in harness.events
        harness.events.append("mesh_feedback_joined")

    monkeypatch.setattr(harness.bridge_type, "shutdown_mesh_feedback", tracked_shutdown)
    await _cancel_ready_session(harness, _hot_poll_settings(mesh=True))
    assert harness.events[-3:] == ["mesh_feedback_joined", "bus_shutdown", "mqtt_disconnect"]


async def test_session_teardown_retires_wired_feedback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    ready = asyncio.Event()

    class ReadyMqtt(FakeMqtt):
        async def subscribe(self, topic: str) -> None:
            await super().subscribe(topic)
            if topic == "brilliant/office/gangbox_peripheral_0/set":
                ready.set()

    bus = FakeBus([_panel_dimmer()])
    mqtt = ReadyMqtt()
    sleeper = FakeSleeper()
    bridges: list[Bridge] = []

    def make_bridge(*args: Any, **kwargs: Any) -> Bridge:
        bridge = Bridge(*args, **kwargs, sleep=sleeper, wall_clock=FakeClock())
        bridges.append(bridge)
        return bridge

    monkeypatch.setattr(main_mod, "RpcBusAdapter", lambda **_kwargs: bus)
    monkeypatch.setattr(main_mod, "AioMqttAdapter", lambda *_args, **_kwargs: mqtt)
    monkeypatch.setattr(main_mod, "Bridge", make_bridge)
    settings = _settings()
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))

    session = asyncio.create_task(main_mod._run_session(settings, None, None))
    await ready.wait()
    await mqtt.inject(
        "brilliant/office/gangbox_peripheral_0/set",
        '{"state":"ON","brightness":85}',
    )
    bridge = bridges[0]
    deadlines = [slot.timer for slot in bridge._wired.values() if slot.timer is not None]

    session.cancel()
    with pytest.raises(asyncio.CancelledError):
        await session
    assert all(task.done() for task in deadlines)
    mqtt.published.clear()
    await sleeper.release_all()
    await asyncio.gather(*deadlines, return_exceptions=True)

    assert not bridge._wired
    assert not mqtt.published


def _hot_poll_settings(
    *,
    mesh: bool = False,
    resync_seconds: int = 3_600,
    hot_poll_seconds: float = 0.001,
) -> Settings:
    settings = _settings()
    object.__setattr__(settings, "hot_poll_seconds", hot_poll_seconds)
    object.__setattr__(settings, "bus_stale_seconds", 0)
    object.__setattr__(settings, "resync_seconds", resync_seconds)
    object.__setattr__(settings, "mesh_priority", 1 if mesh else 0)
    return settings


class _SessionLoopClock(FakeClock):
    """Deterministic clock/sleeper for the session coordinator's infinite loop."""

    def __init__(
        self,
        *,
        cancel_on_sleep: int | None = None,
        on_sleep: Callable[[int], Awaitable[None]] | None = None,
    ) -> None:
        super().__init__()
        self.cancel_on_sleep = cancel_on_sleep
        self.on_sleep = on_sleep
        self.sleeps: list[float] = []

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.advance(seconds)
        sleep_number = len(self.sleeps)
        if self.on_sleep is not None:
            await self.on_sleep(sleep_number)
        if sleep_number == self.cancel_on_sleep:
            raise asyncio.CancelledError
        if sleep_number > 100:
            raise AssertionError("session loop did not reach the expected terminal condition")


def _install_session_loop_clock(
    monkeypatch: pytest.MonkeyPatch,
    clock: _SessionLoopClock,
) -> None:
    monkeypatch.setattr(
        main_mod,
        "time",
        SimpleNamespace(monotonic=clock, time=clock),
    )
    monkeypatch.setattr(
        main_mod,
        "asyncio",
        SimpleNamespace(
            CancelledError=asyncio.CancelledError,
            TimeoutError=asyncio.TimeoutError,
            sleep=clock.sleep,
        ),
    )


class TestSharedHotPollSnapshot:
    async def test_leader_tick_reads_beats_once_and_shares_snapshot(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={"mesh": [asyncio.CancelledError()]},
        )
        beats: list[str] = []
        monkeypatch.setattr(
            main_mod,
            "write_heartbeat",
            lambda path, clock: beats.append(path),
        )

        with pytest.raises(asyncio.CancelledError):
            await main_mod._run_session(_hot_poll_settings(mesh=True), None, None)

        assert harness.bus.get_all_calls == [True]
        assert harness.poll_snapshots == {
            "panel": [harness.bus.snapshot],
            "mesh": [harness.bus.snapshot],
        }
        assert harness.poll_snapshots["panel"][0] is harness.poll_snapshots["mesh"][0]
        assert harness.bus.get_device_calls.count("ble_mesh") == 1
        assert len(beats) == 1

    async def test_standby_tick_never_reads_ble_mesh(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={"panel": [asyncio.CancelledError()]},
            leader_is_leader=False,
        )

        with pytest.raises(asyncio.CancelledError):
            await main_mod._run_session(_hot_poll_settings(mesh=True), None, None)

        assert harness.bus.get_all_calls == [False]
        assert harness.bus.get_device_calls.count("ble_mesh") == 0

    async def test_hot_poll_snapshot_reaches_scene_bridge_only_when_enabled(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        enabled = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={"panel": [None, asyncio.CancelledError()]},
        )
        settings = _scene_settings(True, str(tmp_path / "scene-state.json"))
        object.__setattr__(settings, "hot_poll_seconds", 0.001)
        object.__setattr__(settings, "bus_stale_seconds", 0)

        with pytest.raises(asyncio.CancelledError):
            await main_mod._run_session(settings, None, None)

        disabled = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={"panel": [asyncio.CancelledError()]},
        )
        with pytest.raises(asyncio.CancelledError):
            await main_mod._run_session(_hot_poll_settings(), None, None)

        assert enabled.scene_poll_snapshots == [enabled.bus.snapshot]
        assert enabled.scene_poll_snapshots[0] is enabled.poll_snapshots["panel"][0]
        assert disabled.scene_poll_snapshots == []

    @pytest.mark.parametrize(
        "timeout_error",
        # Python 3.10: asyncio.TimeoutError is a DISTINCT class from the
        # builtin (unified only in 3.11) — the shared-read boundary must
        # catch both.
        [TimeoutError("first"), asyncio.TimeoutError()],
        ids=["builtin", "asyncio"],
    )
    async def test_shared_read_timeout_retries_without_half_applying(
        self,
        monkeypatch: pytest.MonkeyPatch,
        timeout_error: BaseException,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bus_get_all_effects=[timeout_error, asyncio.CancelledError()],
        )
        beats: list[str] = []
        monkeypatch.setattr(
            main_mod,
            "write_heartbeat",
            lambda path, clock: beats.append(path),
        )
        settings = _hot_poll_settings(mesh=True, hot_poll_seconds=2.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with pytest.raises(asyncio.CancelledError):
            await main_mod._run_session(settings, None, None)

        assert harness.bus.get_all_calls == [True, True]
        assert harness.poll_snapshots == {"panel": [], "mesh": []}
        assert beats == []

    async def test_second_shared_read_timeout_rebuilds_without_half_applying(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        first = TimeoutError("first")
        second = TimeoutError("second")
        harness = _SessionHarness(
            monkeypatch,
            bus_get_all_effects=[first, second],
        )
        settings = _hot_poll_settings(mesh=True, hot_poll_seconds=2.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with pytest.raises(HotPollReadTimeout) as raised:
            await main_mod._run_session(settings, None, None)

        assert raised.value.__cause__ is second
        assert harness.bus.get_all_calls == [True, True]
        assert harness.poll_snapshots == {"panel": [], "mesh": []}


class TestWriteTimeoutRecovery:
    async def test_latched_write_timeout_rebuilds_session_on_next_tick(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(monkeypatch)
        harness.bus.write_timeout_latched = True

        with pytest.raises(main_mod.BusWriteStuckError):
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(), None, None),
                timeout=1,
            )

        assert harness.bus.write_timeout_checks == 1
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_session_without_write_timeout_never_trips_breaker(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={"panel": [asyncio.CancelledError()]},
        )

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(), None, None),
                timeout=1,
            )

        assert harness.bus.write_timeout_checks == 1


class TestMqttReaderFailureRecovery:
    async def test_latched_reader_failure_preempts_idle_bus_checks_on_next_tick(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(monkeypatch)
        harness.mqtt.reader_failure_latched = True
        harness.bus.write_timeout_latched = True
        settings = _hot_poll_settings(resync_seconds=3_600, hot_poll_seconds=2.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with pytest.raises(main_mod.MqttReaderDeadError):
            await main_mod._run_session(settings, None, None)

        assert harness.mqtt.reader_failure_checks == 1
        assert harness.bus.write_timeout_checks == 0
        assert harness.bus.get_all_calls == []
        assert clock.now < settings.resync_seconds
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_latched_reader_failure_uses_idle_tick_when_hot_poll_disabled(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(monkeypatch)
        harness.mqtt.reader_failure_latched = True
        settings = _hot_poll_settings(resync_seconds=3_600, hot_poll_seconds=0.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with pytest.raises(main_mod.MqttReaderDeadError):
            await main_mod._run_session(settings, None, None)

        assert clock.sleeps == [main_mod._IDLE_TICK_S]
        assert harness.mqtt.reader_failure_checks == 1
        assert harness.bus.get_all_calls == []

    async def test_unlatched_reader_does_not_interfere_with_cancellation_teardown(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(monkeypatch)
        settings = _hot_poll_settings(resync_seconds=3_600, hot_poll_seconds=2.0)
        clock = _SessionLoopClock(cancel_on_sleep=2)
        _install_session_loop_clock(monkeypatch, clock)

        with pytest.raises(asyncio.CancelledError):
            await main_mod._run_session(settings, None, None)

        assert harness.mqtt.reader_failure_checks == 1
        assert harness.bus.get_all_calls == [False]
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]


class TestTransportOverloadRecovery:
    async def test_latched_transport_overload_rebuilds_session_on_next_tick(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(monkeypatch)
        harness.mqtt.transport_overload_latched = True

        with pytest.raises(main_mod.MqttTransportOverloadError):
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(), None, None),
                timeout=1,
            )

        assert harness.mqtt.transport_overload_checks == 1
        # The detached reader task never surfaces this: only the session-loop
        # accessor check rebuilds, tearing down the shared adapters in order.
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_transport_overload_rebuild_side_effects_match_sibling_trigger(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """#90 'defined health/election behavior': an overload-triggered rebuild
        runs _run_session's single, trigger-agnostic ``finally`` teardown — the
        SAME availability/LWT (via mqtt.disconnect, which publishes the retained
        "offline") and bus/leader shutdown side effects as every other trigger in
        this loop. Proven by comparing the whole recorded lifecycle against the
        BusWriteStuckError sibling armed the same way: identical traces =>
        identical side effects. (The fake mqtt/leader do not model LWT-publish or
        leader step-down as distinct events — a pre-existing harness trait shared
        by ALL triggers, not specific to overload; the real LWT publish lives in
        AioMqttAdapter.disconnect and is covered in test_mqttio_lifecycle.)"""
        overload = _SessionHarness(monkeypatch)
        overload.mqtt.transport_overload_latched = True
        with pytest.raises(main_mod.MqttTransportOverloadError):
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(), None, None),
                timeout=1,
            )

        write_stuck = _SessionHarness(monkeypatch)
        write_stuck.bus.write_timeout_latched = True
        with pytest.raises(main_mod.BusWriteStuckError):
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(), None, None),
                timeout=1,
            )

        # Both faults trip on the first tick before any poll, then tear down via
        # the one shared finally — so the recorded lifecycles are identical.
        assert overload.events == write_stuck.events
        assert overload.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_session_without_transport_overload_never_trips_breaker(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={"panel": [asyncio.CancelledError()]},
        )

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(), None, None),
                timeout=1,
            )

        assert harness.mqtt.transport_overload_checks == 1


class _LatchProbeObserver:
    """Fake RPCObserver: reads answer at once, writes block until released."""

    def __init__(self) -> None:
        self.release = asyncio.Event()
        self.write_cancelled = False

    async def get_device(self, device_id: str) -> object:
        return SimpleNamespace(id=device_id, peripherals={})

    async def request_set_variables_in_peripheral(
        self,
        peripheral_id: str,
        values: dict[str, str],
        *,
        device_id: str,
    ) -> str:
        del peripheral_id, values, device_id
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            self.write_cancelled = True
            raise
        return "ok"

    async def shutdown(self) -> None:
        return


def _real_bus_session(
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[_SessionHarness, RpcBusAdapter, _LatchProbeObserver]:
    """Session harness whose bus is the REAL adapter over a fake observer, so
    the coordinator's latch check exercises the genuine write-timeout path."""
    harness = _SessionHarness(
        monkeypatch,
        bridge_poll_effects={"panel": [asyncio.CancelledError()]},
    )
    observer = _LatchProbeObserver()
    adapter = RpcBusAdapter()
    adapter._obs = observer
    adapter._own_device_id = "own-device"

    async def no_start() -> None:
        return

    monkeypatch.setattr(adapter, "start", no_start)

    def bus_factory(*, extra_device_ids: tuple[str, ...], **kwargs: object) -> RpcBusAdapter:
        del extra_device_ids, kwargs
        return adapter

    monkeypatch.setattr(main_mod, "RpcBusAdapter", bus_factory)
    return harness, adapter, observer


class TestWriteTimeoutLatchSource:
    """Issue #72: only the fixed hard cap latches; a single caller deadline
    (5 s) leaves the session running."""

    async def test_tick_after_single_write_deadline_does_not_rebuild(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(bus_mod, "_WRITE_DEADLINE_S", 0.005)
        harness, adapter, observer = _real_bus_session(monkeypatch)
        with pytest.raises(asyncio.TimeoutError):
            await adapter.set_variables("own-device", "gangbox_peripheral_0", [VarSet("on", "1")])

        with pytest.raises(asyncio.CancelledError):  # the poll effect, not the breaker
            await asyncio.wait_for(main_mod._run_session(_hot_poll_settings(), None, None), 1)

        assert "panel_poll" in harness.events
        assert observer.write_cancelled is True  # settled at session teardown only

    async def test_tick_after_hard_cap_rebuilds(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(bus_mod, "_WRITE_DEADLINE_S", 0.005)
        monkeypatch.setattr(bus_mod, "_WRITE_HARD_CAP_S", 0.02)
        harness, adapter, _observer = _real_bus_session(monkeypatch)
        with pytest.raises(asyncio.TimeoutError):
            await adapter.set_variables("own-device", "gangbox_peripheral_0", [VarSet("on", "1")])
        await asyncio.sleep(0.05)

        with pytest.raises(main_mod.BusWriteStuckError):
            await asyncio.wait_for(main_mod._run_session(_hot_poll_settings(), None, None), 1)

        assert "panel_poll" not in harness.events
        assert harness.events[-1] == "mqtt_disconnect"


async def test_virtual_slider_start_that_never_finishes_does_not_stop_polling(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """#391: the panel must not stay online in MQTT while nothing polls."""
    harness = _SessionHarness(
        monkeypatch, bridge_poll_effects={"panel": [asyncio.CancelledError()]}
    )
    monkeypatch.setattr(harness.bus, "own_device_id", "own-device", raising=False)
    monkeypatch.setattr(main_mod, "_SLIDER_START_TIMEOUT_S", 0.05)
    release = asyncio.Event()
    calls: list[str] = []

    class StuckController:
        def __init__(self, **_kwargs: object) -> None:
            pass

        async def start(self) -> None:
            calls.append("start")
            while not release.is_set():
                with contextlib.suppress(asyncio.CancelledError):
                    await release.wait()
            calls.append("hosted late")

        async def shutdown(self) -> None:
            calls.append("shutdown")

    monkeypatch.setattr(main_mod, "VirtualSliderController", StuckController)
    settings = _hot_poll_settings()
    sliders = [{"slider_id": "fan", "slider_index": 0}]
    object.__setattr__(settings, "virtual_sliders_json", json.dumps(sliders))
    try:
        with pytest.raises(asyncio.CancelledError):  # the poll effect ends the session
            await finishes(main_mod._run_session(settings, None, None))
        assert calls == ["start", "shutdown"]
    finally:
        release.set()
        await _settle(10)
    assert "panel_poll" in harness.events
    # A start that went on after the shutdown may have hosted another slider.
    assert calls == ["start", "shutdown", "hosted late", "shutdown"]
    assert "continuing without it" in caplog.text


class TestHotPollReadTimeoutPolicy:
    async def test_second_tick_inside_backoff_does_not_retry_or_rebuild(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        first = TimeoutError("first")
        second = TimeoutError("second")
        harness = _SessionHarness(
            monkeypatch,
            bus_get_all_effects=[first, second],
        )
        settings = _hot_poll_settings(hot_poll_seconds=2.0)
        clock = _SessionLoopClock(cancel_on_sleep=3)
        _install_session_loop_clock(monkeypatch, clock)

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.CancelledError):
                await main_mod._run_session(settings, None, None)

        assert harness.bus.get_all_calls == [False]
        assert harness.bus.get_all_effects == [second]
        assert clock.now == 6.0
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_timeout_after_backoff_rebuilds_session(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        first = TimeoutError("first")
        second = TimeoutError("second")
        harness = _SessionHarness(
            monkeypatch,
            bus_get_all_effects=[first, second],
        )
        settings = _hot_poll_settings(hot_poll_seconds=2.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with pytest.raises(HotPollReadTimeout) as raised:
            await main_mod._run_session(settings, None, None)

        assert raised.value.__cause__ is second
        assert harness.bus.get_all_calls == [False, False]
        assert clock.now == 32.0
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_command_is_handled_while_hot_poll_is_backed_off(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
    ) -> None:
        first = TimeoutError("first")
        second = TimeoutError("second")
        harness = _SessionHarness(
            monkeypatch,
            bus_get_all_effects=[None, first, second],
            real_bridge=True,
        )
        settings = _hot_poll_settings(hot_poll_seconds=2.0)
        object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))

        async def inject_on_second_tick(sleep_number: int) -> None:
            if sleep_number == 2:
                await harness.mqtt.inject_command(
                    "brilliant/office/gangbox_peripheral_0/set",
                    '{"state": "ON"}',
                )

        clock = _SessionLoopClock(cancel_on_sleep=3, on_sleep=inject_on_second_tick)
        _install_session_loop_clock(monkeypatch, clock)

        with pytest.raises(asyncio.CancelledError):
            await main_mod._run_session(settings, None, None)

        assert harness.bus.commands == [("device_001", "gangbox_peripheral_0", [VarSet("on", "1")])]
        assert harness.bus.get_all_calls == [True, False]
        assert harness.bus.get_all_effects == [second]

    async def test_stale_watchdog_runs_while_hot_poll_is_backed_off(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bus_get_all_effects=[TimeoutError("first"), None],
        )
        settings = _hot_poll_settings(hot_poll_seconds=2.0)
        object.__setattr__(settings, "bus_stale_seconds", 10.0)

        async def mark_stale_on_third_tick(sleep_number: int) -> None:
            if sleep_number == 3:
                harness.bus.last_push_age = 11.0

        clock = _SessionLoopClock(on_sleep=mark_stale_on_third_tick)
        _install_session_loop_clock(monkeypatch, clock)

        with pytest.raises(main_mod.BusStaleError):
            await main_mod._run_session(settings, None, None)

        assert harness.bus.get_all_calls == [False]
        assert clock.now == 6.0
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_first_timeout_gets_one_grace_and_skips_same_tick_resync(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        timeout = HotPollReadTimeout("private panel detail")
        harness = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={"panel": [timeout]},
        )
        settings = _hot_poll_settings(resync_seconds=0, hot_poll_seconds=2.0)
        clock = _SessionLoopClock(cancel_on_sleep=2)
        _install_session_loop_clock(monkeypatch, clock)

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.CancelledError):
                await main_mod._run_session(settings, None, None)

        assert harness.events.count("panel_poll") == 1
        assert harness.events.count("panel_reconcile") == 1
        assert (
            caplog.messages.count(
                "hot poll bus read timed out; backing off for 30s before retrying once"
            )
            == 1
        )
        assert "private panel detail" not in caplog.text

    async def test_second_consecutive_combined_cycle_timeout_rebuilds_session(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        first = HotPollReadTimeout("first")
        second = HotPollReadTimeout("second")
        harness = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={
                "panel": [None, None],
                "mesh": [first, second],
            },
        )
        settings = _hot_poll_settings(mesh=True, hot_poll_seconds=2.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with pytest.raises(HotPollReadTimeout) as raised:
            await main_mod._run_session(settings, None, None)

        assert raised.value is second
        poll_events = [event for event in harness.events if event.endswith("_poll")]
        assert poll_events == ["panel_poll", "mesh_poll", "panel_poll", "mesh_poll"]
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_full_combined_cycle_success_resets_timeout_grace(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={
                "panel": [None, None, None, asyncio.CancelledError()],
                "mesh": [
                    HotPollReadTimeout("first"),
                    None,
                    HotPollReadTimeout("after success"),
                ],
            },
        )
        settings = _hot_poll_settings(mesh=True, hot_poll_seconds=2.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.CancelledError):
                await main_mod._run_session(settings, None, None)

        poll_events = [event for event in harness.events if event.endswith("_poll")]
        assert poll_events == [
            "panel_poll",
            "mesh_poll",
            "panel_poll",
            "mesh_poll",
            "panel_poll",
            "mesh_poll",
            "panel_poll",
        ]
        assert (
            caplog.messages.count(
                "hot poll bus read timed out; backing off for 30s before retrying once"
            )
            == 2
        )

    async def test_non_timeout_poll_failure_rebuilds_immediately(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        failure = RuntimeError("bus session broke")
        harness = _SessionHarness(
            monkeypatch,
            bridge_poll_effects={"panel": [failure]},
        )

        with pytest.raises(RuntimeError) as raised:
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(), None, None),
                timeout=1,
            )

        assert raised.value is failure
        assert harness.events.count("panel_poll") == 1
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]


class TestResyncSubscribePolicy:
    """Issue #76: a periodic-resync SUBACK timeout gets one grace tick."""

    async def test_first_periodic_subscribe_failure_warns_and_retries_next_tick(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        error = CommandSubscribeError("subscribe failed for brilliant/office/p0/set")
        harness = _SessionHarness(
            monkeypatch,
            bridge_reconcile_effects={"panel": [None, error, None, asyncio.CancelledError()]},
        )

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(
                    main_mod._run_session(_hot_poll_settings(resync_seconds=0), None, None),
                    timeout=1,
                )

        assert harness.events.count("panel_reconcile") == 4
        warnings = [record for record in caplog.records if record.levelname == "WARNING"]
        assert len(warnings) == 1
        assert "brilliant/office/p0/set" in warnings[0].getMessage()
        assert "retrying" in warnings[0].getMessage()
        # The session outlived the failure: the only teardown is the final cancel.
        assert harness.events.count("mqtt_disconnect") == 1
        assert harness.events.index("mqtt_disconnect") > harness.events.index("panel_reconcile", 1)

    async def test_two_consecutive_periodic_failures_rebuild_session(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        first = CommandSubscribeError("first")
        second = CommandSubscribeError("second")
        harness = _SessionHarness(
            monkeypatch,
            bridge_reconcile_effects={"panel": [None, first, second]},
        )

        with pytest.raises(CommandSubscribeError) as raised:
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(resync_seconds=0), None, None),
                timeout=1,
            )

        assert raised.value is second
        assert harness.events.count("panel_reconcile") == 3
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_successful_resync_resets_the_strike(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bridge_reconcile_effects={
                "panel": [
                    None,
                    CommandSubscribeError("first"),
                    None,
                    CommandSubscribeError("after success"),
                    asyncio.CancelledError(),
                ]
            },
        )

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(
                    main_mod._run_session(_hot_poll_settings(resync_seconds=0), None, None),
                    timeout=1,
                )

        assert harness.events.count("panel_reconcile") == 5
        assert sum(1 for r in caplog.records if r.levelname == "WARNING") == 2

    async def test_mesh_resync_subscribe_failure_gets_the_same_grace(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bridge_reconcile_effects={
                "panel": [None, None, None, asyncio.CancelledError()],
                "mesh": [CommandSubscribeError("mesh topic"), None],
            },
        )

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(
                    main_mod._run_session(
                        _hot_poll_settings(mesh=True, resync_seconds=0), None, None
                    ),
                    timeout=1,
                )

        assert harness.events.count("mesh_reconcile") == 2
        assert sum(1 for r in caplog.records if r.levelname == "WARNING") == 1

    async def test_initial_reconcile_subscribe_failure_stays_fail_fast(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        error = CommandSubscribeError("initial")
        harness = _SessionHarness(monkeypatch, bridge_reconcile_effects={"panel": [error]})

        with pytest.raises(CommandSubscribeError) as raised:
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(resync_seconds=0), None, None),
                timeout=1,
            )

        assert raised.value is error
        assert harness.events.count("panel_reconcile") == 1
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_other_resync_failures_rebuild_immediately(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        failure = RuntimeError("bus session broke")
        harness = _SessionHarness(
            monkeypatch,
            bridge_reconcile_effects={"panel": [None, failure]},
        )

        with pytest.raises(RuntimeError) as raised:
            await asyncio.wait_for(
                main_mod._run_session(_hot_poll_settings(resync_seconds=0), None, None),
                timeout=1,
            )

        assert raised.value is failure
        assert harness.events.count("panel_reconcile") == 2
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]


class TestResyncReadTimeoutPolicy:
    async def test_due_resync_waits_for_active_hot_poll_backoff(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bus_get_all_effects=[TimeoutError("hot poll stalled"), None],
            bridge_reconcile_effects={"panel": [None, asyncio.CancelledError()]},
        )
        settings = _hot_poll_settings(resync_seconds=3, hot_poll_seconds=2.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.CancelledError):
                await main_mod._run_session(settings, None, None)

        assert clock.now == 32.0
        assert harness.bus.get_all_calls == [False, False]
        assert harness.events.count("panel_reconcile") == 2
        assert not any(message.startswith("resync ") for message in caplog.messages)

    @pytest.mark.parametrize(
        "timeout_error",
        [TimeoutError("builtin"), asyncio.TimeoutError()],
        ids=["builtin", "asyncio"],
    )
    async def test_first_periodic_read_timeout_retries_after_backoff(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        timeout_error: BaseException,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bridge_reconcile_effects={"panel": [None, timeout_error, asyncio.CancelledError()]},
        )
        settings = _hot_poll_settings(resync_seconds=1, hot_poll_seconds=2.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.CancelledError):
                await main_mod._run_session(settings, None, None)

        assert clock.now == 32.0
        assert harness.events.count("panel_reconcile") == 3
        assert (
            caplog.messages.count(
                "resync bus read timed out; backing off for 30s before retrying once"
            )
            == 1
        )

    async def test_second_periodic_read_timeout_after_backoff_rebuilds_session(
        self,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        first = TimeoutError("first")
        second = asyncio.TimeoutError()
        harness = _SessionHarness(
            monkeypatch,
            bridge_reconcile_effects={"panel": [None, first, second]},
        )
        settings = _hot_poll_settings(resync_seconds=1, hot_poll_seconds=2.0)
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.TimeoutError) as raised:
                await main_mod._run_session(settings, None, None)

        assert raised.value is second
        assert clock.now == 32.0
        assert harness.events.count("panel_reconcile") == 3
        assert (
            caplog.messages.count(
                "resync bus read timed out; backing off for 30s before retrying once"
            )
            == 1
        )

    @pytest.mark.parametrize(
        "timeout_error",
        [TimeoutError("builtin"), asyncio.TimeoutError()],
        ids=["builtin", "asyncio"],
    )
    async def test_real_bridge_read_timeout_warns_and_retries_after_backoff(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        timeout_error: BaseException,
    ) -> None:
        harness = _SessionHarness(
            monkeypatch,
            bus_get_all_effects=[None, timeout_error, None],
            real_bridge=True,
        )
        settings = _hot_poll_settings(resync_seconds=1, hot_poll_seconds=0.0)
        object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
        clock = _SessionLoopClock(cancel_on_sleep=3)
        _install_session_loop_clock(monkeypatch, clock)

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.CancelledError):
                await main_mod._run_session(settings, None, None)

        assert harness.bus.get_all_calls == [True, True, True]
        assert (
            caplog.messages.count(
                "resync bus read timed out; backing off for 30s before retrying once"
            )
            == 1
        )
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    async def test_two_consecutive_periodic_read_timeouts_rebuild_session(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        first = TimeoutError("first")
        second = asyncio.TimeoutError()
        harness = _SessionHarness(
            monkeypatch,
            bus_get_all_effects=[None, first, second],
            real_bridge=True,
        )
        settings = _hot_poll_settings(resync_seconds=1, hot_poll_seconds=0.0)
        object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
        clock = _SessionLoopClock()
        _install_session_loop_clock(monkeypatch, clock)

        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            with pytest.raises(asyncio.TimeoutError) as raised:
                await main_mod._run_session(settings, None, None)

        assert raised.value is second
        assert harness.bus.get_all_calls == [True, True, True]
        assert (
            caplog.messages.count(
                "resync bus read timed out; backing off for 30s before retrying once"
            )
            == 1
        )
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]


class _OfflineOnDisconnectMqtt(_SessionMqtt):
    """_SessionMqtt that mirrors the adapter's clean-disconnect retained offline."""

    def __init__(self, events: list[str]) -> None:
        super().__init__(events)
        self.retried = asyncio.Event()

    async def disconnect(self) -> None:
        await super().disconnect()
        self.published.append(("brilliant/office/availability", "offline", True, 0))

    async def subscribe(self, topic: str) -> None:
        await super().subscribe(topic)
        if len(self.subscriptions) == 2:
            self.retried.set()


class _GrowingSessionBus(_SessionBus):
    """A second commandable device appears after the initial reconcile."""

    def _get_all_snapshot(self) -> list[BrilliantDevice]:
        devices = super()._get_all_snapshot()
        if len(self.get_all_calls) == 1:
            return [_panel_dimmer()]
        return [
            _panel_dimmer(),
            BrilliantDevice(
                device_id="device_001",
                peripheral_id="gangbox_peripheral_1",
                name="Fan",
                kind=DeviceKind.SWITCH,
                variables={"on": Variable("on", "0")},
            ),
        ] + [d for d in devices if d.device_id == "ble_mesh"]


class TestResyncSubscribeEndToEnd:
    async def test_real_bridge_survives_one_suback_timeout_during_periodic_resync(
        self,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        harness = _SessionHarness(monkeypatch, real_bridge=True)
        harness.bus = _GrowingSessionBus(harness.events)
        harness.mqtt = mqtt = _OfflineOnDisconnectMqtt(harness.events)
        # Initial reconcile subscribes the dimmer; the periodic resync finds the
        # new switch and its SUBSCRIBE gets no SUBACK once.
        mqtt.subscribe_effects = [
            None,
            CommandSubscribeError(
                "subscribe failed for brilliant/office/gangbox_peripheral_1/set: "
                "Operation timed out"
            ),
        ]
        settings = _hot_poll_settings(resync_seconds=0)
        object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))

        session = asyncio.create_task(main_mod._run_session(settings, None, None))
        retried = asyncio.create_task(mqtt.retried.wait())
        with caplog.at_level("WARNING", logger="brilliant_mqtt.__main__"):
            done, _pending = await asyncio.wait(
                {session, retried}, timeout=1, return_when=asyncio.FIRST_COMPLETED
            )
        try:
            assert retried in done
            assert not session.done()
            assert "mqtt_disconnect" not in harness.events
            assert all(payload != "offline" for _t, payload, _r, _q in mqtt.published)
            assert mqtt.subscriptions == [
                "brilliant/office/gangbox_peripheral_0/set",
                "brilliant/office/gangbox_peripheral_1/set",
            ]
            warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
            assert len(warnings) == 1
            assert "brilliant/office/gangbox_peripheral_1/set" in warnings[0]
        finally:
            retried.cancel()
            session.cancel()
            with pytest.raises((asyncio.CancelledError, CommandSubscribeError)):
                await session


class TestSceneBridgeSessionWiring:
    async def test_enabled_bridge_uses_shared_adapters_and_ordered_lifecycle(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        harness = _SessionHarness(monkeypatch)
        watermark_file = tmp_path / "scene-state.json"
        settings = _scene_settings(True, str(watermark_file))

        await _cancel_ready_session(harness, settings)

        assert len(harness.scene_instances) == 1
        assert harness.scene_bus is harness.bus
        assert harness.scene_mqtt is harness.mqtt
        assert harness.scene_panel == "office"
        assert harness.scene_watermark_path == watermark_file
        assert isinstance(harness.scene_watermark_path, Path)
        assert harness.scene_clock_ms is not None
        assert isinstance(harness.scene_clock_ms(), int)
        # The scene bridge is wired with the panel scope predicate (issue #98):
        # it must reject the mesh device and accept a non-mesh id, so dropping
        # the want_device=_is_panel_device wiring would fail here.
        assert harness.scene_want_device is not None
        assert harness.scene_want_device("ble_mesh") is False
        assert harness.scene_want_device("device_001") is True
        # #113: poison-frame attribution reads this session's MQTT signals.
        assert harness.scene_session_signals is harness.mqtt

        order = harness.events.index
        assert order("panel_bridge_construct") < order("mqtt_connect")
        assert order("scene_bridge_construct") < order("mqtt_connect")
        assert order("mqtt_connect") < order("bus_start")
        assert order("bus_start") < order("scene_bridge_start")
        assert harness.events[-3:] == [
            "scene_bridge_shutdown",
            "bus_shutdown",
            "mqtt_disconnect",
        ]

    async def test_disabled_session_never_constructs_or_starts_scene_bridge(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        harness = _SessionHarness(monkeypatch)
        settings = _scene_settings(False, str(tmp_path / "unused.json"))

        await _cancel_ready_session(harness, settings)

        assert harness.scene_instances == []
        assert not any(event.startswith("scene_bridge_") for event in harness.events)
        assert scene_command_topic("office") not in harness.mqtt.subscriptions
        assert mode_command_topic("office") not in harness.mqtt.subscriptions

    async def test_scene_startup_failure_unwinds_shared_session_in_order(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        start_error = RuntimeError("scene startup failed")
        harness = _SessionHarness(monkeypatch, scene_start_error=start_error)
        settings = _scene_settings(True, str(tmp_path / "scene-state.json"))

        with pytest.raises(RuntimeError, match="scene startup failed") as raised:
            await asyncio.wait_for(main_mod._run_session(settings, None, None), timeout=1)

        assert raised.value is start_error
        assert harness.events[-3:] == [
            "scene_bridge_shutdown",
            "bus_shutdown",
            "mqtt_disconnect",
        ]

    async def test_scene_shutdown_failure_does_not_skip_shared_adapter_cleanup(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        harness = _SessionHarness(
            monkeypatch, scene_shutdown_error=RuntimeError("scene shutdown failed")
        )
        settings = _scene_settings(True, str(tmp_path / "scene-state.json"))

        await _cancel_ready_session(harness, settings)

        assert harness.events[-3:] == [
            "scene_bridge_shutdown",
            "bus_shutdown",
            "mqtt_disconnect",
        ]


class TestRetainedLedgerDegradedDiagnostic:
    async def test_load_failure_publishes_retained_diagnostic_then_preserves_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ledger_error = RetainedLedgerError("invalid retained ledger")

        class FailingLedger:
            def __init__(self, panel_slug: str, path: Path) -> None:
                del self, panel_slug, path

            async def async_load(self) -> None:
                raise ledger_error

        monkeypatch.setattr(main_mod, "RetainedTopicLedger", FailingLedger)
        harness = _SessionHarness(monkeypatch)

        with pytest.raises(RetainedLedgerError) as raised:
            await main_mod._run_session(_settings(), None, None)

        assert raised.value is ledger_error
        assert harness.mqtt.published == [
            (
                "brilliant/office/bridge",
                json.dumps(
                    {
                        "agent_version": __version__,
                        "degraded": "retained_ledger",
                    },
                    sort_keys=True,
                ),
                True,
                1,
            )
        ]
        assert harness.events == [
            "mqtt_construct",
            "bus_construct",
            "mqtt_connect",
            "mqtt_publish",
            "bus_shutdown",
            "mqtt_disconnect",
        ]

    async def test_runtime_failure_uses_existing_connection_for_diagnostic(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        ledger_error = RetainedLedgerError("could not persist retained ledger")
        harness = _SessionHarness(
            monkeypatch,
            bridge_reconcile_error=ledger_error,
        )
        with pytest.raises(RetainedLedgerError) as raised:
            await main_mod._run_session(_settings(), None, None)

        assert raised.value is ledger_error
        assert harness.events.count("mqtt_connect") == 1
        assert harness.mqtt.published[0][0] == "brilliant/office/bridge"
        assert harness.mqtt.published[0][2:] == (True, 1)
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]

    @pytest.mark.parametrize("failure_point", ["connect", "publish"])
    async def test_diagnostic_failure_does_not_replace_ledger_error(
        self, monkeypatch: pytest.MonkeyPatch, failure_point: str
    ) -> None:
        ledger_error = RetainedLedgerError("invalid retained ledger")

        class FailingLedger:
            def __init__(self, panel_slug: str, path: Path) -> None:
                del self, panel_slug, path

            async def async_load(self) -> None:
                raise ledger_error

        monkeypatch.setattr(main_mod, "RetainedTopicLedger", FailingLedger)
        harness = _SessionHarness(monkeypatch)
        failure = RuntimeError(f"diagnostic {failure_point} failed")
        setattr(harness.mqtt, f"{failure_point}_error", failure)

        with pytest.raises(RetainedLedgerError) as raised:
            await main_mod._run_session(_settings(), None, None)

        assert raised.value is ledger_error
        assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]


def _second_panel_dimmer(on: str) -> BrilliantDevice:
    return replace(
        _panel_dimmer(),
        peripheral_id="gangbox_peripheral_1",
        variables={"on": Variable("on", on)},
    )


class _LedgerClock:
    """Fake monotonic clock for the retained ledger's persistence deadline.

    Patches only the ledger module's ``asyncio`` reference, as
    ``_install_session_loop_clock`` does for the session loop: ``loop.time()``
    reads this clock and a timed ``asyncio.wait`` returns when the clock
    passes its timeout. Everything else is the real asyncio.
    """

    def __init__(self) -> None:
        self.now = 0.0
        self._timers: list[tuple[float, asyncio.Future[None]]] = []

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        clock = self

        class Loop:
            def __init__(self, real: asyncio.AbstractEventLoop) -> None:
                self._real = real

            def time(self) -> float:
                return clock.now

            def __getattr__(self, name: str) -> Any:
                return getattr(self._real, name)

        async def wait(futures: set[asyncio.Future[None]], timeout: float | None = None) -> object:
            if timeout is None:
                return await asyncio.wait(futures)
            timer: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            entry = (clock.now + timeout, timer)
            clock._timers.append(entry)
            try:
                return await asyncio.wait({*futures, timer}, return_when=asyncio.FIRST_COMPLETED)
            finally:
                timer.cancel()
                if entry in clock._timers:
                    clock._timers.remove(entry)

        class Asyncio:
            def __getattr__(self, name: str) -> Any:
                return getattr(asyncio, name)

            def get_running_loop(self) -> Loop:
                return Loop(asyncio.get_running_loop())

        proxy = Asyncio()
        object.__setattr__(proxy, "wait", wait)
        monkeypatch.setattr(retained_topics_mod, "asyncio", proxy)

    def advance(self, seconds: float) -> None:
        self.now += seconds
        for until, timer in list(self._timers):
            if until <= self.now and not timer.done():
                timer.set_result(None)


async def test_stalled_ledger_claim_does_not_block_owned_off_or_teardown(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """#176: hold persistence while adding a load, queue OFF, begin shutdown.

    The ledger runs on a fake clock: its persistence deadline passes only when
    the test advances that clock, so ordering, not elapsed time under load,
    decides every assertion.
    """
    existing_state = "brilliant/office/gangbox_peripheral_0/state"
    added_state = "brilliant/office/gangbox_peripheral_1/state"
    ready = asyncio.Event()

    class ReadyMqtt(FakeMqtt):
        def __init__(self) -> None:
            super().__init__()
            self.events: list[str] = []

        async def subscribe(self, topic: str) -> None:
            await super().subscribe(topic)
            if topic == "brilliant/office/gangbox_peripheral_0/set":
                ready.set()

        async def publish(
            self, topic: str, payload: str, retain: bool = False, qos: int = 0
        ) -> None:
            await super().publish(topic, payload, retain, qos)
            if topic == existing_state:
                self.events.append(f"state:{json.loads(payload)['state']}")

        async def disconnect(self) -> None:
            await super().disconnect()
            self.events.append("disconnect")

    existing_on = replace(_panel_dimmer(), variables={"on": Variable("on", "1")})
    bus = FakeBus([existing_on])
    mqtt = ReadyMqtt()
    monkeypatch.setattr(main_mod, "RpcBusAdapter", lambda **_kwargs: bus)
    monkeypatch.setattr(main_mod, "AioMqttAdapter", lambda *_args, **_kwargs: mqtt)

    def make_bridge(*args: Any, **kwargs: Any) -> Bridge:
        return Bridge(*args, **kwargs, sleep=FakeSleeper(), wall_clock=FakeClock())

    monkeypatch.setattr(main_mod, "Bridge", make_bridge)
    clock = _LedgerClock()
    clock.install(monkeypatch)
    writes = HeldWrites(monkeypatch, hold=lambda payload: added_state in payload)
    settings = _settings()
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
    session = asyncio.create_task(main_mod._run_session(settings, None, None))
    added: asyncio.Task[None] | None = None
    try:
        await asyncio.wait_for(ready.wait(), 2)
        assert json.loads(mqtt.published[-1][1])["state"] == "ON"
        mqtt.published.clear()
        mqtt.events.clear()

        added = asyncio.create_task(bus.emit(_second_panel_dimmer("1")))
        await asyncio.wait_for(writes.started.wait(), 2)
        off = replace(_panel_dimmer(), variables={"on": Variable("on", "0")})
        await asyncio.wait_for(bus.emit(off), 30)
        # The OFF is not held by the stalled claim of the other load.
        assert not added.done()
        assert mqtt.events == ["state:OFF"]

        # Shutdown begins; the claim defers cancellation until its deadline.
        session.cancel()
        for _ in range(5):
            await asyncio.sleep(0)
        assert not added.done()
        assert not session.done()
        clock.advance(retained_topics_mod.PERSIST_DEADLINE_S)
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(session, 30)

        # Teardown completed with the write still held in its thread.
        assert not writes.release.is_set()
        assert mqtt.events == ["state:OFF", "disconnect"]
        states = [
            json.loads(payload)["state"]
            for topic, payload, _retain in mqtt.published
            if topic == existing_state
        ]
        assert states == ["OFF"]
        assert all(topic != added_state for topic, _payload, _retain in mqtt.published)
    finally:
        await writes.drain()
        session.cancel()
        await asyncio.gather(session, return_exceptions=True)
        if added is not None:
            await asyncio.gather(added, return_exceptions=True)


async def test_wired_publish_ledger_failure_fails_closed_on_next_tick(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """#177: the detached wired publisher cannot hide a ledger failure."""
    harness = _SessionHarness(monkeypatch, real_bridge=True)
    settings = _hot_poll_settings(hot_poll_seconds=2.0)
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
    added_state = "brilliant/office/gangbox_peripheral_1/state"
    failed_writes: list[str] = []
    real_write = retained_topics_mod._write_payload

    def read_only_for_new_load(path: Path, payload: str) -> None:
        if added_state in payload:
            failed_writes.append(payload)
            raise PermissionError("read-only ledger directory")
        real_write(path, payload)

    async def add_load_after_reconcile(sleep_number: int) -> None:
        if sleep_number == 1:
            monkeypatch.setattr(retained_topics_mod, "_write_payload", read_only_for_new_load)
            harness.bus.snapshot = [*harness.bus.snapshot, _second_panel_dimmer("1")]

    clock = _SessionLoopClock(cancel_on_sleep=4, on_sleep=add_load_after_reconcile)
    _install_session_loop_clock(monkeypatch, clock)

    with pytest.raises(RetainedLedgerError, match="persist"):
        await main_mod._run_session(settings, None, None)

    assert len(failed_writes) == 1
    assert len(clock.sleeps) == 2
    assert harness.mqtt.published[-1][0] == "brilliant/office/bridge"
    assert json.loads(harness.mqtt.published[-1][1])["degraded"] == "retained_ledger"
    assert all(topic != added_state for topic, *_rest in harness.mqtt.published)
    assert harness.events[-2:] == ["bus_shutdown", "mqtt_disconnect"]


async def test_latched_ledger_failure_outranks_other_faults_in_the_same_tick(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """F176-C-5: a reader death in the same tick cannot discard the ledger fault."""
    harness = _SessionHarness(monkeypatch, real_bridge=True)
    settings = _hot_poll_settings(hot_poll_seconds=2.0)
    object.__setattr__(settings, "retained_topics_file", str(tmp_path / "owned.json"))
    ledgers: list[retained_topics_mod.RetainedTopicLedger] = []
    real_ledger = retained_topics_mod.RetainedTopicLedger

    def track_ledger(panel_slug: str, path: Path) -> retained_topics_mod.RetainedTopicLedger:
        ledger = real_ledger(panel_slug, path)
        ledgers.append(ledger)
        return ledger

    monkeypatch.setattr(main_mod, "RetainedTopicLedger", track_ledger)
    ledger_error = RetainedLedgerError("could not persist retained ledger")

    async def fail_both_after_reconcile(sleep_number: int) -> None:
        if sleep_number == 1:
            ledgers[0]._failure = ledger_error
            harness.mqtt.reader_failure_latched = True

    clock = _SessionLoopClock(cancel_on_sleep=3, on_sleep=fail_both_after_reconcile)
    _install_session_loop_clock(monkeypatch, clock)

    with pytest.raises(RetainedLedgerError) as raised:
        await main_mod._run_session(settings, None, None)

    assert raised.value is ledger_error
    assert json.loads(harness.mqtt.published[-1][1])["degraded"] == "retained_ledger"
