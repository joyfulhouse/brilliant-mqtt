"""Bridge orchestrator for the Brilliant MQTT bridge.

Consumes BusClient and MqttClient Protocols; never imports real adapter
implementations. Runs entirely on stdlib + project modules so the full
test suite executes off-panel.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace

from brilliant_mqtt import __version__, screen_handoff
from brilliant_mqtt.commands import VarSet, translate_aux, translate_command
from brilliant_mqtt.desired_state import RECONCILED_VARS, DesiredState
from brilliant_mqtt.diagnostics import ResponseDiagnostics
from brilliant_mqtt.discovery import (
    aux_command_topic,
    availability_topic,
    command_topic,
    config_payload,
    config_topic,
    meta_topic,
    state_topic,
)
from brilliant_mqtt.mapping import (
    AUX_SPECS,
    SCREEN_VARS,
    EntityDescriptor,
    _discovery_object_id,
    entities_for,
    has_calibrated_motion_thresholds,
    payload_fields,
    screen_variable,
)
from brilliant_mqtt.mesh_pending import MeshPending, PendingMeshWrite
from brilliant_mqtt.model import (
    MESH_CAPACITY,
    BrilliantDevice,
    CaptureProvenance,
    DeviceKind,
    MeshInventory,
    Variable,
)
from brilliant_mqtt.motion_derive import MotionDeriver
from brilliant_mqtt.protocols import BusClient, CommandSubscribeError, MqttClient
from brilliant_mqtt.retained_topics import RetainedTopicLedger
from brilliant_mqtt.slider_config import SWITCH_CONFIGURATION_TYPE, decode_slider_config_target
from brilliant_mqtt.wired_feedback import (
    Begin,
    Capture,
    Event,
    Expire,
    Issue,
    Outcome,
    PublishAccepted,
    PublishFailed,
    Record,
    Shutdown,
    SourceGeneration,
    timer_deadline,
)
from brilliant_mqtt.wired_feedback import (
    reduce as reduce_wired,
)
from brilliant_mqtt.wired_feedback import (
    render as render_wired,
)
from brilliant_mqtt.write_admission import (
    AdmissionTicket,
    Superseded,
    TicketAdoptionError,
    WriteCancelled,
    WriteClass,
    WriteResult,
    command_admission,
)

logger = logging.getLogger(__name__)

# Reserved pseudo-panel slug — the mesh bridge instance publishes no meta topic
# (there is no single host behind it; see discovery.config_payload's mesh branch).
_MESH_PANEL = "mesh"

# The virtual bus device carrying every BLE-mesh load. Primary commands routed
# here get observation-confirmed writes instead of the optimistic echo (issues
# #46/#47): the BLE layer can silently drop an RPC-accepted write, and the
# notification-fed mirror carries the accepted value until the backend
# reconciles (75.2s observed maximum), so neither the ack nor an early read-back
# can attest the outcome.
_MESH_DEVICE_ID = "ble_mesh"


def _on_capability(device: BrilliantDevice, *, external: bool = False) -> str:
    """Describe the native flag and binary value without publishing the value."""
    on = device.variables.get("on")
    if on is None:
        return "invalid" if "on" in device.capture_unknown else "missing"
    if not on.externally_settable:
        return "read_only"
    return "writable" if external and on.value in ("0", "1") else "invalid"


# Fixed host vocabularies for the redacted #307 slider-target diagnostic. The
# whole-home graph names partner and Brilliant virtual devices with these
# well-known IDs (poc-findings §5); physical Controls use 32-hex IDs.
_THIRD_PARTY_DEVICE_IDS = frozenset(
    {
        "bluesound",
        "ecobee",
        "hue_bridge",
        "hunter_douglas",
        "lifx",
        "nest",
        "ring_virtual_device",
        "schlage",
        "smartthings",
        "somfy",
        "sonos",
        "tplink",
        "wemo",
    }
)
_BRILLIANT_VIRTUAL_DEVICE_IDS = frozenset(
    {"brilliant_virtual_device", "configuration_virtual_device"}
)
_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")


def _external_host(device_id: str, read_device_ids: frozenset[str]) -> str:
    """Classify where an external slider target lives without publishing its ID."""
    if device_id in read_device_ids:
        return "this_panel"
    if device_id in _THIRD_PARTY_DEVICE_IDS:
        return "third_party"
    if device_id in _BRILLIANT_VIRTUAL_DEVICE_IDS:
        return "brilliant_virtual"
    if len(device_id) == 32 and set(device_id) <= _HEX_DIGITS:
        return "other_control"
    return "other"


@dataclass
class _CommandSupersession:
    """Keep the original decoder and binding epoch for the ticket's lifetime."""

    generation: int
    supersede: Callable[[str], bool]
    enabled: bool = True

    def __call__(self, payload: str) -> bool:
        return self.enabled and self.supersede(payload)


@dataclass
class _TicketCarrier:
    """The admission ticket that actually carried a write (#225).

    The #149 re-issue path abandons a reused ticket and sends the newest value
    on a fresh one; only the carrier's ticket may report the late outcome.
    """

    ticket: AdmissionTicket | None = None


@dataclass
class _MeshReservation:
    """A new binding can have delivery and route work in different callers."""

    needs_commands: bool = False
    delivered_generation: int | None = None


@dataclass
class _WiredSlot:
    """One reducer record, deadline and serialized publisher for a wired load."""

    record: Record
    timer: asyncio.Task[None] | None = None
    timer_at: float | None = None
    publisher: asyncio.Task[None] | None = None
    dirty: bool = False
    force: bool = False


@dataclass
class WriteThrottle:
    """Shared last-write timestamp so the reconciler's global write-spacing
    bounds the rate on the shared bus across all Bridge instances."""

    last_ts: float | None = None


class HotPollReadTimeout(RuntimeError):
    """A hot-poll snapshot read missed its panel RPC deadline."""


def _encode_fields(fields: dict[str, object]) -> str:
    """Serialise projected state fields — THE wire encoding for state payloads."""
    return json.dumps(fields, sort_keys=True)


def _state_payload(device: BrilliantDevice) -> str:
    """Build a sorted-keys JSON state payload for *device*.

    Delegates field selection entirely to :func:`payload_fields` (the single
    source of truth shared with discovery) and serialises the result. Returns
    ``"{}"`` for kinds that contribute no fields.
    """
    return _encode_fields(payload_fields(device))


def _sw_version_from(devices: list[BrilliantDevice]) -> str | None:
    """Return the panel firmware string from the HARDWARE peripheral, if present.

    The HARDWARE peripheral carries ``current_release_tag`` (e.g. "v26.05.20.2");
    it is surfaced as ``sw_version`` on every entity's HA device block. None when
    no HARDWARE device (or no tag) is in *devices*.
    """
    for device in devices:
        if device.kind is DeviceKind.HARDWARE:
            tag = device.variables.get("current_release_tag")
            if tag is not None and tag.value:
                return tag.value
    return None


class Bridge:
    """Orchestrates the Brilliant bus ↔ MQTT bridge lifecycle.

    Responsibilities:
    - reconcile(): publish HA discovery configs + initial state on startup.
    - withdraw(): step down as publisher — drop command subscriptions and
      cached publish state (mesh leadership loss).
    - _on_change(): update MQTT state when the bus reports a change.
    - _on_command(): translate inbound MQTT commands to bus variable writes.
    """

    def __init__(
        self,
        bus: BusClient,
        mqtt: MqttClient,
        panel: str,
        *,
        include: Callable[[str], bool] | None = None,
        desired: DesiredState | None = None,
        deriver: MotionDeriver | None = None,
        heartbeat: Callable[[], None] | None = None,
        reconcile_min_interval_s: float = 60.0,
        reconcile_max_writes_per_tick: int = 4,
        reconcile_min_write_spacing_s: float = 0.5,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] | None = None,
        write_throttle: WriteThrottle | None = None,
        owned_topics: RetainedTopicLedger | None = None,
        deployment_id: str | None = None,
        diagnostics: ResponseDiagnostics | None = None,
        motion_native_passthrough: bool = False,
        motion_default_high_threshold: int | None = None,
        motion_default_low_threshold: int | None = None,
        screen_hooks: screen_handoff.ScreenHooks | None = None,
    ) -> None:
        self._bus = bus
        self._mqtt = mqtt
        self._panel = panel
        self._deployment_id = deployment_id
        self._diagnostics = diagnostics
        self._motion_native_passthrough = motion_native_passthrough
        self._motion_default_high_threshold = motion_default_high_threshold
        self._motion_default_low_threshold = motion_default_low_threshold
        # Scope filter keyed by bus DEVICE ID; None means everything (the
        # single-bridge default). The mesh milestone runs TWO Bridge instances
        # on the SAME bus in one process — the panel bridge excludes "ble_mesh",
        # the mesh bridge selects only it — and the bus fan-out delivers every
        # device to both, so each bridge must drop out-of-scope devices before
        # computing entities or storing snapshots. This SAME predicate is handed
        # to the bus as ``want_device`` (issue #98) so an out-of-scope push is
        # skipped before normalization; one source of truth means the pre-filter
        # can never be narrower than this downstream check and drop real state.
        self._include = include
        # Desired-state reconciliation (None => disabled; behaves as before).
        self._desired = desired
        # Score-derived motion (None => firmware movement_detected passes
        # through as before). Applied at the top of every snapshot path so
        # the stored snapshot, payload_fields, and the diff cache all see
        # the derived value.
        self._deriver = deriver
        # Bus-liveness heartbeat (None => no-op): offered after successful
        # bridge-owned reads; shared-read callers own the single offer.
        self._heartbeat = heartbeat
        self._reconcile_min_interval_s = reconcile_min_interval_s
        self._reconcile_max_writes_per_tick = reconcile_max_writes_per_tick
        self._reconcile_min_write_spacing_s = reconcile_min_write_spacing_s
        self._clock = clock
        self._wall_clock = wall_clock
        # Test seam only (like clock): the mesh confirm deadline sleeps here.
        self._sleep: Callable[[float], Awaitable[None]] = asyncio.sleep if sleep is None else sleep
        self._owned_topics = owned_topics
        # (peripheral_id, var) -> monotonic time of last re-assert attempt.
        self._last_reassert: dict[tuple[str, str], float] = {}
        # Failed writes double their per-variable retry delay up to five minutes.
        self._reassert_retry_interval_s: dict[tuple[str, str], float] = {}
        # (peripheral_id, var) pairs already reported as not exposed by their
        # snapshot — a peripheral that stops advertising a desired var exits
        # reconciliation silently otherwise (log once, not every tick).
        self._missing_var_logged: set[tuple[str, str]] = set()
        # Shared write-spacing holder; if none is supplied each Bridge instance
        # gets its own (existing tests and single-bridge deployments are unaffected).
        # Pass the SAME WriteThrottle to both Bridge instances in a two-bridge
        # process so the global min-write-spacing is enforced across the shared bus.
        self._throttle = write_throttle if write_throttle is not None else WriteThrottle()

        # peripheral_id → most recent BrilliantDevice snapshot.
        self._devices: dict[str, BrilliantDevice] = {}
        # (host category, exact-target capability or None) per monitor pairing.
        self._mesh_external_targets: dict[
            tuple[str, tuple[str, str]], tuple[str, dict[str, object] | None]
        ] = {}
        # Camera permission must not inherit discovery's intentionally unpruned cache.
        self._privacy_off = False
        self._privacy_source_generation = getattr(bus, "capture_generation", 0)
        self._privacy_sequence = -1
        self._privacy_invalid_through = -1
        # command topic → (peripheral_id, descriptor). descriptor is None for the
        # PRIMARY JSON light/switch topic; an EntityDescriptor for each aux topic.
        self._by_cmd_topic: dict[str, tuple[str, EntityDescriptor | None]] = {}
        # Admission ownership uses fresh serial values across rebinding, so
        # dropped bindings need no historical entry to reject an old hook.
        self._command_generation: dict[str, int] = {}
        # Command topics this session has already SUBSCRIBEd (#76): the periodic
        # resync must not re-issue them. Bridge lifetime == MQTT session, and
        # withdraw() clears it, so a rebuilt session re-subscribes everything.
        self._subscribed: set[str] = set()
        # peripheral_id → last published state payload. Lets the hot poll (and
        # pushes/echoes) skip MQTT publishes when nothing actually changed.
        self._last_state_payload: dict[str, str] = {}
        # peripheral_id → projected state fields. The hot poll compares this
        # before JSON serialization; the payload cache preserves wire-level
        # publish decisions for any projections with equivalent JSON.
        self._last_state_fields: dict[str, dict[str, object]] = {}
        # Mesh primaries only (issues #46/#47/#225): pending writes, confirm
        # timers, write generations and feedback records. The clocks and the
        # sleeper are passed as lambdas so a reassigned seam still applies.
        self._mesh = MeshPending(
            clock=lambda: self._clock(),
            wall_clock=lambda: self._wall_clock(),
            sleep=lambda seconds: self._sleep(seconds),
            republish=lambda peripheral_id, force: self._republish_snapshot(
                peripheral_id, force=force
            ),
            echo=lambda peripheral_id, sets: self._echo_state(peripheral_id, sets),
            before_feedback_change=self._revoke_mesh_publications,
            source_generation=lambda: getattr(self._bus, "capture_generation", None),
        )
        # None denotes mesh-wide work and cannot collide with a peripheral ID.
        self._mesh_feedback_tasks: dict[asyncio.Task[None], str | None] = {}
        self._mesh_shutdown = False
        self._mesh_acquire_pending = False
        self._wired: dict[str, _WiredSlot] = {}
        self._wired_source_generation = getattr(bus, "capture_generation", 0)
        self._wired_feedback_enabled = True
        self._wired_lifecycle = 0
        self._generation_serial = 0
        self._mesh_disabled = True
        self._mesh_read: MeshInventory | None = None
        self._mesh_empty_ok = False
        # Current bindings reserved by a read still awaiting consumer delivery.
        self._mesh_pending_bindings: dict[str, _MeshReservation] = {}
        # One successful primary cleanup per continuously monitored mesh member.
        self._mesh_primary_cleared: set[str] = set()
        self._mesh_primary_topics: dict[str, str] = {}
        self._mesh_invalid_through = -1
        self._mesh_inventory_source = bus.capture_generation
        self._mesh_availability: str | None = None
        self._mesh_decision = "offline"
        # Finished reads since the last one that gave a usable mesh view (#390).
        self._mesh_failed_reads = 0
        self._mesh_revision = self._next_generation()

        self.screen: screen_handoff.ScreenHandoff | None = None
        if screen_hooks is not None:
            if panel == _MESH_PANEL:
                raise ValueError("screen handoff is panel-local")
            self.screen = screen_handoff.ScreenHandoff(
                screen_hooks,
                panel,
                bus,
                mqtt,
                self._devices,
                owned_topics,
                wall_clock,
                self._echo_state,
            )

        bus.on_change(self._on_change, want_device=self._include)
        bus.on_mesh_inventory(
            self._on_mesh_inventory,
            tracked_ids=self._tracked_mesh_ids,
            want_device=lambda device_id: self._include is None or self._include(device_id),
            can_write=self._mesh_can_write,
        )
        mqtt.on_command(self._on_command)

    def _next_generation(self) -> int:
        # Globally unique within this Bridge, so retired PID entries can be
        # reclaimed without an ABA match against a still-running old command.
        self._generation_serial += 1
        return self._generation_serial

    def _tracked_mesh_ids(self) -> frozenset[str]:
        return frozenset(
            pid for pid, device in self._devices.items() if device.device_id == _MESH_DEVICE_ID
        )

    def _retiring_mesh_ids(self) -> frozenset[str]:
        return frozenset(
            pid
            for task, pid in self._mesh_feedback_tasks.items()
            if pid is not None and task.get_name().startswith("brilliant-mqtt-mesh-retire-")
        )

    def _mesh_can_write(self, peripheral_id: str) -> bool:
        # Native infrastructure writers share capacity, not HA entity ownership.
        return (
            not self._mesh_disabled
            and (
                self._mesh_read is None
                or (self._mesh_empty_ok and peripheral_id in self._command_generation)
            )
            and peripheral_id not in self._mesh_pending_bindings
            and self._mesh_inventory_source == self._bus.capture_generation
            and self._mesh_availability == "online"
            and self._mesh_decision == "online"
            and self._mesh_scope_active()
        )

    def mesh_native_ready(self) -> bool:
        """Whether settled mesh proof and current local ONLINE acceptance permit starts."""
        return self._mesh_can_write("")

    def mesh_failed_reads(self) -> int | None:
        """Mesh reads in a row without a usable view; 0 while the mesh is usable.

        None means no verdict: offline, but no read has failed. A mesh that was
        read well and only waits for the broker is such a case.
        """
        return 0 if self._mesh_decision == "online" else self._mesh_failed_reads or None

    def _mesh_task(self, name: str) -> asyncio.Task[None] | None:
        return next(
            (
                task
                for task in self._mesh_feedback_tasks
                if task.get_name() == name and not task.done()
            ),
            None,
        )

    def _mesh_scope_active(self) -> bool:
        return (
            not self._mesh_shutdown
            and self._mesh.feedback_enabled
            and self._mesh_task("brilliant-mqtt-mesh-withdraw") is None
            and (self._include is None or self._include(_MESH_DEVICE_ID))
        )

    def _decide_mesh_availability(self, *, revoke: bool = False, refresh: bool = False) -> None:
        desired = (
            "online"
            if not self._mesh_disabled
            and (self._mesh_read is None or self._mesh_empty_ok)
            and not self._retiring_mesh_ids()
            and self._mesh_inventory_source == self._bus.capture_generation
            and self._mesh_scope_active()
            else "offline"
        )
        if revoke or desired != self._mesh_decision:
            self._mesh_revision = self._next_generation()
            self._mesh_decision = desired
            self._mesh_availability = None
        if (
            self._panel == _MESH_PANEL
            and self._mesh_scope_active()
            and (self._mesh_availability != desired or (refresh and desired == "online"))
            and self._mesh_task("brilliant-mqtt-mesh-availability") is None
        ):
            task = asyncio.create_task(
                self._publish_mesh_availability(), name="brilliant-mqtt-mesh-availability"
            )
            self._mesh_feedback_tasks[task] = None
            task.add_done_callback(lambda completed: self._mesh_feedback_tasks.pop(completed, None))

    def repair_mesh_availability(self) -> None:
        """Repeat ``online`` after someone put ``offline`` on the mesh topic (#390).

        Does nothing while this bridge itself considers the mesh unusable, so
        the echo of its own ``offline`` stays in force.
        """
        self._decide_mesh_availability(refresh=True)

    def _revoke_mesh_read(self, evidence: MeshInventory) -> None:
        self._mesh_external_targets.clear()
        self._mesh_disabled = True
        self._mesh_read = None
        self._mesh_empty_ok = False
        sequence = (
            evidence.provenance.sequence
            if evidence.provenance is not None
            else self._bus.capture_sequence
        )
        self._mesh_invalid_through = max(self._mesh_invalid_through, sequence)
        # A panel without a mesh device fails every read. Once OFFLINE has been
        # accepted there is no publication to fence, so do not repeat it per poll.
        self._decide_mesh_availability(revoke=self._mesh_availability != "offline")

    def _mesh_capture_current(self, device: BrilliantDevice) -> bool:
        if device.device_id != _MESH_DEVICE_ID:
            return True
        if self._mesh_disabled or device.peripheral_id in self._retiring_mesh_ids():
            return False
        provenance = device.capture_provenance
        return provenance is not None and (
            provenance.source_generation == self._bus.capture_generation
            and provenance.sequence > self._mesh_invalid_through
        )

    def _mesh_binding_current(self, device: BrilliantDevice, generation: int | None) -> bool:
        if device.device_id != _MESH_DEVICE_ID:
            return True
        current = self._devices.get(device.peripheral_id)
        return (
            self._mesh.feedback_enabled
            and self._mesh_can_write(device.peripheral_id)
            # Issued completions retain the saved binding and source boundary.
            and self._mesh_capture_current(device)
            and self._command_generation.get(device.peripheral_id) == generation
            and current is not None
            and self._same_binding(current, device)
        )

    def _retire_mesh(self, peripheral_id: str) -> None:
        device = self._devices.get(peripheral_id)
        if device is None or device.device_id != _MESH_DEVICE_ID:
            return
        for task, pid in tuple(self._mesh_feedback_tasks.items()):
            if pid == peripheral_id and task.get_name().startswith("brilliant-mqtt-mesh-retire-"):
                if not task.done():
                    return
                self._mesh_feedback_tasks.pop(task, None)
        prefix = f"brilliant/{self._panel}/{peripheral_id}/"
        topics = tuple(
            sorted(
                {topic for topic, (pid, _) in self._by_cmd_topic.items() if pid == peripheral_id}
                | {topic for topic in self._subscribed if topic.startswith(prefix)}
            )
        )
        owned = bool(
            topics or entities_for(device, self._panel) or peripheral_id in self._last_state_payload
        )
        uid = _discovery_object_id(self._panel, peripheral_id)
        configs: tuple[str, ...] = ()
        if owned:
            configs = tuple(
                sorted(
                    {
                        f"homeassistant/{component}/{uid}/config"
                        for component in ("light", "switch", "binary_sensor")
                    }
                    | {
                        f"homeassistant/{spec.component}/{uid}_{spec.var}/config"
                        for specs in AUX_SPECS.values()
                        for spec in specs
                    }
                    | {
                        f"homeassistant/sensor/{uid}_lux/config",
                        f"homeassistant/sensor/{uid}_mesh_write_status/config",
                        state_topic(self._panel, peripheral_id),
                    }
                )
            )
        self._subscribed.update(topics)
        self._mesh_primary_cleared.discard(peripheral_id)
        self._mesh_primary_topics.pop(peripheral_id, None)
        self._mesh_pending_bindings.pop(peripheral_id, None)
        self._command_generation.pop(peripheral_id, None)
        for topic in topics:
            self._by_cmd_topic.pop(topic, None)
        for child in self._mesh.retire(peripheral_id):
            self._mesh_feedback_tasks[child] = peripheral_id
        for task, pid in self._mesh_feedback_tasks.items():
            if pid == peripheral_id:
                task.cancel()
        self._last_state_fields.pop(peripheral_id, None)
        if owned:
            self._last_state_payload[peripheral_id] = ""
        if self._deriver is not None:
            self._deriver.forget(peripheral_id)
        self._forget_maintenance(peripheral_id)
        task = asyncio.create_task(
            self._clean_mesh_device(device, configs, topics, self._wired_lifecycle),
            name=f"brilliant-mqtt-mesh-retire-{peripheral_id}",
        )
        self._mesh_feedback_tasks[task] = peripheral_id

    def _forget_maintenance(self, peripheral_id: str) -> None:
        for mapping in (self._last_reassert, self._reassert_retry_interval_s):
            for key in tuple(mapping):
                if key[0] == peripheral_id:
                    mapping.pop(key, None)
        self._missing_var_logged = {
            key for key in self._missing_var_logged if key[0] != peripheral_id
        }

    def _on_mesh_inventory(self, evidence: MeshInventory) -> bool:
        provenance = evidence.provenance
        if provenance is not None and provenance.source_generation != self._bus.capture_generation:
            return False
        if (
            self._mesh_acquire_pending
            and evidence.phase == "begin"
            and provenance is not None
            and (
                provenance.source_generation != self._mesh_inventory_source
                or provenance.sequence > self._mesh_invalid_through
            )
            and self._mesh_task("brilliant-mqtt-mesh-withdraw") is None
            and (self._include is None or self._include(_MESH_DEVICE_ID))
        ):
            # A queued acquisition resumes only on a fresh shared read after
            # the old lifecycle has actually exited. Its proof is still pending.
            self._mesh.enable_feedback()
        if not self._mesh_scope_active():
            return False
        if provenance is not None and provenance.source_generation != self._mesh_inventory_source:
            self._mesh_external_targets.clear()
            self._mesh_inventory_source = provenance.source_generation
            self._mesh_invalid_through = -1
            self._mesh_disabled = True
            self._mesh_read = None
            self._mesh_empty_ok = False
            self._decide_mesh_availability(revoke=True)
        for pid in self._retiring_mesh_ids():
            self._retire_mesh(pid)
        if provenance is not None and provenance.sequence <= self._mesh_invalid_through:
            return False
        if evidence.phase == "failed":
            if self._mesh_read is not None and self._mesh_read.provenance == provenance:
                self._revoke_mesh_read(evidence)
            return False
        if evidence.phase == "begin" and provenance is not None:
            if (
                self._mesh_read is not None
                and self._mesh_read.provenance is not None
                and provenance.sequence < self._mesh_read.provenance.sequence
            ):
                return False
            if self._retiring_mesh_ids():
                # The answer could already have been captured before cleanup
                # finishes. Only a read begun after that exit can recover.
                self._revoke_mesh_read(evidence)
                return False
            self._mesh_empty_ok = not self._mesh_disabled and (
                self._mesh_read is None or self._mesh_empty_ok
            )
            for pending_binding in self._mesh_pending_bindings.values():
                pending_binding.delivered_generation = None
            self._mesh_read = evidence
            if not self._mesh_empty_ok:
                self._mesh_disabled = True
            self._decide_mesh_availability()
            return False
        if provenance is None or evidence.deleted or evidence.count > MESH_CAPACITY:
            self._revoke_mesh_read(evidence)
            if evidence.deleted or evidence.count > MESH_CAPACITY:
                for pid in self._tracked_mesh_ids():
                    self._retire_mesh(pid)
        elif evidence.phase in ("preflight", "complete") or evidence.complete:
            pending = self._mesh_read
            if pending is None or pending.provenance != provenance:
                return False
            if self._retiring_mesh_ids():
                return False
            elif evidence.phase == "preflight":
                return True
            else:
                self._mesh_read = evidence
                if not evidence.peripheral_ids and self._mesh_empty_ok:
                    self._mesh_disabled = False
                    self._mesh_read = None
                self._decide_mesh_availability()
                return True
        elif evidence.phase == "slider_read":
            # A healthy read preserves existing slider writes and their read-back.
            # Scoped verification grants no membership and cannot finish delivery.
            if len(evidence.peripheral_ids) != 1:
                return False
            (pid,) = evidence.peripheral_ids
            current = self._devices.get(pid)
            return (
                current is not None
                and current.device_id == _MESH_DEVICE_ID
                and current.peripheral_type == SWITCH_CONFIGURATION_TYPE
                and self._mesh_capture_current(current)
                and self._mesh_can_write(pid)
            )
        self._decide_mesh_availability()
        if evidence.phase == "push" and self._mesh_read is not None:
            # Keep observations flowing for admitted members during broker
            # delivery. A push cannot extend or complete this inventory.
            return (
                self._mesh_read.complete
                and evidence.peripheral_ids <= self._mesh_read.peripheral_ids
                and all(self._mesh_can_write(pid) for pid in evidence.peripheral_ids)
            )
        return not self._mesh_disabled and self._mesh_read is None

    def _count_mesh_read(
        self, settled: tuple[MeshInventory, dict[str, int]] | None
    ) -> tuple[MeshInventory, dict[str, int]] | None:
        # An empty read in a healthy scope stays online. Pending cleanup waits
        # for the broker and says nothing about the mesh.
        if settled is not None or self._mesh_decision == "online":
            self._mesh_failed_reads = 0
        elif not self._retiring_mesh_ids():
            self._mesh_failed_reads += 1
        return settled

    def _settle_mesh_read(
        self, devices: list[BrilliantDevice]
    ) -> tuple[MeshInventory, dict[str, int]] | None:
        evidence = self._mesh_read
        if evidence is None or not evidence.complete or self._retiring_mesh_ids():
            return None
        provenance = evidence.provenance
        if (
            provenance is None
            or provenance.source_generation != self._bus.capture_generation
            or (provenance.sequence <= self._mesh_invalid_through)
        ):
            return None
        members = [d for d in devices if d.device_id == _MESH_DEVICE_ID and self._included(d)]
        if not members or frozenset(d.peripheral_id for d in members) != evidence.peripheral_ids:
            return None
        if any(
            d.capture_provenance is None
            or (
                d.capture_provenance.source_generation != provenance.source_generation
                or d.capture_provenance.sequence != provenance.sequence
            )
            for d in members
        ):
            return None
        # Reserve the entire accepted batch before the first consumer/broker await.
        for device in members:
            # A push can supersede one member between capture and delivery.
            if not self._stale_mesh_capture(device):
                self._remember_device(device)
        self._observe_external_targets(members, devices)
        self._mesh_disabled = False
        self._mesh.enable_feedback()
        return evidence, {
            d.peripheral_id: self._command_generation[d.peripheral_id] for d in members
        }

    def _mesh_commands_ready(self, pid: str) -> bool:
        # Only the current descriptors require subscriptions. Obsolete routes
        # still belong to cleanup, but must not block a surviving primary.
        if any(
            owner == pid
            and not task.done()
            and task.get_name().startswith("brilliant-mqtt-mesh-broker-subscribe-")
            for task, owner in self._mesh_feedback_tasks.items()
        ):
            return False
        return all(
            topic in self._subscribed
            for descriptor in entities_for(self._devices[pid], self._panel)
            if (topic := self._command_topic_for(pid, descriptor)) is not None
        )

    def _release_mesh_binding(self, pid: str) -> None:
        pending = self._mesh_pending_bindings.get(pid)
        if (
            pending is not None
            and self._mesh_read is None
            and not self._mesh_disabled
            and pending.delivered_generation is not None
            and pending.delivered_generation == self._command_generation.get(pid)
            and (not pending.needs_commands or self._mesh_commands_ready(pid))
        ):
            del self._mesh_pending_bindings[pid]

    def _finish_mesh_read(self, delivery: tuple[MeshInventory, dict[str, int]] | None) -> None:
        # Keep native admission closed through all broker delivery awaits.
        if delivery is not None:
            evidence, bindings = delivery
            if self._mesh_read is evidence:
                self._mesh_read = None
                self._mesh_empty_ok = False
                for pid, generation in bindings.items():
                    pending = self._mesh_pending_bindings.get(pid)
                    if pending is not None and self._command_generation.get(pid) == generation:
                        pending.delivered_generation = generation
                        self._release_mesh_binding(pid)
                if self._mesh_acquire_pending and all(
                    pid in bindings
                    and pid not in self._mesh_pending_bindings
                    and self._mesh_commands_ready(pid)
                    for pid in evidence.peripheral_ids
                ):
                    self._mesh_acquire_pending = False
        self._decide_mesh_availability()

    def _mesh_delivery_current(self, device: BrilliantDevice) -> bool:
        """A later member in a suspended batch may have been replaced by another read."""
        if device.device_id != _MESH_DEVICE_ID:
            return True
        if not self._mesh_capture_current(device):
            return False
        current = self._devices.get(device.peripheral_id)
        latest = current.capture_provenance if current is not None else None
        captured = device.capture_provenance
        return captured is not None and (
            latest is None
            or latest.source_generation != captured.source_generation
            or latest.sequence <= captured.sequence
        )

    def _mesh_route_member(self, device: BrilliantDevice) -> BrilliantDevice | None:
        """Continue route delivery with the latest member while a new read is pending."""
        if device.device_id != _MESH_DEVICE_ID:
            return device
        if not self._mesh_capture_current(device):
            return None
        pid = device.peripheral_id
        pending = self._mesh_pending_bindings.get(pid)
        if pending is not None and pending.delivered_generation is None:
            # An unanswered read is not evidence of omission. It still
            # prevents native admission until a fitting delivery completes.
            if self._mesh_read is None or (
                self._mesh_read.complete and pid not in self._mesh_read.peripheral_ids
            ):
                return None
        current = self._devices.get(pid)
        if current is None or not self._mesh_capture_current(current):
            return None
        return current

    def _mesh_reserved_observations(self, devices: list[BrilliantDevice]) -> list[BrilliantDevice]:
        """Filter mesh membership before privacy, state and maintenance consumers."""
        return [
            device
            for device in devices
            if device.device_id != _MESH_DEVICE_ID
            or (
                (member := self._devices.get(device.peripheral_id)) is not None
                and member.device_id == _MESH_DEVICE_ID
                and self._mesh_capture_current(device)
            )
        ]

    async def _clean_mesh_device(
        self,
        device: BrilliantDevice,
        configs: tuple[str, ...],
        topics: tuple[str, ...],
        lifecycle: int,
    ) -> None:
        current = asyncio.current_task()
        pid = device.peripheral_id
        try:
            tasks = [
                task
                for task, owner in self._mesh_feedback_tasks.items()
                if owner == pid and task is not current
            ]
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
                for task in tasks:
                    self._mesh_feedback_tasks.pop(task, None)
            for topic in topics:
                if not self._read_feedback_alive(lifecycle) or not self._included(device):
                    return
                await self._mqtt.unsubscribe(topic)
                self._subscribed.discard(topic)
            for topic in configs:
                if not self._read_feedback_alive(lifecycle) or not self._included(device):
                    return
                await self._async_publish_retained(topic, "")
            if not self._read_feedback_alive(lifecycle) or not self._included(device):
                return
            if self._devices.get(pid) is device:
                self._devices.pop(pid, None)
                self._last_state_payload.pop(pid, None)
            if current is not None:
                self._mesh_feedback_tasks.pop(current, None)
        except Exception:
            # Retain this device/task slot until a later inventory retries.
            logger.exception("mesh cleanup failed for %s; retaining its capacity slot", pid)

    async def _publish_mesh_availability(self) -> None:
        # This one owner retains the broker await through decision changes.
        # Only lifecycle teardown cancels it; callers merely request a pass.
        while self._mesh_scope_active():
            revision = self._mesh_revision
            lifecycle = self._wired_lifecycle
            source = self._bus.capture_generation
            desired = self._mesh_decision
            try:
                await self._async_publish_retained(availability_topic(self._panel), desired)
            except Exception:
                self._mesh_availability = None
                if revision != self._mesh_revision and self._mesh_scope_active():
                    continue
                logger.exception("mesh availability publish failed; next pass will retry")
                return
            if not self._mesh_scope_active():
                return
            if (
                revision == self._mesh_revision
                and lifecycle == self._wired_lifecycle
                and source == self._bus.capture_generation
            ):
                self._mesh_availability = desired
                return
            self._mesh_availability = None
            # Obsolete bytes may already be retained. Repair the latest decision
            # immediately after the old local operation exits, without a caller.

    async def _mesh_broker_operation(
        self,
        device: BrilliantDevice,
        operation: Callable[[], Awaitable[None]],
        *,
        subscription: bool = False,
        cleanup: bool = False,
    ) -> bool:
        if not self._mesh_capture_current(device):
            return False
        pid = device.peripheral_id
        generation = self._command_generation.get(pid)
        cancelled_name = f"brilliant-mqtt-mesh-broker-cancelled-{pid}"
        cancelled_subscription = f"brilliant-mqtt-mesh-broker-subscribe-cancelled-{pid}"
        # Order tombstones after prior discovery/SUBACKs and before any rebind.
        # A cancelled caller can also leave a resistant child owning this binding.
        blockers = (
            cancelled_name,
            cancelled_subscription,
            f"brilliant-mqtt-mesh-broker-cleanup-{pid}",
        )
        while previous := [
            task
            for task, owner in self._mesh_feedback_tasks.items()
            if owner == pid
            and not task.done()
            and (
                task.get_name() in blockers
                or (cleanup and task.get_name().startswith("brilliant-mqtt-mesh-broker-"))
            )
        ]:
            await asyncio.wait(previous)
            if (
                not self._mesh_capture_current(device)
                or self._command_generation.get(pid) != generation
            ):
                return False

        async def run() -> None:
            current = self._devices.get(pid)
            if current is None or self._is_mesh_monitor(current) != self._is_mesh_monitor(device):
                return
            await operation()

        kind = "subscribe-active" if subscription else "active"
        if cleanup:
            kind = "cleanup"
        task = asyncio.create_task(run(), name=f"brilliant-mqtt-mesh-broker-{kind}-{pid}")
        self._mesh_feedback_tasks[task] = pid

        def completed(child: asyncio.Task[None]) -> None:
            self._mesh_feedback_tasks.pop(child, None)
            if subscription:
                # The topic can survive a binding change. Only the latest
                # delivered reservation can use its actual broker outcome.
                self._release_mesh_binding(pid)
            if not child.cancelled():
                # A cancelled waiter may leave a resistant child to exit later.
                child.exception()

        task.add_done_callback(completed)
        try:
            # Child revocation completes this wait; caller cancellation raises
            # independently of whether the capture is still authoritative.
            await asyncio.wait((task,))
        except asyncio.CancelledError:
            task.set_name(cancelled_subscription if subscription else cancelled_name)
            task.cancel()
            raise
        if task.cancelled():
            return False
        task.result()
        return self._mesh_route_member(device) is not None

    def _included(self, device: BrilliantDevice) -> bool:
        """True when *device* is in this bridge's scope (no filter = everything).

        Keyed by device id — the SAME predicate the bus uses as ``want_device``
        (issue #98), so the pre-filter and this check can never disagree.
        """
        return self._include is None or self._include(device.device_id)

    def _derived(self, device: BrilliantDevice) -> BrilliantDevice:
        """Apply score-derived motion to *device* (identity when disabled)."""
        return device if self._deriver is None else self._deriver.apply(device)

    def _payload_fields(self, device: BrilliantDevice) -> dict[str, object]:
        """Render payload fields with this bridge's motion passthrough configuration."""
        if self._motion_native_passthrough:
            fields = payload_fields(device, native_motion_passthrough=True)
        else:
            fields = payload_fields(device)
        if self._is_mesh_monitor(device):
            # A load can lose control while its previous write is still settling.
            # Preserve the pending overlay without restoring the command route.
            if device.peripheral_id in self._mesh.feedback_view:
                fields["mesh_write_status"] = "idle"
            flag = device.variables.get("dimmable")
            fields["mesh_load"] = {
                "type": device.peripheral_type,
                "on": _on_capability(device),
                "dimmable": flag.value if flag and flag.value in ("0", "1") else None,
                **self._mesh_slider_fields(device.peripheral_id),
            }
        return fields

    @staticmethod
    def _is_mesh_monitor(device: BrilliantDevice) -> bool:
        return device.device_id == _MESH_DEVICE_ID and device.kind is DeviceKind.ALWAYS_ON

    async def _publish_mesh_config(
        self, device: BrilliantDevice, descriptor: EntityDescriptor, topic: str, payload: str
    ) -> bool:
        pid = device.peripheral_id
        primary = descriptor.component in ("light", "switch") and descriptor.command_var is None
        previous = self._mesh_primary_topics.get(pid)
        replacing = primary and previous is not None and previous != topic

        async def publish() -> None:
            if primary:
                current = self._mesh_route_member(device)
                if current is None or current.kind is not device.kind:
                    return
                if replacing and previous is not None:
                    await self._async_publish_retained(previous, "")
                    current = self._mesh_route_member(device)
                    if current is None or current.kind is not device.kind:
                        return
                self._mesh_primary_topics[pid] = topic
            await self._async_publish_retained(topic, payload)

        return await self._mesh_broker_operation(device, publish, cleanup=replacing)

    async def _clear_mesh_primary(self, device: BrilliantDevice) -> None:
        # An older leader/version may have retained either primary even when
        # this session has never seen a writable load. Keep all auxiliary topics.
        pid = device.peripheral_id
        uid = _discovery_object_id(self._panel, pid)
        command = command_topic(self._panel, pid)

        def current() -> bool:
            member = self._devices.get(pid)
            return (
                self._mesh_scope_active()
                and self._mesh_capture_current(device)
                and member is not None
                and self._is_mesh_monitor(member)
                and pid not in self._mesh_primary_cleared
            )

        for topic in (
            f"homeassistant/light/{uid}/config",
            f"homeassistant/switch/{uid}/config",
            f"homeassistant/sensor/{uid}_mesh_write_status/config",
        ):
            if not current():
                return
            await self._async_publish_retained(topic, "")
        if current() and command in self._by_cmd_topic:
            await self._mqtt.unsubscribe(command)
            self._subscribed.discard(command)
            self._by_cmd_topic.pop(command, None)
        if current():
            self._mesh_primary_cleared.add(pid)
            self._mesh_primary_topics.pop(pid, None)

    def _observe_external_targets(
        self, members: list[BrilliantDevice], devices: list[BrilliantDevice]
    ) -> None:
        """Keep only capability evidence for exact targets in this accepted read."""
        self._mesh_external_targets.clear()
        configs = {
            d.peripheral_id: d
            for d in members
            if d.peripheral_type == SWITCH_CONFIGURATION_TYPE
            and self._devices.get(d.peripheral_id) is d
        }
        if not configs:
            return
        external = {
            (d.device_id, d.peripheral_id): d
            for d in devices
            if d.device_id != _MESH_DEVICE_ID and d.capture_complete
        }
        # Only the leader's own panel (plus the mesh) is in a shared read.
        read_device_ids = frozenset(d.device_id for d in devices if d.device_id != _MESH_DEVICE_ID)
        for member in members:
            if not self._is_mesh_monitor(member):
                continue
            pid = member.peripheral_id
            config = configs.get(f"switch_config:{pid}")
            slider = config.variables.get("slider_config") if config else None
            target = decode_slider_config_target(slider.value) if slider else None
            if target is None or target[0] == _MESH_DEVICE_ID:
                continue
            device = external.get(target)
            self._mesh_external_targets[pid, target] = (
                _external_host(target[0], read_device_ids),
                None
                if device is None
                else {
                    "type": device.peripheral_type,
                    "on": _on_capability(device, external=True),
                },
            )

    def _mesh_slider_fields(self, pid: str) -> dict[str, object]:
        """Classify only the exact paired config. Never expose or route to its IDs."""
        config = self._devices.get(f"switch_config:{pid}")
        if (
            config is None
            or config.device_id != _MESH_DEVICE_ID
            or config.peripheral_type != SWITCH_CONFIGURATION_TYPE
        ):
            return {"slider_target": "missing"}
        slider = config.variables.get("slider_config")
        if not slider or not slider.value:
            return {"slider_target": "missing"}
        target = decode_slider_config_target(slider.value)
        if target is None:
            return {"slider_target": "invalid"}
        if target[0] != _MESH_DEVICE_ID:
            host, capability = self._mesh_external_targets.get((pid, target), (None, None))
            return {
                "slider_target": "external",
                "external_target": capability,
                "external_host": host,
            }
        if target[1] == pid:
            return {"slider_target": "self"}
        other = self._devices.get(target[1])
        if other is None or other.device_id != _MESH_DEVICE_ID:
            return {"slider_target": "unseen_mesh"}
        if other.kind in (DeviceKind.LIGHT, DeviceKind.SWITCH):
            return {"slider_target": "mapped_mesh"}
        return {"slider_target": "unmapped_mesh"}

    @staticmethod
    def _same_binding(previous: BrilliantDevice, device: BrilliantDevice) -> bool:
        return (
            previous.device_id == device.device_id
            and previous.peripheral_id == device.peripheral_id
            and previous.kind == device.kind
            and previous.is_dimmable == device.is_dimmable
            and previous.max_intensity == device.max_intensity
        )

    def _remember_device(self, device: BrilliantDevice) -> None:
        previous = self._devices.get(device.peripheral_id)
        if previous is None or not self._same_binding(previous, device):
            # These are translate_command's snapshot inputs. Observed values
            # and a new snapshot object do not change the command binding.
            self._command_generation[device.peripheral_id] = self._next_generation()
            if device.device_id == _MESH_DEVICE_ID and (
                self._mesh_read is not None or device.peripheral_id in self._mesh_pending_bindings
            ):
                # Rebinding invalidates delivery proof, not an outstanding
                # reconcile's obligation to install this load's commands.
                pending = self._mesh_pending_bindings.setdefault(
                    device.peripheral_id, _MeshReservation()
                )
                pending.delivered_generation = None
        if device.device_id == _MESH_DEVICE_ID:
            if not self._is_mesh_monitor(device) and (
                device.peripheral_id in self._mesh_primary_cleared
                or (previous is not None and self._is_mesh_monitor(previous))
            ):
                # An odd read withdrew this control, or is still withdrawing it.
                # Rebuild its discovery and subscription on the next poll
                # instead of waiting for a resync.
                self._mesh_primary_cleared.discard(device.peripheral_id)
                self._mesh_acquire_pending = self._panel == _MESH_PANEL
            self._mesh.reserve(device.peripheral_id)
        self._devices[device.peripheral_id] = device

    def is_privacy_off(self) -> bool:
        """Require explicit privacy-off evidence from the current bus generation."""
        self._sync_privacy_generation()
        return self._wired_feedback_enabled and self._privacy_off

    def camera_privacy_epoch(self) -> tuple[int, int, int]:
        """Identity for work that must not span a denial or source replacement."""
        self._sync_privacy_generation()
        return (
            self._privacy_source_generation,
            self._privacy_invalid_through,
            self._wired_lifecycle,
        )

    def _sync_privacy_generation(self) -> None:
        generation = getattr(self._bus, "capture_generation", 0)
        if generation != self._privacy_source_generation:
            self._privacy_off = False
            self._privacy_sequence = -1
            self._privacy_invalid_through = -1
            self._privacy_source_generation = generation
        revoked = self._bus.privacy_revocation
        if revoked is not None and revoked.source_generation == generation:
            self._privacy_invalid_through = max(self._privacy_invalid_through, revoked.sequence)
            if self._privacy_sequence <= revoked.sequence:
                self._privacy_off = False

    def _invalidate_privacy(self, devices: list[BrilliantDevice] | None = None) -> None:
        self._sync_privacy_generation()
        self._privacy_off = False
        # Delivery can lag capture. Fence the live source's high-water mark,
        # including empty reads that have no peripheral to carry provenance.
        sequences = [self._privacy_invalid_through, self._bus.capture_sequence]
        sequences.extend(
            d.capture_provenance.sequence
            for d in devices or ()
            if d.capture_provenance is not None
            and d.capture_provenance.source_generation == self._privacy_source_generation
        )
        self._privacy_invalid_through = max(sequences)

    def _observe_privacy(self, device: BrilliantDevice) -> None:
        if device.kind is not DeviceKind.HARDWARE:
            return
        self._sync_privacy_generation()
        provenance = device.capture_provenance
        if provenance is None and self._privacy_invalid_through >= 0:
            return
        if provenance is not None:
            if provenance.source_generation != self._privacy_source_generation:
                return
            if provenance.sequence < self._privacy_sequence:
                return
            if provenance.sequence <= self._privacy_invalid_through:
                return
            self._privacy_sequence = provenance.sequence
        if device.capture_hardware_count is not None and device.capture_hardware_count != 1:
            self._invalidate_privacy([device])
            return
        var = device.variables.get("privacy_toggle")
        self._privacy_off = (
            var is not None
            and var.value.strip() == "0"
            and "privacy_toggle" not in device.capture_unknown
            and (device.capture_present is None or "privacy_toggle" in device.capture_present)
        )

    def _observe_privacy_snapshot(self, devices: list[BrilliantDevice]) -> None:
        self._sync_privacy_generation()
        hardware = [d for d in devices if self._included(d) and d.kind is DeviceKind.HARDWARE]
        if len(hardware) != 1:
            self._invalidate_privacy(devices)
            return
        provenance = hardware[0].capture_provenance
        if provenance is not None and (
            provenance.source_generation != self._privacy_source_generation
        ):
            self._invalidate_privacy(devices)
            return
        self._observe_privacy(hardware[0])

    @staticmethod
    def _is_wired_primary(device: BrilliantDevice) -> bool:
        return device.device_id != _MESH_DEVICE_ID and device.kind in (
            DeviceKind.LIGHT,
            DeviceKind.SWITCH,
        )

    def _wired_slot(self, peripheral_id: str) -> _WiredSlot:
        return self._wired.setdefault(
            peripheral_id, _WiredSlot(Record(source_generation=self._wired_source_generation))
        )

    def _feedback_alive(self, lifecycle: int) -> bool:
        return self._panel == _MESH_PANEL or (
            self._wired_feedback_enabled and lifecycle == self._wired_lifecycle
        )

    def _read_feedback_alive(self, lifecycle: int) -> bool:
        # Fence suspended inventory consumers without changing issued native
        # completion's existing presentation/receipt checks.
        return self._feedback_alive(lifecycle) and (
            self._panel != _MESH_PANEL
            or (lifecycle == self._wired_lifecycle and self._mesh_scope_active())
        )

    def _wired_event(self, peripheral_id: str, event: Event) -> _WiredSlot:
        self._wired_source_generation = getattr(self._bus, "capture_generation", 0)
        slot = self._wired_slot(peripheral_id)
        if isinstance(event, Capture):
            provenance = event.device.capture_provenance
            if (
                provenance is not None
                and provenance.source_generation > self._wired_source_generation
            ):
                return slot
        if slot.record.source_generation < self._wired_source_generation:
            slot.record = reduce_wired(
                slot.record, SourceGeneration(self._wired_source_generation)
            ).record
        slot.record = reduce_wired(slot.record, event).record
        self._sync_wired_timer(peripheral_id, slot)
        return slot

    def _stale_mesh_capture(self, device: BrilliantDevice) -> bool:
        if device.device_id != _MESH_DEVICE_ID:
            return False
        current = self._devices.get(device.peripheral_id)
        # The aggregate read reserves the exact object before consumers run.
        if current is device:
            return False
        previous = None if current is None else current.capture_provenance
        incoming = device.capture_provenance
        if previous is None or incoming is None:
            return False
        return (incoming.source_generation, incoming.sequence) <= (
            previous.source_generation,
            previous.sequence,
        )

    def _remember_native_observation(self, observed: BrilliantDevice) -> BrilliantDevice:
        """Reduce wired captures before any broker await or publication."""
        if not self._is_wired_primary(observed):
            self._remember_device(observed)
            return observed
        peripheral_id = observed.peripheral_id
        if not self._wired_feedback_enabled:
            return self._devices.get(peripheral_id, observed)
        slot = self._wired_event(peripheral_id, Capture(observed))
        native = slot.record.native
        if native is None:
            return self._devices.get(peripheral_id, observed)
        if self._devices.get(peripheral_id) is not native:
            self._remember_device(native)
        return native

    def _beat(self) -> None:
        if self._heartbeat is not None:
            self._heartbeat()

    async def reconcile(self) -> None:
        """Publish availability, discovery configs, and initial state for all devices.

        Idempotent for re-publishing and additions. Mesh membership/removal
        evidence arrives separately from the bus before this list is delivered.
        """
        # Read the bus and stamp the liveness heartbeat BEFORE any broker-dependent
        # publish. A broker that rejects or hangs the availability PUBLISH (or
        # never PUBACKs it) must not starve the heartbeat while the phase reads
        # "bus" — otherwise the bus watchdog reboots a healthy panel over a
        # broker-only fault (#87). A failing bus read here is a genuine bus fault
        # and still raises before the beat, so a dead bus does not get a false
        # heartbeat. The scope filter also runs here (before the sw_version
        # pre-pass and entity computation) so the mesh bridge does not pick up the
        # panel's HARDWARE firmware tag through the shared get_all (ble_mesh has no
        # HARDWARE peripheral, so its sw_version is naturally None).
        if self._mesh_shutdown:
            return
        if self._mesh_task("brilliant-mqtt-mesh-withdraw") is not None:
            self._mesh_acquire_pending = self._panel == _MESH_PANEL and (
                self._include is None or self._include(_MESH_DEVICE_ID)
            )
            return
        if self._panel == _MESH_PANEL:
            # A reconnect or resync may return no usable inventory. Only
            # successful delivery can consume a queued acquisition.
            self._mesh.enable_feedback()
        lifecycle = self._wired_lifecycle
        if not self._read_feedback_alive(lifecycle):
            return
        devices = await self._bus.get_all()
        if not self._read_feedback_alive(lifecycle):
            return
        self._beat()
        mesh_read = self._count_mesh_read(self._settle_mesh_read(devices))
        await self._reconcile_devices(
            [d for d in devices if self._included(d)], lifecycle, mesh_read
        )

    async def _reconcile_devices(
        self,
        devices: list[BrilliantDevice],
        lifecycle: int,
        mesh_read: tuple[MeshInventory, dict[str, int]] | None,
    ) -> None:
        if mesh_read is not None:
            for pid in mesh_read[1]:
                if (pending := self._mesh_pending_bindings.get(pid)) is not None:
                    pending.needs_commands = True
        devices = self._mesh_reserved_observations(devices)
        if not self._read_feedback_alive(lifecycle):
            return
        self._mesh.enable_feedback()
        self._observe_privacy_snapshot(devices)

        # A broker await may admit a command or native push. Apply this captured
        # wired batch before those awaits so it cannot later overwrite their state.
        for captured in devices:
            if self._is_wired_primary(captured) and entities_for(captured, self._panel):
                observed = self._derived(captured)
                self._remember_native_observation(observed)

        if self._panel == _MESH_PANEL:
            # Level-triggered repair of the retained value. The accepted value
            # stays in force while it is repeated, so commands are not blocked.
            self._decide_mesh_availability(refresh=True)
        else:
            await self._async_publish_retained(availability_topic(self._panel), "online")
            self._mesh_availability = "online"
        if not self._read_feedback_alive(lifecycle):
            return

        # Pre-pass: the panel firmware version (from the HARDWARE peripheral) is
        # attached to every entity's HA device block so the device page shows it.
        sw_version = _sw_version_from(devices)

        # Bridge meta: the companion integration's machine contract. Retained and
        # republished on every reconcile (idempotent, like discovery configs).
        if self._panel != _MESH_PANEL:
            meta: dict[str, object] = {"agent_version": __version__}
            if self._deployment_id is not None:
                meta["deployment_id"] = self._deployment_id
            if sw_version is not None:
                meta["panel_firmware"] = sw_version
            if self._diagnostics is not None:
                meta["diag"] = self._diagnostics.meta()
            await self._async_publish_retained(
                meta_topic(self._panel),
                json.dumps(meta, sort_keys=True),
            )
            if not self._read_feedback_alive(lifecycle):
                return

        n_devices = n_entities = 0
        for device in devices:
            if not self._mesh_delivery_current(device):
                updated = self._mesh_route_member(device)
                if updated is None:
                    continue
                device = updated
            descriptors = entities_for(device, self._panel)
            if self.screen is not None:
                descriptors = [
                    entity
                    for entity in descriptors
                    if not screen_variable(device, entity.command_var)
                ]
            if not descriptors and not self._is_mesh_monitor(device):
                self._remember_device(device)
                continue
            if self._is_wired_primary(device):
                current = self._devices.get(device.peripheral_id)
                if current is None:
                    continue
                device = current
                # Discovery may await the broker while a push rebinds this load.
                # Publish the new binding's config before using its descriptors.
                while True:
                    descriptors = entities_for(device, self._panel)
                    if not descriptors:
                        break
                    for descriptor in descriptors:
                        await self._async_publish_retained(
                            config_topic(descriptor),
                            config_payload(descriptor, sw_version=sw_version),
                        )
                        if not self._read_feedback_alive(lifecycle):
                            return
                    current = self._devices.get(device.peripheral_id)
                    if current is None or self._same_binding(current, device):
                        break
                    device = current
                if current is None or not descriptors:
                    continue
                device = current
            else:
                if not self._stale_mesh_capture(device):
                    observed = self._derived(device)
                    device = self._remember_native_observation(observed)
                    self._mesh.observe(device)
                else:
                    # A push can win during availability. It does not repair discovery.
                    device = self._devices[device.peripheral_id]
                    descriptors = entities_for(device, self._panel)
                for descriptor in descriptors:
                    discovery_topic = config_topic(descriptor)
                    discovery_payload = config_payload(descriptor, sw_version=sw_version)
                    if device.device_id == _MESH_DEVICE_ID:
                        if not await self._publish_mesh_config(
                            device, descriptor, discovery_topic, discovery_payload
                        ):
                            if mesh_read is not None:
                                mesh_read[1].pop(device.peripheral_id, None)
                            break
                    else:
                        await self._async_publish_retained(discovery_topic, discovery_payload)
                    if not self._read_feedback_alive(lifecycle):
                        return
                    if self._mesh_route_member(device) is None:
                        break

            updated = self._mesh_route_member(device)
            if updated is None:
                continue
            if updated is not device:
                device = updated
                descriptors = entities_for(device, self._panel)

            n_devices += 1
            n_entities += len(descriptors)

            # Publish exactly ONE shared state payload per peripheral, whenever
            # the device contributes any payload fields. Forced: reconcile is
            # the level-triggered repair pass, so it republishes even when the
            # payload is unchanged (and re-primes the diff cache).
            fields = self._payload_fields(device)
            if fields:
                await self._publish_state(device, fields, force=True)
                if not self._read_feedback_alive(lifecycle):
                    return

            if device.device_id == _MESH_DEVICE_ID:
                await self._subscribe_mesh_commands(device, mesh_read)
                if not self._read_feedback_alive(lifecycle):
                    return
            else:
                for descriptor in descriptors:
                    self._register_command_topic(device.peripheral_id, descriptor)
                    topic = self._command_topic_for(device.peripheral_id, descriptor)
                    if topic is None or topic in self._subscribed:
                        continue
                    await self._mqtt.subscribe(topic)
                    if not self._read_feedback_alive(lifecycle):
                        return
                    self._subscribed.add(topic)

        if self.screen is not None:
            await self.screen.reconcile(sw_version)
        logger.info(
            "reconcile: %d devices -> %d entities, %d command topics registered",
            n_devices,
            n_entities,
            len(self._by_cmd_topic),
        )
        if self._read_feedback_alive(lifecycle):
            self._finish_mesh_read(mesh_read)
            await asyncio.sleep(0)
            if self._read_feedback_alive(lifecycle):
                await self._enforce_desired(devices)

    async def _subscribe_mesh_commands(
        self, device: BrilliantDevice, mesh_read: tuple[MeshInventory, dict[str, int]] | None
    ) -> None:
        pid = device.peripheral_id
        # State publication and each SUBACK can span a new inventory. Derive
        # remaining work from current topics, not an old list of display names.
        while (current := self._mesh_route_member(device)) is not None:
            generation = self._command_generation.get(pid)
            missing = None
            for descriptor in entities_for(current, self._panel):
                self._register_command_topic(pid, descriptor)
                topic = self._command_topic_for(pid, descriptor)
                if missing is None and topic is not None and topic not in self._subscribed:
                    missing = topic
            if mesh_read is not None and mesh_read[1].get(pid) == generation:
                mesh_read[1][pid] = self._command_generation[pid]
            if missing is None:
                return

            async def subscribe_command(target: str = missing) -> None:
                # A concurrent reconcile may already own this attempt.
                if target not in self._by_cmd_topic or target in self._subscribed:
                    return
                self._subscribed.add(target)
                try:
                    await self._mqtt.subscribe(target)
                except (Exception, asyncio.CancelledError):
                    # Preserve cleanup ownership even when the SUBACK was lost.
                    if target in self._by_cmd_topic:
                        self._subscribed.discard(target)
                    raise

            if not await self._mesh_broker_operation(current, subscribe_command, subscription=True):
                if mesh_read is not None:
                    mesh_read[1].pop(pid, None)
                return

    async def reconcile_after_reconnect(self) -> None:
        """Retire session-local wired evidence before reading a new bus generation."""
        self._invalidate_privacy()
        if not self._wired_feedback_enabled:
            return
        lifecycle = self._wired_lifecycle
        self._wired_source_generation = getattr(self._bus, "capture_generation", 0)
        for peripheral_id in list(self._wired):
            self._wired_event(peripheral_id, SourceGeneration(self._wired_source_generation))
            await self._publish_wired_slot(peripheral_id, force=True)
            if not self._wired_feedback_enabled or lifecycle != self._wired_lifecycle:
                return
        await self.reconcile()

    def _command_topic_for(self, peripheral_id: str, d: EntityDescriptor) -> str | None:
        """The command topic a descriptor subscribes to, or None if it has none."""
        if d.component in ("light", "switch") and d.command_var is None:
            return command_topic(self._panel, peripheral_id)
        if d.command_var is not None:
            return aux_command_topic(self._panel, peripheral_id, d.command_var)
        return None

    def _register_command_topic(self, peripheral_id: str, d: EntityDescriptor) -> None:
        """Record the (peripheral_id, descriptor) route for a descriptor's topic.

        The PRIMARY light/switch JSON topic maps to (peripheral_id, None); each
        aux switch/number/button maps its per-variable topic to (peripheral_id, d).
        """
        topic = self._command_topic_for(peripheral_id, d)
        if topic is None:
            return
        route = (peripheral_id, d if d.command_var is not None else None)
        previous = self._by_cmd_topic.get(topic)
        if previous is not None and previous != route:
            device = self._devices[peripheral_id]
            if (
                device.device_id == _MESH_DEVICE_ID
                and previous[0] == peripheral_id
                and previous[1] is not None
                and replace(previous[1], name=d.name, device_name=d.device_name) == d
            ):
                # A display rename leaves the installed command decoder intact.
                return
            self._command_generation[peripheral_id] = self._next_generation()
            if device.device_id == _MESH_DEVICE_ID and (
                self._mesh_read is not None or peripheral_id in self._mesh_pending_bindings
            ):
                self._mesh_pending_bindings[peripheral_id] = _MeshReservation(needs_commands=True)
        self._by_cmd_topic[topic] = route

    async def request_mesh_withdraw(self) -> None:
        """Revoke synchronously and let the shared election loop keep running."""
        self._mesh_acquire_pending = False
        if self._mesh_task("brilliant-mqtt-mesh-withdraw") is not None:
            return
        topics = self._begin_mesh_withdraw()
        self._start_mesh_teardown(topics)

    def _start_mesh_teardown(self, topics: list[str] | None) -> asyncio.Task[None]:
        task = asyncio.create_task(self._withdraw_mesh(topics), name="brilliant-mqtt-mesh-withdraw")
        self._mesh_feedback_tasks[task] = None
        task.add_done_callback(lambda completed: self._mesh_feedback_tasks.pop(completed, None))
        return task

    async def withdraw(self) -> None:
        """Join the full lifecycle barrier without transferring caller cancellation."""
        await self.request_mesh_withdraw()
        task = self._mesh_task("brilliant-mqtt-mesh-withdraw")
        if task is not None:
            await asyncio.shield(task)

    def _begin_mesh_withdraw(self) -> list[str]:
        self._mesh_availability = None
        self._mesh.revoke_feedback()
        self._wired_lifecycle += 1
        self._mesh_disabled = True
        self._mesh_read = None
        self._mesh_empty_ok = False
        self._mesh_failed_reads = 0
        self._mesh_pending_bindings.clear()
        self._mesh_primary_cleared.clear()
        self._mesh_primary_topics.clear()
        self._mesh_external_targets.clear()
        self._mesh_invalid_through = max(self._mesh_invalid_through, self._bus.capture_sequence)
        topics = list(self._by_cmd_topic)
        for peripheral_id in self._command_generation:
            self._command_generation[peripheral_id] = self._next_generation()
        self._by_cmd_topic.clear()
        retiring_prefixes = tuple(
            f"brilliant/{self._panel}/{pid}/" for pid in self._retiring_mesh_ids()
        )
        self._subscribed = {t for t in self._subscribed if t.startswith(retiring_prefixes)}
        self._mesh.drop_all()
        self._decide_mesh_availability(revoke=True)
        return topics

    async def _withdraw_mesh(self, topics: list[str] | None) -> None:
        await self._shutdown_mesh_feedback()
        if topics is None:
            return
        await self.shutdown_wired_feedback()
        unsubscribed = 0
        for topic in topics:
            # A failed unsubscribe must not abort the rest — a step-down must
            # always complete so the routing/state caches are reliably cleared.
            try:
                await self._mqtt.unsubscribe(topic)
                unsubscribed += 1
            except Exception:
                logger.exception("withdraw: unsubscribe failed for %s; continuing", topic)
        retiring = self._retiring_mesh_ids()
        self._last_state_payload = {
            pid: value for pid, value in self._last_state_payload.items() if pid in retiring
        }
        self._last_state_fields.clear()
        retiring_prefixes = tuple(f"brilliant/{self._panel}/{pid}/" for pid in retiring)
        self._subscribed = {t for t in self._subscribed if t.startswith(retiring_prefixes)}
        for pid in tuple(self._devices):
            if pid not in retiring:
                self._devices.pop(pid, None)
                self._forget_maintenance(pid)
        self._mesh_availability = None
        for pid in tuple(self._command_generation):
            if pid not in self._devices:
                self._command_generation.pop(pid)
                self._mesh.retire(pid)
        self._wired_feedback_enabled = True
        if self._deriver is not None:
            # An ex-leader must not carry hold state into a re-acquisition;
            # the new session starts cold (motion off until the next spike).
            self._deriver.clear()
        logger.info("withdraw: %d command topics unsubscribed", unsubscribed)

    async def poll_once(self, devices: list[BrilliantDevice] | None = None) -> None:
        """Hot poll: fetch the current devices and publish only changed payloads.

        This bounds state staleness at the poll cadence even when the bus push
        stream is silently dead (pilot finding 2026-06-12: the notification
        stream can die without an error, freezing pushes until the processor
        reconnects). Discovery/subscribe stay reconcile-only; the diff cache
        keeps the fast cadence from spamming identical retained payloads.

        A pre-fetched *devices* snapshot lets multiple bridge scopes share one
        bus read. The caller that owns that read also owns its heartbeat.
        """
        lifecycle = self._wired_lifecycle
        if not self._read_feedback_alive(lifecycle):
            return
        if devices is None:
            try:
                devices = await self._bus.get_all()
            except (TimeoutError, asyncio.TimeoutError) as error:
                # Type only the scoped READ boundary. The session coordinator may
                # grant one retry without also swallowing MQTT publish or desired
                # write timeouts from the rest of this method.
                raise HotPollReadTimeout("hot poll bus read timed out") from error
            self._beat()
        mesh_read = self._count_mesh_read(self._settle_mesh_read(devices))
        if self._mesh_acquire_pending and mesh_read is not None:
            # Acquisition ran during withdrawal. Complete its discovery and
            # subscriptions with this shared read, without another bus request.
            try:
                await self._reconcile_devices(
                    [d for d in devices if self._included(d)], lifecycle, mesh_read
                )
            except CommandSubscribeError:
                logger.warning("mesh acquisition subscription failed, retrying next pass")
            return
        devices = self._mesh_reserved_observations(devices)
        if not self._read_feedback_alive(lifecycle):
            return
        self._observe_privacy_snapshot(devices)
        for device in devices:
            # Same scope filter as reconcile: the shared get_all returns every
            # bus device, including the other bridge's.
            if not self._included(device):
                continue
            if not self._mesh_delivery_current(device):
                continue
            if not entities_for(device, self._panel) and not self._is_mesh_monitor(device):
                continue
            if self._stale_mesh_capture(device):
                continue
            observed = self._derived(device)
            device = self._remember_native_observation(observed)
            self._mesh.observe(device)
            fields = self._payload_fields(device)
            if fields:
                await self._publish_state(device, fields, force=False)
                if not self._read_feedback_alive(lifecycle):
                    return
        if self._read_feedback_alive(lifecycle):
            self._finish_mesh_read(mesh_read)
            await asyncio.sleep(0)
            if self._read_feedback_alive(lifecycle):
                await self._enforce_desired(devices)

    def _motion_default_wants(self, device: BrilliantDevice) -> dict[str, str]:
        """Config-driven motion defaults for *device*, overlaid under recorded intent.

        Never persisted: they are configuration, not user intent, so unsetting
        the env vars stops asserting them. Scoring is only turned off on a switch
        whose observed thresholds are already calibrated — an uncalibrated switch
        with scoring off would have its motion gated off for good.
        """
        defaults: dict[str, str] = {}
        variables = device.variables
        if self._motion_default_high_threshold is not None and "motion_high_threshold" in variables:
            defaults["motion_high_threshold"] = str(self._motion_default_high_threshold)
        if self._motion_default_low_threshold is not None and "motion_low_threshold" in variables:
            defaults["motion_low_threshold"] = str(self._motion_default_low_threshold)
        if (
            self._motion_native_passthrough
            and "enable_motion_score" in variables
            and has_calibrated_motion_thresholds(device)
        ):
            defaults["enable_motion_score"] = "0"
        return defaults

    async def _enforce_desired(self, devices: list[BrilliantDevice]) -> None:
        """Re-assert drifted reconciled vars (firmware reverts the enable flags).

        Per peripheral, batch every drifted desired var into ONE set_variables
        call (avoids the same-peripheral rapid-write race). Rate-limit per
        (pid, var) and cap the number of peripherals written per tick so a fleet
        of drifted devices ramps gently instead of bursting the Thrift bus.
        """
        if self._desired is None:
            return
        lifecycle = self._wired_lifecycle
        now = self._clock()
        writes = 0
        for device in devices:
            if not self._feedback_alive(lifecycle):
                return
            if not self._included(device):
                continue
            if not self._mesh_capture_current(device):
                continue
            wanted = {
                **self._motion_default_wants(device),
                **self._desired.wanted(device.peripheral_id),
            }
            if not wanted:
                continue
            drifted: list[VarSet] = []
            for var, want in wanted.items():
                if (
                    self.screen is not None
                    and screen_variable(device, var)
                    and not self.screen.allows(device, var)
                ):
                    continue
                cur = device.variables.get(var)
                if cur is None:
                    key = (device.peripheral_id, var)
                    if key not in self._missing_var_logged:
                        self._missing_var_logged.add(key)
                        logger.debug(
                            "reconcile-desired: %s does not expose %s; will not re-assert it",
                            device.peripheral_id,
                            var,
                        )
                    continue
                if str(cur.value) == str(want):
                    continue
                key = (device.peripheral_id, var)
                last = self._last_reassert.get(key)
                interval = self._reassert_retry_interval_s.get(key, self._reconcile_min_interval_s)
                if last is not None and (now - last) < interval:
                    continue
                drifted.append(VarSet(var, want))
            if not drifted:
                continue
            if writes >= self._reconcile_max_writes_per_tick:
                return
            # Global min-spacing bounds the write rate across ticks, independent
            # of the poll cadence. A single tick writes at most one peripheral
            # when spacing > 0; the rest catch up on subsequent ticks.
            # NOTE: the per-(pid,var) rate-limit (_last_reassert / min_interval_s)
            # provides round-robin fairness across peripherals over time; keep
            # reconcile_min_interval_s > 0 (the default 60 s) to preserve this.
            # Fairness bound: the scan restarts from devices[0] each tick, so
            # with more than ~min_interval_s / poll-cadence peripherals drifting
            # PERSISTENTLY (~30 at defaults — only plausible with a frozen
            # get_all mirror) the head devices re-enter their windows before the
            # tail is reached; the stale-stream watchdog rebuild is the backstop
            # in that regime.
            if (
                self._throttle.last_ts is not None
                and (now - self._throttle.last_ts) < self._reconcile_min_write_spacing_s
            ):
                return
            # Mark both the per-var rate-limit window and the global
            # write-spacing window BEFORE the write attempt.  A failed write
            # still consumes both — intentional: a persistently-failing
            # peripheral or bus is not hammered on every tick, and the spacing
            # window is anchored to the tick's `now` (not a post-await clock
            # read) so the check `(now - _throttle.last_ts) < spacing` stays
            # non-negative and behaves correctly.
            for vs in drifted:
                self._last_reassert[(device.peripheral_id, vs.name)] = now
            self._throttle.last_ts = now
            writes += 1
            generation = self._command_generation.get(device.peripheral_id)
            try:
                if self.screen is not None and any(
                    screen_variable(device, item.name) for item in drifted
                ):
                    if not await self.screen.write_native(device, drifted, WriteClass.MAINTENANCE):
                        continue
                else:
                    await self._bus.set_variables(
                        device.device_id,
                        device.peripheral_id,
                        drifted,
                        write_class=WriteClass.MAINTENANCE,
                    )
                if not self._feedback_alive(lifecycle):
                    return
            except WriteCancelled:
                # Keep desired state and retry timing; skip the unconfirmed echo.
                # A genuine Task.cancel() raises the base CancelledError and escapes.
                logger.debug(
                    "reconcile-desired write superseded internally for %s/%s; continuing",
                    device.device_id,
                    device.peripheral_id,
                )
                continue
            except Exception:
                if device.device_id == _MESH_DEVICE_ID and (
                    not self._mesh.feedback_enabled
                    or not self._included(device)
                    or not self._mesh_capture_current(device)
                    or self._command_generation.get(device.peripheral_id) != generation
                ):
                    continue
                for vs in drifted:
                    key = (device.peripheral_id, vs.name)
                    interval = self._reassert_retry_interval_s.get(
                        key, self._reconcile_min_interval_s
                    )
                    self._reassert_retry_interval_s[key] = min(interval * 2.0, 300.0)
                logger.exception(
                    "reconcile-desired write failed for %s/%s; continuing",
                    device.device_id,
                    device.peripheral_id,
                )
                continue
            if device.device_id == _MESH_DEVICE_ID and (
                not self._mesh.feedback_enabled
                or not self._included(device)
                or not self._mesh_capture_current(device)
                or self._command_generation.get(device.peripheral_id) != generation
            ):
                continue
            for vs in drifted:
                self._reassert_retry_interval_s.pop((device.peripheral_id, vs.name), None)
            if not self._mesh_binding_current(device, generation):
                continue
            logger.info(
                "reconcile-desired %s/%s: %s",
                device.device_id,
                device.peripheral_id,
                {vs.name: vs.value for vs in drifted},
            )
            try:
                # Echo like the command path does: without it, HA shows the
                # firmware's reverted value until the next poll — a phantom
                # OFF blip in history/automations on every revert cycle.
                await self._echo_state(device.peripheral_id, drifted)
            except Exception:
                logger.exception(
                    "reconcile-desired echo failed for %s/%s; continuing",
                    device.device_id,
                    device.peripheral_id,
                )

    async def _publish_state(
        self,
        device: BrilliantDevice,
        fields: dict[str, object],
        *,
        force: bool,
    ) -> None:
        """Publish *device*'s shared state payload through the diff cache.

        Skips serialization when the projected fields match, then preserves
        the wire-payload comparison for publish parity. *force* bypasses both
        checks for reconcile's level-triggered repair.

        The pending-mesh overlay is applied BEFORE either cache, so every
        publish path — echo, push, poll, and forced reconcile alike — holds
        `state: null` while a mesh write awaits confirmation.

        The caches commit only AFTER the broker accepted the publish: a failed
        publish must not leave them claiming the wire carries this payload, or
        every identical next tick would be diff-suppressed and the retained
        topic would stay stale until the value changed again.
        """
        peripheral_id = device.peripheral_id
        if (
            self.screen is not None
            and device.device_id != _MESH_DEVICE_ID
            and device.kind in SCREEN_VARS
        ):
            await self.screen.publish_native(peripheral_id, force=force)
            return
        wired_primary = self._is_wired_primary(device)
        if wired_primary and (not self._wired_feedback_enabled or not self._included(device)):
            return
        if wired_primary:
            await self._publish_wired_slot(peripheral_id, force=force)
            return
        if self._is_mesh_monitor(device) and peripheral_id not in self._mesh_primary_cleared:
            if not await self._mesh_broker_operation(
                device, lambda: self._clear_mesh_primary(device), cleanup=True
            ) or not self._mesh_delivery_current(device):
                return
        fields = self._mesh.project(peripheral_id, fields)
        mesh_feedback = device.device_id == _MESH_DEVICE_ID
        if mesh_feedback:
            if not self._mesh.feedback_enabled or not self._included(device):
                return
            if not self._mesh_capture_current(device):
                # Expiry during reconnect must replace pending with unknown.
                # No stale primary value, route or native admission is restored.
                if (
                    self._mesh.confirm_tasks_view.get(peripheral_id) is not asyncio.current_task()
                    or fields.get("mesh_write_status") != "unconfirmed"
                    or fields.get("state") is not None
                    or peripheral_id in self._retiring_mesh_ids()
                ):
                    return
        # Accepted parity exception: dict equality treats numerically-equal
        # values as equal (-0.0 == 0.0, 1 == 1.0), so such a re-rendering keeps
        # the older wire bytes. Every payload key's TYPE is static per spec
        # (mapping._render_aux), so no HA-observable state can be suppressed.
        if not force and self._last_state_fields.get(peripheral_id) == fields:
            return
        payload = _encode_fields(fields)
        if not force and self._last_state_payload.get(peripheral_id) == payload:
            # Equivalent re-rendering: adopt the new projection, keep the wire.
            self._last_state_fields[peripheral_id] = fields
            return
        logger.debug("state publish for %s%s", peripheral_id, " (forced)" if force else "")
        if mesh_feedback:
            generation, mesh_record = self._mesh.feedback_owner(peripheral_id)
            cancelled_name = f"brilliant-mqtt-cancelled-mesh-state-{peripheral_id}"
            while (previous := self._mesh_task(cancelled_name)) is not None:
                await asyncio.wait((previous,))
                if not self._mesh_delivery_current(device) or not self._mesh.owns(
                    peripheral_id, generation, mesh_record
                ):
                    return
            task = asyncio.create_task(
                self._publish_mesh_feedback(device, fields, payload, generation, mesh_record),
                name=f"brilliant-mqtt-mesh-feedback-{peripheral_id}",
            )
            self._mesh_feedback_tasks[task] = peripheral_id

            def completed(child: asyncio.Task[None]) -> None:
                self._mesh_feedback_tasks.pop(child, None)
                if not child.cancelled():
                    child.exception()

            task.add_done_callback(completed)
            if self._mesh.confirm_tasks_view.get(peripheral_id) is asyncio.current_task():
                # The confirmation timer owns this publication. Join it directly
                # so its completion and registry cleanup stay together.
                try:
                    await task
                except asyncio.CancelledError:
                    if self._mesh.owns(peripheral_id, generation, mesh_record):
                        raise
                return
            try:
                # A revocation may cancel the child in the same loop turn
                # as the caller. Only the latter cancels this independent wait.
                await asyncio.wait((task,))
            except asyncio.CancelledError:
                task.set_name(cancelled_name)
                task.cancel()
                raise
            if task.cancelled():
                # Only this publication was revoked, not its caller. Its caches
                # are already dropped, so the next pass republishes. Raising
                # here would cancel the shared poll loop and end the agent.
                return
            task.result()
            return
        await self._async_publish_retained(
            state_topic(self._panel, peripheral_id),
            payload,
        )
        self._last_state_fields[peripheral_id] = fields
        self._last_state_payload[peripheral_id] = payload

    def _sync_wired_timer(self, peripheral_id: str, slot: _WiredSlot) -> None:
        deadline = timer_deadline(slot.record)
        if deadline == slot.timer_at and slot.timer is not None and not slot.timer.done():
            return
        prior = slot.timer
        if prior is not None and prior is not asyncio.current_task():
            prior.cancel()
        slot.timer = None
        slot.timer_at = deadline
        if deadline is not None and self._wired_feedback_enabled:
            slot.timer = asyncio.create_task(self._wired_expire(peripheral_id, slot, deadline))

    async def _wired_expire(self, peripheral_id: str, slot: _WiredSlot, deadline: float) -> None:
        await self._sleep(max(0.0, deadline - self._clock()))
        if self._wired.get(peripheral_id) is not slot or not self._wired_feedback_enabled:
            return
        if slot.record.deadline_at != deadline:
            return
        self._wired_event(peripheral_id, Expire(self._clock()))
        try:
            await self._republish_snapshot(peripheral_id, force=True)
        except Exception as error:
            logger.warning("WIRED_PUBLISH_FAILED %s", type(error).__name__)

    async def _publish_wired_slot(self, peripheral_id: str, *, force: bool) -> None:
        slot = self._wired.get(peripheral_id)
        if slot is None or slot.record.closed or not self._wired_feedback_enabled:
            return
        slot.dirty = True
        slot.force |= force
        if slot.publisher is not None and not slot.publisher.done():
            return
        first: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        slot.publisher = asyncio.create_task(self._run_wired_publisher(peripheral_id, slot, first))

        def settle_if_never_started(_task: asyncio.Task[None]) -> None:
            if not first.done():
                first.set_result(None)

        slot.publisher.add_done_callback(settle_if_never_started)
        await asyncio.shield(first)

    async def _run_wired_publisher(
        self, peripheral_id: str, slot: _WiredSlot, first: asyncio.Future[None]
    ) -> None:
        def complete_first() -> None:
            if not first.done():
                first.set_result(None)

        try:
            while slot.dirty and self._wired.get(peripheral_id) is slot:
                if slot.record.closed or not self._wired_feedback_enabled:
                    return
                slot.dirty = False
                force = slot.force
                slot.force = False
                rendered = render_wired(slot.record)
                if rendered is None or not rendered.fields:
                    complete_first()
                    continue
                fields = rendered.fields
                if (
                    not force
                    and not slot.record.native_debt
                    and self._last_state_fields.get(peripheral_id) == fields
                ):
                    complete_first()
                    continue
                payload = _encode_fields(fields)
                revision = slot.record.revision
                debt_epoch = slot.record.native_debt_epoch
                try:
                    await self._async_publish_retained(
                        state_topic(self._panel, peripheral_id), payload
                    )
                except asyncio.CancelledError:
                    # MQTT may have accepted the bytes before local cancellation.
                    self._last_state_fields.pop(peripheral_id, None)
                    self._last_state_payload.pop(peripheral_id, None)
                    if slot.record.closed or not self._wired_feedback_enabled:
                        raise
                    slot.dirty = True
                    continue
                except Exception as error:
                    self._last_state_fields.pop(peripheral_id, None)
                    self._last_state_payload.pop(peripheral_id, None)
                    if self._wired.get(peripheral_id) is slot:
                        slot.record = reduce_wired(
                            slot.record, PublishFailed(revision, rendered.native)
                        ).record
                    logger.warning("WIRED_PUBLISH_FAILED %s", type(error).__name__)
                    if slot.dirty:
                        continue
                    return
                finally:
                    complete_first()
                if self._wired.get(peripheral_id) is not slot or slot.record.closed:
                    return
                transition = reduce_wired(
                    slot.record,
                    PublishAccepted(revision, rendered.native, debt_epoch=debt_epoch),
                )
                slot.record = transition.record
                self._last_state_fields[peripheral_id] = fields
                self._last_state_payload[peripheral_id] = payload
                self._sync_wired_timer(peripheral_id, slot)
                if transition.effects.publish or slot.record.revision != revision:
                    # Accepted old bytes still need a current retained publication.
                    slot.dirty = True
        except Exception as error:
            logger.warning("WIRED_PUBLISH_FAILED %s", type(error).__name__)
        finally:
            complete_first()

    async def shutdown_wired_feedback(self) -> None:
        """Terminally retire wired work and join its one timer/publisher per load."""
        self._privacy_off = False
        self._wired_feedback_enabled = False
        self._wired_lifecycle += 1
        slots = list(self._wired.values())
        tasks: list[asyncio.Task[None]] = []
        for slot in slots:
            slot.record = reduce_wired(slot.record, Shutdown()).record
            for task in (slot.timer, slot.publisher):
                if task is not None:
                    task.cancel()
                    tasks.append(task)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._wired.clear()

    async def _publish_mesh_feedback(
        self,
        device: BrilliantDevice,
        fields: dict[str, object],
        payload: str,
        generation: int,
        record: PendingMeshWrite | None,
    ) -> None:
        peripheral_id = device.peripheral_id
        if not self._mesh.owns(peripheral_id, generation, record) or not self._included(device):
            return
        await self._async_publish_retained(state_topic(self._panel, peripheral_id), payload)
        if self._mesh.owns(peripheral_id, generation, record):
            self._last_state_fields[peripheral_id] = fields
            self._last_state_payload[peripheral_id] = payload

    def _revoke_mesh_publications(self, peripheral_id: str) -> None:
        """Before a feedback change: cancel the load's in-flight feedback publishes."""
        for task, pid in self._mesh_feedback_tasks.items():
            if (
                pid == peripheral_id
                and not task.get_name().startswith("brilliant-mqtt-mesh-broker-")
                and task.cancel()
            ):
                # Bytes may already be retained before local completion/cache commit.
                # The next publish must repair that uncertain broker state.
                self._last_state_fields.pop(peripheral_id, None)
                self._last_state_payload.pop(peripheral_id, None)

    async def shutdown_mesh_feedback(self) -> None:
        """Final mesh shutdown joins withdrawal before the shared adapters close."""
        self._mesh_acquire_pending = False
        if self._panel == _MESH_PANEL:
            self._mesh_shutdown = True
            task = self._mesh_task("brilliant-mqtt-mesh-withdraw")
            if task is None:
                self._mesh.revoke_feedback()
                self._wired_lifecycle += 1
                self._mesh_disabled = True
                self._mesh_read = None
                self._mesh_empty_ok = False
                self._mesh_pending_bindings.clear()
                self._mesh_invalid_through = max(
                    self._mesh_invalid_through, self._bus.capture_sequence
                )
                self._decide_mesh_availability(revoke=True)
                task = self._start_mesh_teardown(None)
            await asyncio.shield(task)
        else:
            await self._shutdown_mesh_feedback()

    async def _shutdown_mesh_feedback(self) -> None:
        if self._mesh.feedback_enabled:
            self._mesh.revoke_feedback()
        current = asyncio.current_task()
        tasks = [
            task
            for task in self._mesh_feedback_tasks
            if task is not current and task.get_name() != "brilliant-mqtt-mesh-withdraw"
        ]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        # Cancelled retirement retains cleanup debt in its device/task slot,
        # just like a failed unsubscribe. Other joined cancellations can go.
        for task in tasks:
            if task.cancelled() and (
                not task.get_name().startswith("brilliant-mqtt-mesh-retire-")
                or self._mesh_feedback_tasks.get(task) not in self._devices
            ):
                self._mesh_feedback_tasks.pop(task, None)

    async def _async_publish_retained(self, topic: str, payload: str) -> None:
        """Publish through the panel ledger, or directly for the mesh bridge."""
        if self._owned_topics is None:
            await self._mqtt.publish(topic, payload, retain=True)
            return
        await self._owned_topics.async_publish(self._mqtt, topic, payload)

    async def _on_change(self, device: BrilliantDevice) -> None:
        """Handle a bus change event: update stored snapshot and re-publish state."""
        # The shared-bus fan-out delivers every device's changes to every
        # bridge — an out-of-scope device must not even be snapshotted.
        if not self._included(device):
            return
        if device.device_id == _MESH_DEVICE_ID and device.capture_provenance is None:
            self._on_mesh_inventory(MeshInventory(0))
        if not self._mesh_capture_current(device):
            return
        native_observation = device
        if device.device_id == _MESH_DEVICE_ID and not (
            device.capture_complete or device.capture_binding_reported
        ):
            previous = self._devices.get(device.peripheral_id)
            if previous is None or previous.device_id != device.device_id:
                return
            # Copied mirror entries may refresh values and names, but membership,
            # writability and brightness scaling require positive binding evidence.
            variables = {}
            for name, variable in previous.variables.items():
                current = device.variables.get(name, variable)
                if name in ("dimmable", "max_intensity_value"):
                    current = variable
                elif current.externally_settable != variable.externally_settable:
                    current = replace(current, externally_settable=variable.externally_settable)
                variables[name] = current
            device = replace(
                device,
                kind=previous.kind,
                peripheral_type=previous.peripheral_type,
                variables=variables,
                capture_unknown=(device.capture_unknown - {"dimmable"})
                | (previous.capture_unknown & {"dimmable"}),
            )
        if self._wired_feedback_enabled:
            self._observe_privacy(device)
        if self._is_wired_primary(device) and not self._wired_feedback_enabled:
            return

        # Discovery/subscribe is reconcile-only by design: a change event for a
        # never-reconciled peripheral publishes state HA ignores until the
        # periodic resync re-runs reconcile and closes the gap.
        descriptors = entities_for(device, self._panel)
        if not descriptors and not self._is_mesh_monitor(device):
            self._remember_device(device)
            return

        if self._stale_mesh_capture(device):
            return
        observed = self._derived(device)
        device = self._remember_native_observation(observed)
        # Cached membership may retain missing values for authority/display.
        # Pending writes consume only values present in this native capture.
        self._mesh.observe(native_observation if device.device_id == _MESH_DEVICE_ID else device)

        fields = self._payload_fields(device)
        if fields:
            await self._publish_state(device, fields, force=False)

    async def _on_command(self, topic: str, payload: str) -> None:
        """Handle an inbound MQTT command: translate and write to the bus.

        Two paths: the PRIMARY JSON light/switch topic (descriptor None) uses the
        full :func:`translate_command` JSON path; each aux topic (descriptor set)
        uses :func:`translate_aux` on its single command variable.
        """
        route = self._by_cmd_topic.get(topic)
        if route is None:
            logger.debug("COMMAND_ROUTE_UNKNOWN")
            return
        peripheral_id, descriptor = route
        device = self._devices.get(peripheral_id)
        if device is not None and device.device_id == _MESH_DEVICE_ID:
            # Registered topics include cleanup obligations after lost ACKs.
            # Dispatch only commands still exposed by the current member.
            if topic not in self._subscribed or not any(
                self._command_topic_for(peripheral_id, d) == topic
                for d in entities_for(device, self._panel)
            ):
                return

        if descriptor is None:
            await self._handle_primary_command(topic, peripheral_id, payload)
        else:
            await self._handle_aux_command(topic, peripheral_id, descriptor, payload)

    async def _handle_primary_command(self, topic: str, peripheral_id: str, payload: str) -> None:
        """PRIMARY JSON light/switch path (unchanged behaviour)."""
        try:
            parsed = json.loads(payload)
        except (json.JSONDecodeError, ValueError):
            logger.debug("COMMAND_JSON_INVALID")
            return

        if not isinstance(parsed, dict):
            logger.debug("COMMAND_OBJECT_INVALID")
            return

        device = self._devices.get(peripheral_id)
        if device is None:
            logger.debug("COMMAND_DEVICE_UNKNOWN")
            return
        if self._is_wired_primary(device) and not self._wired_feedback_enabled:
            return

        sets: list[VarSet] = translate_command(device, parsed)
        if sets:
            route = self._by_cmd_topic.get(topic)
            target = (device.device_id, device.peripheral_id)
            translation = (device.kind, device.is_dimmable, device.max_intensity)
            generation = self._command_generation.setdefault(peripheral_id, 0)

            def decode(new_payload: str) -> list[VarSet]:
                current = self._devices.get(peripheral_id)
                if (
                    self._command_generation.get(peripheral_id) != generation
                    or self._by_cmd_topic.get(topic) != route
                    or current is None
                    or (current.device_id, current.peripheral_id) != target
                    or (current.kind, current.is_dimmable, current.max_intensity) != translation
                ):
                    return []
                try:
                    value = json.loads(new_payload)
                except (json.JSONDecodeError, ValueError):
                    return []
                return translate_command(current, value) if isinstance(value, dict) else []

            logger.info("COMMAND_ACCEPTED")
            if device.device_id == _MESH_DEVICE_ID:
                # Mesh primaries: no optimistic echo — observation-confirmed
                # write with a pending-visible (state: null) window instead.
                await self._write_mesh_primary(device, peripheral_id, sets, decode=decode)
                return
            if peripheral_id not in self._wired or self._wired[peripheral_id].record.native is None:
                self._wired_event(peripheral_id, Capture(device))
            slot = self._wired_event(
                peripheral_id, Begin(tuple((item.name, item.value) for item in sets))
            )
            attempt_generation = slot.record.generation

            def on_issued(provenance: CaptureProvenance) -> None:
                if self._wired.get(peripheral_id) is slot:
                    self._wired_event(
                        peripheral_id,
                        Issue(
                            attempt_generation,
                            provenance.field_eras,
                            provenance.issued_values,
                        ),
                    )

            try:
                result = await self._write_command(
                    device,
                    peripheral_id,
                    sets,
                    decode,
                    on_issued=on_issued,
                )
            except BaseException:
                if self._wired.get(peripheral_id) is slot:
                    self._wired_event(
                        peripheral_id,
                        Outcome(attempt_generation, "failed", self._clock(), self._wall_clock()),
                    )
                    try:
                        await self._republish_snapshot(peripheral_id, force=True)
                    except Exception as error:
                        logger.warning("WIRED_PUBLISH_FAILED %s", type(error).__name__)
                raise
            if self._wired.get(peripheral_id) is not slot:
                return
            if isinstance(result, Superseded):
                self._wired_event(
                    peripheral_id,
                    Outcome(attempt_generation, "superseded", self._clock(), self._wall_clock()),
                )
                return
            self._wired_event(
                peripheral_id,
                Outcome(attempt_generation, "success", self._clock(), self._wall_clock()),
            )
            await self._republish_snapshot(peripheral_id, force=False)

    async def _handle_aux_command(
        self, topic: str, peripheral_id: str, d: EntityDescriptor, payload: str
    ) -> None:
        """Aux switch/number/button path: a single variable write via translate_aux."""
        if d.command_var is None:
            # Defensive: only descriptors with a command_var are registered here.
            return
        value = translate_aux(payload, d.value_kind, d.invert, d.min_value, d.max_value)
        if value is None:
            logger.debug("aux command on %s (%r) did not translate; ignoring", topic, payload)
            return
        if self._desired is not None and d.command_var in RECONCILED_VARS:
            self._desired.record(peripheral_id, d.command_var, value)
        device = self._devices.get(peripheral_id)
        if device is None:
            # Without a snapshot we cannot know which bus device owns the
            # peripheral, so the write cannot be routed — mirror the primary
            # path's unknown-peripheral guard.
            logger.debug("aux command for unknown peripheral %s; ignoring", peripheral_id)
            return
        if self._is_wired_primary(device) and not self._wired_feedback_enabled:
            return
        logger.info("aux command %s -> %s: %s=%s", topic, peripheral_id, d.command_var, value)
        sets = [VarSet(d.command_var, value)]
        route = self._by_cmd_topic.get(topic)
        target = (device.device_id, device.peripheral_id)
        generation = self._command_generation.setdefault(peripheral_id, 0)

        def decode(new_payload: str) -> list[VarSet]:
            current = self._devices.get(peripheral_id)
            if (
                self._command_generation.get(peripheral_id) != generation
                or self._by_cmd_topic.get(topic) != route
                or current is None
                or (current.device_id, current.peripheral_id) != target
            ):
                return []
            value = translate_aux(new_payload, d.value_kind, d.invert, d.min_value, d.max_value)
            return [VarSet(d.command_var, value)] if value is not None and d.command_var else []

        result = await self._write_command(
            device, peripheral_id, sets, decode if d.component == "number" else None
        )
        if isinstance(result, Superseded):
            return
        if not self._mesh_binding_current(device, generation):
            return
        await self._echo_state(peripheral_id, sets)

    async def _write_command(
        self,
        device: BrilliantDevice,
        peripheral_id: str,
        sets: list[VarSet],
        decode: Callable[[str], list[VarSet]] | None,
        *,
        on_issued: Callable[[CaptureProvenance], None] | None = None,
        carrier: _TicketCarrier | None = None,
    ) -> WriteResult:
        admission = command_admission.get() if decode is not None else None
        write_class = WriteClass.INTERACTIVE_LATEST if decode else WriteClass.INTERACTIVE_FIFO
        reused_ticket = False
        if admission is not None and decode is not None:
            hook = admission.try_supersede
            if isinstance(hook, _CommandSupersession):
                # Re-handle of a folded write reusing the same ticket. Adoption
                # still settles the accepted replacement; the hook cannot refresh
                # the ticket's binding after a fold/rebinding race.
                reused_ticket = True
                hook.enabled &= hook.generation == self._command_generation.get(peripheral_id)
            elif hook is None:

                def supersede(payload: str) -> bool:
                    replacement = decode(payload)
                    return bool(replacement) and self._bus.try_supersede(
                        admission.ticket, replacement
                    )

                admission.try_supersede = _CommandSupersession(
                    self._command_generation[peripheral_id], supersede
                )
        ticket = admission.ticket if admission is not None else None
        if ticket is None and (on_issued is not None or carrier is not None):
            ticket = AdmissionTicket()
        if ticket is not None and on_issued is not None:
            ticket.set_issue_callback(on_issued)
        if carrier is not None:
            carrier.ticket = ticket
        try:
            return await self._bus.set_variables(
                device.device_id,
                peripheral_id,
                sets,
                write_class=write_class,
                ticket=ticket,
            )
        except TicketAdoptionError:
            if not reused_ticket or ticket is None:
                raise
            # Re-handling a folded write after a mid-burst re-type: the target's
            # translation/route rebound since the fold, so the reused ticket
            # still carries the payload translated against the OLD snapshot and
            # the bus rejected adoption of the freshly-decoded NEWEST value
            # (#149). Without recovery the worker's cancel_waiting() then drops
            # the folded write and the newest interactive intent is silently
            # lost. Abandon the stale waiting write and re-issue the newest value
            # on a FRESH ticket so it still reaches the bus — and, while the
            # stale write is still WAITING, only the newest: cancel_waiting()
            # tombstones the stale intermediate so it is never issued ahead of it
            # (D12/#150 retain-position ordering).
            #
            # Known limitation (inherent, accepted): cancel_waiting() can only
            # tombstone a write that has NOT been issued. If the folded write
            # already acquired the device lock in the fold->re-handle gap
            # (admission.issued is True), cancel_waiting() no-ops (bus
            # _cancel_waiting only cancels a not-yet-issued write) and the
            # already-issued stale value cannot be retracted — the observed
            # native sequence is then [stale, newest] rather than [newest]. This
            # is still a strict improvement over the pre-fix behaviour (which
            # left the STALE value as the FINAL state and lost the newest): the
            # newest re-issue here still wins as the FINAL state. Removing the
            # residual would require PREEMPTING an already-issued RPC — forbidden
            # by the per-device single-native-writer contract (#72) — or
            # reintroducing the wrong-final-value bug, so it is left as-is.
            ticket.cancel_waiting()
            # The abandoned ticket's outcome must never settle the re-issue.
            ticket.clear_settle_callback()
            fresh_ticket = (
                AdmissionTicket() if on_issued is not None or carrier is not None else None
            )
            if fresh_ticket is not None and on_issued is not None:
                fresh_ticket.set_issue_callback(on_issued)
            if carrier is not None:
                carrier.ticket = fresh_ticket
            return await self._bus.set_variables(
                device.device_id,
                peripheral_id,
                sets,
                write_class=write_class,
                ticket=fresh_ticket,
            )

    async def _write_mesh_primary(
        self,
        device: BrilliantDevice,
        peripheral_id: str,
        sets: list[VarSet],
        *,
        decode: Callable[[str], list[VarSet]] | None = None,
    ) -> None:
        """Mesh primary write with observation-confirmed publication (#46/#47).

        A mesh ``set_variables`` can be RPC-accepted yet never actuate: the BLE
        layer drops it silently and the notification-fed mirror carries the
        accepted value until the backend reconciles (75.2s observed maximum) —
        so a matching observation proves nothing, while a CONTRADICTING one
        proves failure. Until the :class:`MeshPending` resolver settles the
        write, every publish for the peripheral holds ``state: null`` (HA
        `unknown`); aux keys keep their live values throughout (a null aux key
        would render as a false OFF through the aux value templates — exactly
        the defect this exists to eliminate).

        A write still running at the caller deadline is unresolved (#225): the
        settle callback goes on the ticket that actually carried it, AFTER the
        call, and its late outcome decides the pending record.
        """
        # Generation bump AND old-pending revocation FIRST, before any await.
        generation = self._mesh.begin(peripheral_id)
        carrier = _TicketCarrier()
        rpc_unresolved = False
        failure = False
        try:
            result = await self._write_command(device, peripheral_id, sets, decode, carrier=carrier)
            if isinstance(result, Superseded):
                return
            receipt: str | None = result
        except (asyncio.TimeoutError, TimeoutError):
            # Both classes: they are distinct on the panel's Python 3.10, and
            # the bus adapter raises the asyncio one while the panel lib's own
            # "No response received!" is the builtin.
            if not self._mesh.is_current(peripheral_id, generation):
                raise
            # An UNSETTLED ticket is the genuine caller-deadline detach: the
            # RPC keeps running in the adapter and may still actuate. A fast
            # native timeout has already settled and resolves by observation.
            ticket = carrier.ticket
            rpc_unresolved = ticket is not None and not ticket.settled
            logger.warning(
                "mesh write for %s/%s unresolved at the caller deadline; holding state "
                "unknown until %s settles it",
                device.device_id,
                peripheral_id,
                "the detached RPC" if rpc_unresolved else "an observation",
            )
            settled_outcome = None if ticket is None else ticket.settled_outcome
            failure = isinstance(settled_outcome, BaseException) and not isinstance(
                settled_outcome, (asyncio.TimeoutError, TimeoutError, asyncio.CancelledError)
            )
            receipt = settled_outcome if isinstance(settled_outcome, str) else None
        except Exception:
            if not self._mesh.is_current(peripheral_id, generation):
                # Superseded mid-flight — the newer command owns the pending
                # state now; surface the failure through the command lane only.
                raise
            # Mode A (bounded write failure): force the last observed snapshot
            # back out past every cache.
            logger.warning(
                "mesh write failed for %s/%s; republishing last observed state",
                device.device_id,
                peripheral_id,
                exc_info=True,
            )
            failure = True
            receipt = None

        issued = None if carrier.ticket is None else carrier.ticket.issued_at
        if issued is not None and issued.source_generation != self._bus.capture_generation:
            if self._mesh.is_current(peripheral_id, generation):
                self._mesh.set_feedback(peripheral_id, None)
                latest = self._devices.get(peripheral_id)
                capture = latest.capture_provenance if latest is not None else None
                if (
                    capture is not None
                    and capture.source_generation == self._bus.capture_generation
                ):
                    await self._republish_snapshot(peripheral_id, force=False)
            return
        if failure:
            await self._mesh.publish_failure(peripheral_id, generation)
            return

        pending = self._mesh.arm(
            peripheral_id,
            generation,
            {s.name: s.value for s in sets},
            receipt,
            rpc_unresolved=rpc_unresolved,
            accepted_at=None if carrier.ticket is None else carrier.ticket.accepted_at,
        )
        if pending is None:
            return
        if pending.accepted_at is not None:
            # A push may have arrived after native acceptance but before the
            # waiter resumed. observe checks the native capture boundary.
            latest = self._devices.get(peripheral_id)
            if latest is not None and latest.capture_provenance is not None:
                self._mesh.observe(latest)
        if rpc_unresolved and carrier.ticket is not None:
            ticket = carrier.ticket
            ticket.set_settle_callback(
                lambda outcome: self._mesh.on_rpc_settled(
                    peripheral_id, pending, outcome, accepted_at=ticket.accepted_at
                )
            )
        await self._republish_snapshot(peripheral_id, force=False)

    async def _republish_snapshot(self, peripheral_id: str, *, force: bool) -> None:
        """Publish the stored snapshot's current payload (no-op without one)."""
        device = self._devices.get(peripheral_id)
        if device is None:
            return
        fields = self._payload_fields(device)
        if fields:
            await self._publish_state(device, fields, force=force)

    async def _echo_state(self, peripheral_id: str, sets: list[VarSet]) -> None:
        """Optimistically fold written VarSets into the snapshot and republish state.

        The bus does not push notifications for some written variables (pilot
        finding 2026-06-12: a muted=1 write succeeded but no notification ever
        arrived), so HA would stay stale until the periodic resync. Echoing the
        commanded values immediately keeps HA in sync; real bus notifications and
        the resync still own externally-caused changes.
        """
        device = self._devices.get(peripheral_id)
        if device is None:
            # Write already happened; nothing to echo without a snapshot.
            return
        if device.device_id == _MESH_DEVICE_ID and (
            not self._mesh.feedback_enabled
            or not self._mesh_can_write(peripheral_id)
            or not self._mesh_capture_current(device)
        ):
            return

        # Build a NEW variables dict — never mutate one a pending callback may share.
        new_vars = dict(device.variables)
        for s in sets:
            old = new_vars.get(s.name)
            settable = old.externally_settable if old is not None else True
            new_vars[s.name] = Variable(s.name, s.value, externally_settable=settable)
        if self._is_wired_primary(device):
            aux = {
                s.name: new_vars[s.name]
                for s in sets
                if s.name not in {"on", "intensity", "max_intensity_value"}
            }
            if aux and self._wired_feedback_enabled:
                if (
                    peripheral_id not in self._wired
                    or self._wired[peripheral_id].record.native is None
                ):
                    self._wired_event(peripheral_id, Capture(device))
                partial = replace(
                    device,
                    variables=aux,
                    capture_provenance=None,
                    capture_complete=False,
                    capture_present=frozenset(aux),
                    capture_unknown=frozenset(),
                )
                self._remember_native_observation(partial)
                await self._publish_wired_slot(peripheral_id, force=False)
            return
        updated = replace(device, variables=new_vars)
        self._remember_device(updated)

        fields = self._payload_fields(updated)
        if fields:
            await self._publish_state(updated, fields, force=False)
