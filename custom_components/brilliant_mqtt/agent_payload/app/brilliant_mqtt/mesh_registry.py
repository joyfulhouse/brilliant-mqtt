"""Loop-owned mesh lifetime and topology admission, before state reduction."""

from __future__ import annotations

import logging
import math
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from types import MappingProxyType

from brilliant_mqtt.mapping import AUX_SPECS
from brilliant_mqtt.mesh_ingress import (
    MESH_RECORD_LIMIT,
    MeshCapture,
    MeshGeneration,
    MeshIngress,
    MeshInventory,
    MeshPeripheralAbsent,
    MeshScopeUnknown,
)
from brilliant_mqtt.mesh_settlement import MeshSettlement
from brilliant_mqtt.mesh_settlement_types import (
    Completion,
    CompletionHold,
    Effect,
    Envelope,
    Event,
    MeshMetadata,
    Observe,
    PeripheralAbsent,
    RetireAbsent,
    Revoke,
    ScopeUnknown,
    SeedBinding,
    Source,
    UpdateMetadata,
    WakePublication,
)
from brilliant_mqtt.model import CaptureProvenance, DeviceKind
from brilliant_mqtt.protocols import MeshBusClient
from brilliant_mqtt.write_admission import AdmissionTicket

_FIELDS = frozenset(spec.var for specs in AUX_SPECS.values() for spec in specs) | frozenset(
    (
        "on",
        "intensity",
        "max_intensity_value",
        "movement_detected",
        "motion_score",
        "enable_motion_score",
        "motion_high_threshold",
        "motion_low_threshold",
        "lux",
    )
)

logger = logging.getLogger(__name__)


@dataclass
class _Binding:
    owner: MeshSettlement
    metadata_sequence: int
    existence_sequence: int


class MeshRegistry:
    """Current bindings and bounded retired absence obligations; no state cache."""

    def __init__(
        self,
        bus: MeshBusClient,
        *,
        clock: Callable[[], float],
        wall_clock: Callable[[], float],
        derive_motion: bool = False,
        motion_hold_s: float = 60,
        native_motion_passthrough: bool = False,
        is_mesh_leader: Callable[[], bool] = lambda: True,
    ) -> None:
        self.bus = bus
        self.clock = clock
        self.wall_clock = wall_clock
        self._derive_motion = derive_motion
        self._motion_hold_s = motion_hold_s
        self._native_motion_passthrough = native_motion_passthrough
        self._is_mesh_leader = is_mesh_leader
        self.enabled = False
        self.disabled = False
        self.inventory_ready = False
        self.inventory_count = 0
        self._inventory_sequence = -1
        self.changed: Callable[[], None] = lambda: None
        self.recovered: Callable[[], None] = lambda: None
        self.retained_ids: Callable[[], frozenset[str]] = frozenset
        self._disposed = False
        self._floor = -1
        self._born_at = 0.0
        self.acquisition: CaptureProvenance | None = None
        self._bindings: dict[str, _Binding] = {}
        self._retired: dict[str, MeshSettlement] = {}
        self.effects: Callable[[MeshSettlement, tuple[Effect, ...]], None] = self._ignore_effects
        self.revoked: Callable[[MeshSettlement], None] = lambda owner: None
        self.removed: Callable[[MeshSettlement], None] = lambda owner: None
        self._remove_sink = bus.register_mesh_sink(
            self.ingest, want_fields=self.want_fields, want_inventory=lambda: self.enabled
        )
        self._remove_guard = bus.register_mesh_write_guard(self._write_allowed)

    @staticmethod
    def _ignore_effects(owner: MeshSettlement, effects: tuple[Effect, ...]) -> None:
        pass

    @property
    def owners(self) -> tuple[MeshSettlement, ...]:
        return tuple(binding.owner for binding in self._bindings.values())

    @property
    def retired(self) -> Mapping[str, MeshSettlement]:
        return MappingProxyType(self._retired)

    def current(self, peripheral_id: str) -> MeshSettlement | None:
        binding = self._bindings.get(peripheral_id)
        return binding.owner if binding is not None else None

    def live(self, owner: MeshSettlement, *, publication: bool = False) -> bool:
        pid = owner.metadata.peripheral_id
        registered = self.current(pid) is owner
        if publication:
            registered |= self._retired.get(pid) is owner
        return (
            self.enabled
            and (not self.disabled or publication and self._retired.get(pid) is owner)
            and registered
            and self.bus.mesh_admission_open
            and self.bus.mesh_owner_live(owner)
        )

    def want_fields(self, peripheral_id: str) -> frozenset[str] | None:
        return _FIELDS if self.enabled and not self.disabled else None

    def acquire(self) -> None:
        if self._disposed:
            raise RuntimeError("mesh registry is disposed")
        if self.enabled:
            return
        boundary = self.bus.reserve_mesh_boundary("acquire")
        self.acquisition = boundary
        self._floor, self._born_at = boundary.sequence, boundary.captured_at
        self.enabled = self.bus.mesh_admission_open
        self.inventory_ready = False
        self.changed()

    def envelope(self, owner: MeshSettlement, boundary: CaptureProvenance) -> Envelope:
        return Envelope(
            owner,
            Source(boundary.incarnation, boundary.origin),
            boundary.source_generation,
            boundary.sequence,
            boundary.captured_at,
            owner.metadata.peripheral_id,
            self.wall_clock() - self.clock() + boundary.captured_at,
        )

    def reserve(self, owner: MeshSettlement, origin: str) -> Envelope | None:
        boundary = self.bus.reserve_mesh_boundary(origin)
        return self.envelope(owner, boundary) if self.live(owner, publication=True) else None

    def dispatch(self, owner: MeshSettlement, event: Event) -> None:
        if self.live(owner, publication=True):
            self.effects(owner, owner.dispatch(event))

    def _write_allowed(self, ticket: AdmissionTicket, peripheral_id: str) -> bool:
        if (
            not self.enabled
            or self.disabled
            or not self.bus.mesh_admission_open
            or not self._is_mesh_leader()
        ):
            return False
        owner = ticket.mesh_owner
        # Resident configuration has no load slot. Load command ingress binds
        # its original owner before this shared adapter guard is reached.
        return owner is None or self.current(peripheral_id) is owner and self.live(owner)

    def _admitted(self, boundary: CaptureProvenance) -> bool:
        return (
            self.enabled
            and self.bus.mesh_admission_open
            and boundary.incarnation == self.bus.capture_source
            and boundary.source_generation == self.bus.capture_generation
            and boundary.sequence > self._floor
            and math.isfinite(boundary.captured_at)
            and boundary.captured_at >= self._born_at
        )

    def ingest(self, event: MeshIngress) -> None:
        boundary = event.provenance
        if isinstance(event, MeshGeneration):
            if self.enabled and boundary.incarnation == self.bus.capture_source:
                self._generation(boundary)
            return
        if not self._admitted(boundary):
            return
        if isinstance(event, MeshCapture):
            self._capture(event)
        elif isinstance(event, MeshScopeUnknown):
            self.bus.advance_mesh_creation_floor(boundary)
            if boundary.sequence > self._inventory_sequence:
                self._inventory_sequence = boundary.sequence
                self.inventory_ready = False
                self.changed()
            for owner in self.owners:
                self.dispatch(owner, ScopeUnknown(self.envelope(owner, boundary)))
        elif isinstance(event, MeshPeripheralAbsent):
            self.bus.advance_mesh_creation_floor(boundary)
            binding = self._bindings.get(event.peripheral_id)
            if binding is not None:
                self._absence(binding, boundary)
        elif isinstance(event, MeshInventory):
            ids = event.peripheral_ids
            current = boundary.sequence > self._inventory_sequence
            if current:
                self._inventory_sequence = boundary.sequence
                self.inventory_count = event.count or len(ids or ())
                # Native returns fence creation, not an otherwise winning count.
                if ids is None:
                    self._disable(boundary)
                    return
            if not current or boundary.sequence < self.bus.mesh_creation_floor:
                if current:
                    supported = event.supported_ids if event.supported_ids is not None else ids
                    self.inventory_ready = (
                        self.inventory_ready
                        and not self.disabled
                        and not self._retired
                        and supported == self._bindings.keys()
                        and all(self.live(owner) for owner in self.owners)
                    )
                    if not self.inventory_ready:
                        self.changed()
                # Readiness/creation may be fenced while independent field
                # omissions still precede their own watermarks on known owners.
                if ids is not None:
                    for pid, binding in tuple(self._bindings.items()):
                        if pid not in ids:
                            self._absence(binding, boundary)
                return
            self.bus.advance_mesh_creation_floor(boundary)
            assert ids is not None
            if (
                len(set(self._bindings) | set(self._retired) | self.retained_ids() | ids)
                > MESH_RECORD_LIMIT
            ):
                self._disable(boundary)
                return
            if self.disabled:
                self.disabled = False
                logger.info("MESH_CAPACITY_RECOVERED count=%d", self.inventory_count)
                self.changed()
                self.recovered()
            self.inventory_ready = True
            for pid, binding in tuple(self._bindings.items()):
                if pid not in ids:
                    self._absence(binding, boundary)

    def _disable(self, boundary: CaptureProvenance) -> None:
        if self.disabled:
            return
        self.disabled = True
        self._inventory_sequence = max(self._inventory_sequence, boundary.sequence)
        self.inventory_ready = False
        logger.warning("MESH_CAPACITY_DISABLED count=%d", self.inventory_count)
        self.bus.revoke_mesh_waiting()
        # The read orders capacity; disabling now must retire newer bindings too.
        retirement = self.bus.reserve_mesh_boundary("capacity_disable")
        self._retire_capacity(retirement)
        self.bus.advance_mesh_creation_floor(boundary)
        self.changed()

    def _retire_capacity(self, boundary: CaptureProvenance) -> None:
        # A newer generation's existing fanout owns any deferred retirement.
        if boundary.source_generation != self.bus.capture_generation:
            return
        # Retired owners can publish their own unknown document and finish exact
        # cleanup while command/field admission remains closed.
        for pid, binding in tuple(self._bindings.items()) if self.disabled else ():
            owner = binding.owner
            if self._bindings.get(pid) is not binding or not self.bus.mesh_owner_live(owner):
                continue
            self._bindings.pop(pid)
            self._retired[pid] = owner
            self.dispatch(owner, RetireAbsent(self.envelope(owner, boundary)))
            if not owner.retired:
                if self._retired.get(pid) is owner:
                    self._retired.pop(pid)
                    self._bindings[pid] = binding
                return
            self._release_native_listener(owner)
            self.revoked(owner)
            self.removed(owner)
        for owner in tuple(self._retired.values()):
            if not owner.retired and self.live(owner, publication=True):
                self.dispatch(owner, RetireAbsent(self.envelope(owner, boundary)))
                if owner.retired:
                    self.removed(owner)

    def _absence(self, binding: _Binding, boundary: CaptureProvenance) -> None:
        owner = binding.owner
        if not owner.accepts_capture(boundary):
            return
        # Field absence remains useful even if newer disjoint presence kept topology.
        routing_before = self._routing_shape(owner)
        self.dispatch(owner, PeripheralAbsent(self.envelope(owner, boundary)))
        if boundary.sequence <= binding.existence_sequence:
            if self._routing_shape(owner) != routing_before:
                self.changed()
            return
        pid = owner.metadata.peripheral_id
        self._bindings.pop(pid, None)
        self._retired[pid] = owner
        self.bus.advance_mesh_creation_floor(boundary)
        self._release_native_listener(owner)
        self.revoked(owner)
        self.dispatch(owner, RetireAbsent(self.envelope(owner, boundary)))
        self.removed(owner)

    @staticmethod
    def _identity(metadata: MeshMetadata) -> tuple[object, ...]:
        return (
            metadata.device_id,
            metadata.peripheral_id,
            metadata.kind,
            metadata.peripheral_type,
            metadata.binding_dimmable,
            metadata.binding_max_intensity,
        )

    def _metadata(self, event: MeshCapture, binding: _Binding | None) -> MeshMetadata:
        metadata = event.metadata
        current = binding.owner if binding is not None else None
        dimmable = False if current is None else bool(current.metadata.binding_dimmable)
        scale = 1000 if current is None else current.metadata.binding_max_intensity or 1000
        capture, sequence = event.capture, event.provenance.sequence
        reported = (
            frozenset(field.name for field in capture.fields)
            if capture.complete
            else capture.reported
        )
        if capture.reliable:
            for field in capture.fields:
                if (
                    field.name not in reported
                    or current is not None
                    and sequence <= current.field_watermark(field.name)
                ):
                    continue
                if field.name == "intensity":
                    dimmable = True
                elif field.name == "max_intensity_value":
                    try:
                        parsed = int(field.value)
                    except ValueError:
                        parsed = 1000
                    scale = parsed if parsed > 0 else 1000
            removed = capture.removed
            if capture.complete:
                removed |= _FIELDS - frozenset(field.name for field in capture.fields)
            for name in removed:
                if current is not None and sequence <= current.field_watermark(name):
                    continue
                if name == "intensity":
                    dimmable = False
                elif name == "max_intensity_value":
                    scale = 1000
        return replace(
            metadata,
            binding_dimmable=dimmable,
            binding_max_intensity=scale,
        )

    def _capture(self, event: MeshCapture) -> None:
        boundary, pid = event.provenance, event.metadata.peripheral_id
        if self.disabled:
            return
        binding = self._bindings.get(pid)
        if binding is None:
            if not event.capture.reliable:
                return
            if boundary.sequence < self.bus.mesh_creation_floor:
                return
            records = set(self._bindings) | set(self._retired) | self.retained_ids()
            if pid not in records and len(records) >= MESH_RECORD_LIMIT:
                self._disable(boundary)
                return
        if binding is not None and (
            not self.live(binding.owner) or not binding.owner.accepts_capture(boundary)
        ):
            return
        if binding is not None and not event.capture.reliable:
            # Copied metadata can rename a binding, but cannot extend its life
            # or fence a delayed trusted retype, omission or removal.
            if boundary.sequence > binding.metadata_sequence:
                owner = binding.owner
                binding.metadata_sequence = boundary.sequence
                if event.metadata.name != owner.metadata.name:
                    renamed = replace(owner.metadata, name=event.metadata.name)
                    self.dispatch(owner, UpdateMetadata(self.envelope(owner, boundary), renamed))
                    self.changed()
            return
        metadata = self._metadata(event, binding)
        if binding is not None and boundary.sequence <= binding.metadata_sequence:
            if boundary.sequence <= binding.existence_sequence:
                metadata = replace(
                    binding.owner.metadata,
                    binding_dimmable=metadata.binding_dimmable,
                    binding_max_intensity=metadata.binding_max_intensity,
                )
            else:
                metadata = replace(metadata, name=binding.owner.metadata.name)
        if metadata.kind not in AUX_SPECS:
            if binding is not None:
                self._absence(binding, boundary)
            return
        changed = binding is not None and self._identity(metadata) != self._identity(
            binding.owner.metadata
        )
        if binding is None or changed:
            shadowed = binding is not None and (
                boundary.sequence <= binding.metadata_sequence
                or boundary.sequence <= binding.existence_sequence
                or any(boundary.sequence <= binding.owner.field_watermark(name) for name in _FIELDS)
            )
            if binding is not None:
                self._revoke(binding.owner, boundary)
                self.bus.advance_mesh_creation_floor(boundary)
            retired = self._retired.pop(pid, None)
            if retired is not None:
                self._revoke(retired, boundary)
            # A shadowed replacement starts unknown behind a fresh birth floor;
            # other already-started captures cannot rewind its fields or binding.
            seed = not shadowed and boundary.sequence >= self.bus.mesh_creation_floor
            birth = boundary if seed else self.bus.reserve_mesh_boundary("binding")
            # Reservation can apply reconnect fanout inline and replace the binding.
            if not self._admitted(birth) or (
                binding is not None and self._bindings.get(pid) is not binding
            ):
                return
            owner = self._new(metadata, birth)
            binding = _Binding(owner, birth.sequence, birth.sequence)
            self._bindings[pid] = binding
            if seed:
                self.dispatch(owner, SeedBinding(self.envelope(owner, birth), event.capture))
            self.effects(owner, (WakePublication(owner),))
            self.changed()
            return
        owner = binding.owner
        routing_before = self._routing_shape(owner)
        binding.existence_sequence = max(binding.existence_sequence, boundary.sequence)
        if boundary.sequence > binding.metadata_sequence:
            binding.metadata_sequence = boundary.sequence
            self.dispatch(owner, UpdateMetadata(self.envelope(owner, boundary), metadata))
        self.dispatch(owner, Observe(self.envelope(owner, boundary), event.capture))
        if self._routing_shape(owner) != routing_before:
            self.changed()

    @staticmethod
    def _routing_shape(owner: MeshSettlement) -> tuple[MeshMetadata, frozenset[str]]:
        fields = dict(owner.view.observed)
        visible = {
            spec.var
            for spec in AUX_SPECS[owner.metadata.kind]
            if spec.var in fields and fields[spec.var].value not in spec.skip_values
        }
        if owner.metadata.kind is DeviceKind.BINARY_SENSOR and "lux" in fields:
            visible.add("lux")
        return owner.metadata, frozenset(visible)

    def _new(
        self, metadata: MeshMetadata, boundary: CaptureProvenance, *, replaced: bool = False
    ) -> MeshSettlement:
        ticket = self.bus.outstanding_mesh_ticket(metadata.peripheral_id)
        issue = ticket.issued_at if ticket is not None else None
        hold = (
            CompletionHold(ticket, issue.incarnation, issue.source_generation, issue.sequence)
            if ticket is not None and issue is not None
            else None
        )
        owner = MeshSettlement(
            metadata,
            source=boundary.incarnation,
            generation=boundary.source_generation,
            birth_sequence=boundary.sequence,
            born_at=boundary.captured_at,
            completion_hold=hold,
            initial_unconfirmed=replaced,
            motion_hold_s=self._motion_hold_s,
            native_motion_passthrough=self._native_motion_passthrough,
            derive_motion=self._derive_motion,
        )
        if ticket is not None and hold is not None:

            def complete(raw: str | BaseException) -> None:
                returned = ticket.returned_at
                if returned is None or not self.live(owner):
                    return
                if returned.incarnation != owner.source:
                    returned = self.bus.reserve_mesh_boundary("inherited_completion")
                if self.live(owner):
                    self.dispatch(owner, Completion(self.envelope(owner, returned), ticket))

            self.bus.set_mesh_settle_callback(ticket, complete)
        return owner

    def _revoke(self, owner: MeshSettlement, boundary: CaptureProvenance) -> None:
        envelope = replace(
            self.envelope(owner, boundary),
            source=Source(owner.source, "revoke"),
            generation=owner.generation,
        )
        self.effects(owner, owner.dispatch(Revoke(envelope)))
        self._release_native_listener(owner)
        self.revoked(owner)

    def _release_native_listener(self, owner: MeshSettlement) -> None:
        ticket = self.bus.outstanding_mesh_ticket(owner.metadata.peripheral_id)
        if ticket is not None:
            ticket.clear_callbacks()

    def _generation(self, boundary: CaptureProvenance) -> None:
        if boundary.source_generation != self.bus.capture_generation:
            return
        retired = tuple(self._retired.items())
        for pid, binding in tuple(self._bindings.items()):
            old = binding.owner
            if old.generation == boundary.source_generation:
                continue
            self._revoke(old, boundary)
            successor = self._new(old.metadata, boundary, replaced=True)
            self._bindings[pid] = _Binding(successor, boundary.sequence, boundary.sequence)
            self.effects(successor, (WakePublication(successor),))
        # Keep unfinished routing cleanup, without reviving old state/admission.
        for pid, owner in retired:
            unfinished = owner.view.ordinary_debt is not None or owner.view.terminal is not None
            self._revoke(owner, boundary)
            if unfinished and self._retired.get(pid) is owner:
                successor = self._new(owner.metadata, boundary, replaced=True)
                self._retired[pid] = successor
        if self.disabled or any(not owner.retired for owner in self._retired.values()):
            self._retire_capacity(self.bus.reserve_mesh_boundary("capacity_disable"))
        # Revocation can publish another foreign generation. Fold current
        # retirement first; its successor fanout carries unfinished absence.
        self.bus.revoke_mesh_waiting()

    def finish_retired(self, owner: MeshSettlement) -> None:
        pid = owner.metadata.peripheral_id
        if self._retired.get(pid) is owner:
            boundary = self.bus.reserve_mesh_boundary("absence_cleanup")
            if self._retired.get(pid) is owner:
                self._retired.pop(pid)
                self._revoke(owner, boundary)

    def close(self) -> None:
        self.enabled = False
        self.inventory_ready = False
        self.bus.revoke_mesh_waiting()
        boundary = self.bus.reserve_mesh_boundary("withdraw")
        for owner in self.owners + tuple(self._retired.values()):
            self._revoke(owner, boundary)
        self._bindings.clear()
        self._retired.clear()

    def dispose(self) -> None:
        """End this registry's session registrations; close() alone permits reacquisition."""
        if self._disposed:
            return
        self._disposed = True
        self.close()
        self._remove_sink()
        self._remove_guard()
