"""Real Brilliant message-bus adapter (RPCObserver → BusClient Protocol).

This is the ONLY module permitted to import the panel's closed-source Cython
libraries (``lib.message_bus_api``, ``lib.protocol``, ``thrift_types``). Those
imports are DEFERRED — performed inside methods, never at module level — so that
``import brilliant_mqtt.bus`` succeeds on any machine without the panel libs and
the full unit suite runs off-panel. ``normalize_peripheral`` below is pure (no
panel imports) and is the only part of this module that is unit-tested.

Connection / call shapes follow ``docs/reference/poc-findings.md`` (verified
live on the pilot panel): §2 connection recipe, §3 signatures, §4 schema, §5 scoping,
§7 command call, §8 notifications.
"""

from __future__ import annotations

import asyncio
import logging
import math
import secrets
import threading
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Any, NamedTuple

from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.diagnostics import ResponseDiagnostics, WriteOutcome
from brilliant_mqtt.mapping import AUX_SPECS
from brilliant_mqtt.mesh_ingress import (
    MESH_RECORD_LIMIT,
    MeshCapture,
    MeshGeneration,
    MeshIngress,
    MeshInventory,
    MeshPeripheralAbsent,
    MeshScopeUnknown,
    MeshSink,
)
from brilliant_mqtt.mesh_settlement import MeshSettlement
from brilliant_mqtt.mesh_settlement_types import MeshMetadata
from brilliant_mqtt.model import (
    BrilliantDevice,
    CaptureProvenance,
    DeviceKind,
    PrimitiveCapture,
    PrimitiveField,
    Variable,
    kind_for_peripheral_type,
)
from brilliant_mqtt.protocols import (
    VirtualPeripheralHostProtocol,
    VirtualPeripheralSpec,
)
from brilliant_mqtt.write_admission import (
    AdmissionTicket,
    Superseded,
    TicketAdoptionError,
    WriteCancelled,
    WriteClass,
    WriteResult,
)


class BusStartFencedError(RuntimeError):
    """A prior resource close is unresolved, so allocating a new peer is unsafe."""


logger = logging.getLogger(__name__)

# Path to the panel's message-bus unix socket (poc-findings §2).
_SOCKET_PATH = "/var/run/brilliant/server_socket"
# How long to wait for the processor handshake before giving up (poc-findings §2:
# connected in <1 s in practice; 10 s is a generous ceiling).
_CONNECT_TIMEOUT_S = 10.0
_CONNECT_POLL_S = 0.25
# Last-resort RPC backstops. Healthy panel calls complete in tens of
# milliseconds; these only prevent a wedged bus request from holding its
# caller forever. ``asyncio.wait_for`` preserves the TimeoutError surface that
# hot-poll callers already handle on the panel's Python 3.10 runtime.
_READ_DEADLINE_S = 5.0
# Caller deadline for a write, measured AFTER the per-device write lock is
# acquired. Reaching it detaches the caller (TimeoutError) but never cancels
# the closed-source RPC — it runs on, still holding its device lock (#72).
_WRITE_DEADLINE_S = 5.0
# A write still unresolved this long after acquiring its device lock is a
# wedged transport: the write-timeout latch trips and the coordinator rebuilds
# the whole session on its next tick. Fixed by design — deliberately not
# configurable (#72).
_WRITE_HARD_CAP_S = 15.0
# How long shutdown() waits for cancelled write tasks to settle before closing
# the observer anyway. A closed-source coroutine may delay or swallow
# cancellation — exactly the wedged-write case teardown exists to recover
# from — so the wait is bounded. 2 s sits well inside the coordinator's
# 5 s rebuild backoff (__main__._BACKOFF_S) and leaves room for the observer
# and processor shutdowns that follow.
_WRITE_SETTLE_TIMEOUT_S = 2.0
# Companion to _WRITE_SETTLE_TIMEOUT_S for the tracked callback tasks
# (push-drain, reconnect fan-out): shutdown() cancels them and waits this long
# before closing the observer/processor anyway (issue #88). These are our own
# coroutines and honour cancellation immediately; the bound only matters for a
# change callback that itself swallows cancellation. It runs AFTER _settle_writes,
# so the two bounds are sequential — both are kept small for that reason.
_PENDING_SETTLE_TIMEOUT_S = 2.0
# One shared deadline for observer and processor cleanup. Their closed-source
# shutdown coroutines may ignore cancellation, so they run as separately owned
# tasks and are observed with asyncio.wait(), which never waits for cancellation.
_RESOURCE_CLOSE_TIMEOUT_S = 2.0
# Process-wide because the supervisor constructs a fresh adapter per retry.
_RESOURCE_CLOSE_TASKS: set[asyncio.Task[None]] = set()
# Upper bound on the normalized set-variables receipt (issue #46): the RPC
# response type is closed-source and undocumented, so only a bounded repr
# string ever crosses the adapter boundary.
_RECEIPT_MAX_CHARS = 160
# Derived from half the 60s reconciliation window (config.py) and one MQTT
# lane depth (mqttio.py). These are policy bounds, NOT measured optima.
_MAINTENANCE_AGE_S = 30.0
_MAINTENANCE_BYPASSES = 8


def _normalize_receipt(response: object) -> str:
    """Collapse a set-variables RPC response into a small, safe log string.

    Passive ack instrumentation for silently-lost mesh writes (issue #46):
    the receipt is fleet-scale evidence of what the transport ack actually
    encodes on failed deliveries. It gates nothing, and the closed-source
    response object itself never leaves this boundary.
    """
    try:
        text = repr(response)
    except Exception:
        text = "<unreprable response>"
    if len(text) > _RECEIPT_MAX_CHARS:
        text = text[:_RECEIPT_MAX_CHARS] + "..."
    return text


@dataclass
class _WriteRecord:
    """Bookkeeping for one ``set_variables`` RPC (issue #72).

    ``queued_at``/``started_at`` split the lock queue wait from the RPC time in
    the logs; ``detached`` flips when the caller gave up at its deadline so the
    write task knows to log its own late outcome (nobody else will).
    """

    label: str
    queued_at: float
    started_at: float | None = None
    detached: bool = False
    settled: bool = False


@dataclass(eq=False)
class _WriteAdmission:
    ticket: AdmissionTicket
    device_id: str
    peripheral_id: str
    values: dict[str, str]
    write_class: WriteClass
    session: int
    record: _WriteRecord
    ready: asyncio.Event
    acquired: asyncio.Future[None]
    result: asyncio.Future[WriteResult]
    task: asyncio.Task[str] | None = None
    bypasses: int = 0
    issued: bool = False
    tombstoned: bool = False


def _session_client_name(base: str) -> str:
    """Return a per-session bus client name: *base* plus a short random suffix.

    The bus registers our peer under ``<owning_device_id>.<name>``. With a
    constant name that key is fully deterministic, so a registration left
    half-bound by a connect that timed out mid-handshake becomes a permanent
    ghost: every later attempt (the lib's own retries, the supervisor's session
    rebuilds, even a fresh process after a reboot) reuses the identical name and
    is rejected by the server with ``NameInUseError``, locking the bridge out of
    the bus until the panel's ``message_bus`` is restarted — and it re-forms on
    the next load-induced timeout. A fresh suffix per session means a stale
    ghost can never block a new session; the bridge self-recovers on its normal
    reconnect (adu-bath incident, 2026-07-05).
    """
    return f"{base}-{secrets.token_hex(4)}"


def load_rpc_observer_class() -> Any:
    """Deferred panel-only import of ``RPCObserver``.

    This module is the single sanctioned ``lib.message_bus_api`` import site
    (CLAUDE.md). Other agent modules that need the class at the panel runtime
    boundary must call this instead of importing the panel library directly,
    so the import surface stays auditable and every module keeps importing
    off-panel.
    """
    from lib.message_bus_api.observer_interface import RPCObserver

    return RPCObserver


_SAFE_IMMUTABLE = (str, int, float, bool)


def _coerce_scalar(value: Any) -> Any:
    """Return an immutable scalar safe to retain from a raw bus value.

    ``bytes``/``bytearray`` are utf-8-decoded (errors="replace") to text — a
    ``bytearray`` is MUTABLE and must never be retained past the synchronous
    dispatch boundary (poc-findings §8b: the raw structs come from a mutable,
    notification-fed mirror the panel library may mutate in place). ``str``,
    ``int``, ``float`` and ``bool`` are already immutable and pass through;
    ``None`` passes through (the caller decides whether to skip it). Anything
    else is ``str()``-ified eagerly so only an immutable value is ever kept —
    which is exactly what :func:`normalize_peripheral` would render anyway.
    """
    if value is None:
        return None
    if isinstance(value, (bytes, bytearray)):
        # Decode to text instead of str()-ing the repr ("b'Lights'").
        return bytes(value).decode("utf-8", errors="replace")
    if isinstance(value, _SAFE_IMMUTABLE):
        return value
    return str(value)


def _coerce_timestamp(ts: Any) -> bool | int | float | None:
    """Capture a raw variable timestamp as an immutable scalar (issue #98).

    Only ``bool``/``int``/``float`` (all immutable) are retained; anything else
    becomes ``None``. This preserves :func:`normalize_peripheral`'s downstream
    branches EXACTLY — the ``bool`` guard still maps ``True``→``None``, ``int``
    is kept, finite ``float`` is truncated, and a non-scalar object still lands
    in the trailing ``None`` case — while ensuring no arbitrary (possibly
    mutable) object is retained across the dispatch→drain boundary.
    """
    return ts if isinstance(ts, (bool, int, float)) else None


def _coerce_name(raw_name: Any) -> str | bytes | None:
    """Capture a raw peripheral name as an immutable value (issue #98).

    ``str``/``bytes``/``None`` are already immutable and pass through unchanged,
    so :func:`_resolve_name` sees the identical value. Any other type — a
    ``bytearray`` name (no ``display_name`` var) comes from the notification-fed
    mutable mirror (poc-findings §8b) and must not be retained by reference — is
    captured as ``str(value)`` when truthy, else ``None``. Real Thrift string/
    binary names are always str/bytes, so this matches today's delivered name;
    the only difference is the pathological case of a truthy object whose
    ``str()`` is empty, where the captured ``""`` resolves via the peripheral-id
    fallback at delivery rather than as an empty name (harmless, and unreachable
    from real bus values).
    """
    if raw_name is None or isinstance(raw_name, (str, bytes)):
        return raw_name
    return str(raw_name) if raw_name else None


class _VarSnapshot(NamedTuple):
    """Immutable, primitive-only capture of one raw bus Variable (issue #98).

    Duck-typed to the fields :func:`normalize_peripheral` reads
    (``value``/``externally_settable``/``timestamp``) so the SAME pure
    normalizer builds the final :class:`Variable` from it at delivery time. The
    NamedTuple holds only immutable scalars — never a reference to the raw
    Thrift Variable — so it is safe to queue across the dispatch→drain await.
    """

    value: Any
    externally_settable: bool
    timestamp: bool | int | float | None


class _PeripheralSnapshot(NamedTuple):
    """Immutable, primitive-only capture of one raw bus Peripheral (issue #98).

    Duck-typed to :func:`normalize_peripheral`'s ``peripheral_type``/``name``/
    ``variables`` reads. Every field holds only immutable data — a coerced
    ``name`` (:func:`_coerce_name`), coerced scalar variable values, and a
    read-only ``variables`` view (:class:`~types.MappingProxyType`) — so a
    single snapshot can be shared by reference across every admitted callback
    and queued across the dispatch→drain await with nothing the notification-fed
    mirror could mutate underneath it.
    """

    peripheral_type: int
    name: str | bytes | None
    variables: Mapping[str, _VarSnapshot]


@dataclass(frozen=True)
class _PeripheralMask:
    peripheral_id: str
    reported: frozenset[str] = frozenset()
    removed: frozenset[str] = frozenset()
    reliable: bool = True


@dataclass(frozen=True)
class _NotificationDevice:
    id: str
    peripherals: Any
    modified_peripherals: Any
    deleted: bool


def _mesh_reports(modified: Any, peripherals: Any) -> tuple[int, Iterable[tuple[str, Any]]]:
    """Bound positive membership before touching field names or allocating owners.

    The raw deltas never leave synchronous dispatch. Stream fitting batches
    in wire order so even a long run of removals needs no deletion buffer.
    """
    if isinstance(modified, (list, tuple)):
        reports: dict[str, Any] = {}
        deletions = False
        ambiguous = False
        for entry in modified:
            if getattr(entry, "deleted", False) is True:
                deletions = True
                continue
            pid = getattr(entry, "peripheral_id", None)
            if not isinstance(pid, str) or not pid or pid in reports:
                ambiguous = True
                continue
            if pid not in peripherals:
                continue
            if not isinstance(getattr(entry, "modified_variables", None), (list, tuple)):
                continue
            if not isinstance(getattr(entry, "deleted_variables", ()), (list, tuple)):
                continue
            reports[pid] = entry
            if len(reports) > MESH_RECORD_LIMIT:
                return len(reports), ()
        if deletions:
            # Ambiguous reports cannot create bindings, but explicit removals
            # backed by mirror absence still revoke them.
            if ambiguous:
                reports.clear()
            return len(reports), _ordered_mesh_reports(modified, reports, peripherals)
        if not ambiguous:
            return len(reports), reports.items()
    # Missing or ambiguous deltas allow only bounded, evidence-neutral metadata.
    if len(peripherals) > MESH_RECORD_LIMIT:
        return 0, ()
    return 0, ((pid, None) for pid in peripherals)


def _ordered_mesh_reports(
    modified: Iterable[Any], reports: dict[str, Any], peripherals: Any
) -> Iterable[tuple[str, Any]]:
    for entry in modified:
        pid = getattr(entry, "peripheral_id", None)
        if not isinstance(pid, str) or not pid:
            continue
        if getattr(entry, "deleted", False) is True:
            if pid not in peripherals:
                yield pid, entry
        elif reports.get(pid) is entry:
            yield pid, entry


def _notification_mask(pid: str, entry: Any) -> _PeripheralMask:
    """Copy only names/deletion flags, never unvalidated delta values."""
    reported: set[str] = set()
    removed: set[str] = set()
    reliable = True
    for variable in entry.modified_variables:
        name = getattr(variable, "variable_name", None)
        if not isinstance(name, str) or not name or name in reported or name in removed:
            reliable = False
            break
        if getattr(variable, "deletion", False) is True:
            removed.add(name)
        else:
            reported.add(name)
    for variable in getattr(entry, "deleted_variables", ()):
        name = getattr(variable, "variable_name", None)
        if not isinstance(name, str) or not name or name in reported:
            reliable = False
            break
        removed.add(name)
    return _PeripheralMask(pid, frozenset(reported), frozenset(removed), reliable=reliable)


class _PendingPeripheral:
    """One peripheral's immutable snapshot plus a write-once normalized memo.

    Shared by reference across every admitted callback for a push, so the
    :class:`BrilliantDevice` is built AT MOST ONCE total and reused — exactly as
    main shared one ``BrilliantDevice`` across callbacks — while a snapshot no
    consumer ever delivers (superseded in a coalescing deque, or a standby scope
    with no admitted callback) is still never normalized (issue #98). Only
    ``normalized`` is ever written, once, at first delivery; the snapshot inputs
    are read-only. A single memo slot is sufficient: a holder is created per push
    and only ever normalized with that push's device id and its own
    peripheral id.
    """

    __slots__ = (
        "capture_provenance",
        "peripheral_id",
        "snapshot",
        "normalized",
        "hardware_count",
        "metadata_carrier",
    )

    def __init__(
        self,
        peripheral_id: str,
        snapshot: _PeripheralSnapshot,
        capture_provenance: CaptureProvenance,
        hardware_count: int,
    ) -> None:
        self.peripheral_id = peripheral_id
        self.snapshot = snapshot
        self.capture_provenance = capture_provenance
        self.hardware_count = hardware_count
        self.normalized: BrilliantDevice | None = None
        self.metadata_carrier: BrilliantDevice | None = None


def _snapshot_peripheral(raw: Any, names: frozenset[str] | None = None) -> _PeripheralSnapshot:
    """Copy a raw bus Peripheral into an immutable primitive snapshot.

    Runs SYNCHRONOUSLY inside :meth:`RpcBusAdapter._dispatch_raw_device` (no
    interleaving await), eagerly extracting every field into immutable scalars
    (:func:`_coerce_scalar`/:func:`_coerce_name`/:func:`_coerce_timestamp`). The
    expensive part — building :class:`Variable` objects, the kind lookup, name
    resolution and :class:`BrilliantDevice` assembly — is deferred to delivery
    (:func:`normalize_peripheral` on the popped snapshot), so a coalescing queue
    discards a superseded snapshot's cheap primitive copy before that expensive
    work ever runs (issue #98).
    """
    variables = {
        var_name: _VarSnapshot(
            _coerce_scalar(raw_var.value),
            bool(raw_var.externally_settable),
            _coerce_timestamp(getattr(raw_var, "timestamp", None)),
        )
        for var_name, raw_var in (
            dict(raw.variables).items()
            if names is None
            else ((name, raw.variables[name]) for name in names if name in raw.variables)
        )
    }
    return _PeripheralSnapshot(
        int(raw.peripheral_type),
        _coerce_name(getattr(raw, "name", None)),
        MappingProxyType(variables),
    )


def normalize_peripheral(
    device_id: str,
    peripheral_id: str,
    raw: Any,
) -> BrilliantDevice:
    """Translate a raw bus Peripheral into a normalized :class:`BrilliantDevice`.

    PURE function (no panel imports) so it is unit-testable off-panel. ``raw`` is
    duck-typed: it must expose ``name`` (str), ``peripheral_type`` (int), and
    ``variables`` (mapping name → object with ``.value`` and
    ``.externally_settable``). A :class:`_PeripheralSnapshot` (the deferred-push
    path, issue #98) satisfies the same contract, so this one normalizer serves
    both the direct reads (``get_all``/``get_peripheral``) and delivery.

    Mapping rules (poc-findings §4/§6):
    - ``kind`` from :func:`kind_for_peripheral_type`.
    - ``name`` from the ``display_name`` variable's value when present and
      non-empty, else the raw peripheral ``name``, else ``peripheral_id``.
    - ``variables`` is a dict of
      ``Variable(name, str(value), bool(settable), timestamp_ms)``,
      skipping any entry whose value is ``None`` (complex/absent blob values —
      poc-findings §4 notes those are base64 thrift blobs to ignore); ``bytes``
      values are utf-8-decoded (errors="replace"), never ``str()``-repr'd.
    """
    peripheral_type = int(raw.peripheral_type)
    kind = kind_for_peripheral_type(peripheral_type)

    raw_variables = dict(raw.variables)
    variables: dict[str, Variable] = {}
    for var_name, raw_var in raw_variables.items():
        value = raw_var.value
        if value is None:
            # Skip None-valued entries (complex blobs / absent) — §4.
            continue
        # Decode bytes/bytearray to text; a no-op for the already-coerced
        # values a _PeripheralSnapshot carries.
        value = _coerce_scalar(value)
        raw_timestamp = getattr(raw_var, "timestamp", None)
        if isinstance(raw_timestamp, bool):
            timestamp_ms = None
        elif isinstance(raw_timestamp, int):
            timestamp_ms = raw_timestamp
        elif isinstance(raw_timestamp, float) and math.isfinite(raw_timestamp):
            timestamp_ms = int(raw_timestamp)
        else:
            timestamp_ms = None
        variables[var_name] = Variable(
            name=var_name,
            value=str(value),
            externally_settable=bool(raw_var.externally_settable),
            timestamp_ms=timestamp_ms,
        )

    name = _resolve_name(variables, raw, peripheral_id)

    return BrilliantDevice(
        device_id=device_id,
        peripheral_id=peripheral_id,
        name=name,
        kind=kind,
        peripheral_type=peripheral_type,
        variables=variables,
        capture_present=frozenset(raw_variables),
        capture_unknown=frozenset(
            name for name, variable in raw_variables.items() if variable.value is None
        ),
    )


def _resolve_name(variables: dict[str, Variable], raw: Any, peripheral_id: str) -> str:
    """Pick the human entity name: display_name → raw name → peripheral_id."""
    display = variables.get("display_name")
    if display is not None and display.value:
        return display.value
    raw_name = getattr(raw, "name", None)
    if raw_name:
        return str(raw_name)
    return peripheral_id


def _make_observer_class(base: Any) -> Any:
    """Build the ``_BridgeObserver`` subclass against the lazily-imported base.

    Defined as a factory because the real ``RPCObserver`` base class is only
    importable on-panel and only inside :meth:`RpcBusAdapter.start`. ``base`` is
    that class at runtime (typed ``Any`` — closed-source Cython, no stubs; the
    pyproject ``[[tool.mypy.overrides]]`` block relaxes ``disallow_subclassing_any``
    for this one module). The methods below match the override surface
    (poc-findings §3).
    """

    class _BridgeObserver(base):
        """RPCObserver that forwards bridged devices' updates to a dispatch fn."""

        def __init__(
            self,
            loop: asyncio.AbstractEventLoop,
            dispatch: Callable[[Any], None],
            mark_push: Callable[[], None],
        ) -> None:
            super().__init__(loop)
            self._loop = loop
            self._dispatch = dispatch
            self._mark_push = mark_push
            self._device_ids: frozenset[str] = frozenset()

        def bind_device_ids(self, device_ids: frozenset[str]) -> None:
            """Restrict dispatch to *device_ids* (empty set = no filtering).

            The set is {own CONTROL device} ∪ configured extras (e.g.
            "ble_mesh") — the bus pushes the WHOLE home graph, and everything
            outside the bridged devices is noise.
            """
            self._device_ids = device_ids

        async def handle_notification(self, notification: Any) -> None:
            """Push handler (poc-findings §8). Must NEVER raise — the bus loop
            would otherwise crash. MUST be a coroutine: the lib's inbound
            dispatcher (``thrift_inspect.handle_method``) awaits the handler's
            return value — a sync override produces ``await None`` TypeErrors on
            every push (pilot finding, 2026-06-12). Runs on the observer's own
            loop, so dispatch can schedule tasks directly.
            """
            try:
                # Liveness first, before any filtering: ANY inbound push proves
                # the notification stream is alive (stale-stream watchdog).
                self._mark_push()
                updated = getattr(notification, "updated_device", None)
                if updated is None:
                    return
                if self._device_ids and updated.id not in self._device_ids:
                    # Not a device we bridge (own panel or configured extra).
                    return
                peripherals = getattr(updated, "peripherals", None)
                self._dispatch(
                    _NotificationDevice(
                        updated.id,
                        peripherals,
                        getattr(notification, "modified_peripherals", None),
                        getattr(notification, "deleted", False) is True,
                    )
                )
            except Exception:
                # Broad by design: a raise here would kill the bus receive loop.
                logger.exception("handle_notification failed; ignoring notification")

    return _BridgeObserver


class RpcBusAdapter:
    """Concrete :class:`~brilliant_mqtt.protocols.BusClient` over ``RPCObserver``.

    All panel-library access is deferred to :meth:`start`. Methods that need a
    live connection raise :class:`RuntimeError` when called before ``start()``.
    """

    def __init__(
        self,
        my_name: str = "brilliant_mqtt",
        extra_device_ids: tuple[str, ...] = (),
        clock: Callable[[], float] = time.monotonic,
        diagnostics: ResponseDiagnostics | None = None,
    ) -> None:
        self._diagnostics = diagnostics
        # A UNIQUE name per session (see _session_client_name): the bus peer key
        # is <owning_device_id>.<my_name>, so a constant name lets a half-bound
        # ghost registration lock the bridge out forever with NameInUseError.
        # The base is retained so each start() can regenerate a fresh suffix —
        # a reused adapter's second attempt must not reuse the first's name, or
        # a ghost left by a failed first attempt locks the reattempt out (#88).
        self._my_name_base = my_name
        self._my_name = _session_client_name(my_name)
        # Injectable monotonic clock (tests drive it deterministically); backs
        # both the push-liveness clock and the reconnect-rate window.
        self._clock = clock
        # Extra bus device ids to subscribe/fetch beyond the panel's own
        # CONTROL device — e.g. the virtual "ble_mesh" device carrying the
        # home's plug-in mesh switches/dimmers (Milestone 11).
        self._extra_device_ids = extra_device_ids
        # Populated by start(); typed Any because the panel libs have no stubs.
        self._obs: Any = None
        self._proc: Any = None
        self._own_device_id: str | None = None
        # Monotonic session token, bumped by every start() (see _begin_session).
        # Work admitted for session N (pushes, reconnect fan-out, push-drain
        # tasks) checks it before mutating shared state, so a straggler that
        # outlived a prior session's bounded teardown can never touch a newer
        # session's bookkeeping (#88).
        self._session = 0
        self._generation_lock = threading.Lock()
        # Local ordering only: incremented exactly where raw observations are
        # captured and where a native write is issued. A processor reconnect
        # starts a new incomparable source generation.
        self._capture_generation = 0
        self._applied_capture_generation = 0
        self._capture_sequence = 0
        self._capture_source = secrets.token_hex(16)
        self._mesh_sinks: list[MeshSink] = []
        self._mesh_failed = False
        self._mesh_fatal = False
        self._mesh_write_guard: Callable[[AdmissionTicket, str], bool] | None = None
        self._mesh_preparing: set[AdmissionTicket] = set()
        self._mesh_creation_floor = 0
        self._privacy_revocation: CaptureProvenance | None = None
        self._field_eras: dict[tuple[str, str, str], int] = {}
        # Multiple consumers (panel bridge + mesh publisher) may each register
        # a change callback; every change fans out to all of them. Each entry is
        # (callback, coalesce_pushes, want_device); want_device is a live
        # device-id scope predicate (None = wants everything) consulted BEFORE
        # any normalization so an unwanted push costs nothing (issue #98).
        self._change_cbs: list[
            tuple[Callable[[BrilliantDevice], Awaitable[None]], bool, Callable[[str], bool] | None]
        ] = []
        self._mesh_metadata_cbs: set[Callable[[BrilliantDevice], Awaitable[None]]] = set()
        self._reconnect_cbs: list[Callable[[], Awaitable[None]]] = []
        # Re-issues this session's subscription; bound as a closure in start()
        # so the reconnect path never needs panel imports of its own.
        self._resubscribe: Callable[[], Awaitable[None]] | None = None
        # monotonic timestamp of the last inbound push (None: none yet).
        self._last_push: float | None = None
        # Monotonic timestamps of recent processor reconnects (newest last);
        # recent_reconnects() prunes anything outside the queried window so the
        # list stays bounded. Feeds the run loop's reconnect-storm breaker.
        self._reconnect_times: list[float] = []
        # A write unresolved past _WRITE_HARD_CAP_S is a wedged transport.
        # The session tick consumes this latch and rebuilds the whole session.
        self._write_timed_out = False
        # One write lock per bus device id (own CONTROL id, "ble_mesh"): same-
        # device writes serialize so a newer command can never actuate before
        # an older, still-running one; reads never take it (#72).
        self._write_locks: dict[str, asyncio.Lock] = {}
        # Strong refs to every write task (queued, running, or detached past
        # its caller deadline). shutdown() settles whatever is left.
        self._write_tasks: set[asyncio.Task[str]] = set()
        self._write_admissions: dict[AdmissionTicket, _WriteAdmission] = {}
        self._write_waiters: dict[str, list[_WriteAdmission]] = {}
        self._write_serving: dict[str, _WriteAdmission] = {}
        # The common admission fence for writes, notification dispatch and
        # reconnect handling. Held True during start() (set by _begin_session)
        # until the session commits, set True again synchronously at the top of
        # shutdown(). A lane callback that reaches set_variables() while it is
        # True is rejected instead of creating a task nobody settles (the bus
        # closes before MQTT disconnects); dispatch/reconnect are dropped too.
        self._shutting_down = False
        # Retain fired callback tasks so they are not garbage-collected mid-flight
        # (asyncio holds only weak references to tasks). Done-callback discards.
        self._pending_tasks: set[asyncio.Task[None]] = set()
        # Observer/processor shutdowns that outlive the shared close deadline
        # stay strongly referenced and fence another adapter from allocating a
        # peer on the next supervisor retry.
        self._resource_close_tasks = _RESOURCE_CLOSE_TASKS
        # Coalescing callbacks keep one newest snapshot per raw device. Lossless
        # callbacks use one callback-wide FIFO so distinct scene/mode executions
        # retain their arrival order even when several raw devices are involved.
        # Each queued item is a (device_id, tuple[_PendingPeripheral, ...])
        # immutable primitive capture (issue #98), normalized only at delivery so
        # a superseded snapshot is discarded before that expensive work runs; the
        # per-peripheral holder memoizes its BrilliantDevice so a push delivered
        # to several callbacks is normalized at most once total.
        self._pending_pushes: dict[
            tuple[str | None, Callable[[BrilliantDevice], Awaitable[None]]],
            deque[tuple[str, tuple[_PendingPeripheral, ...]]],
        ] = {}
        self._push_tasks: dict[
            tuple[str | None, Callable[[BrilliantDevice], Awaitable[None]]],
            asyncio.Task[None],
        ] = {}

    def _begin_session(self) -> int:
        """Reset per-session state at the top of start() and return a fresh token.

        A REUSED adapter (repeated start()/shutdown(), exactly the failure
        population of #88) must not inherit the prior session's blocked-write
        latch, ghost peer name, stale liveness/reconnect clocks, or readiness —
        and stale work from the prior session must be fenced out of the new one
        via the bumped token.

        Deliberately NOT reset here:
        - ``_pending_tasks`` / ``_write_tasks`` — dropping the strong reference
          to a still-running straggler would expose it to GC mid-flight; their
          done-callbacks discard each task by identity when it finally ends.
        - ``_resource_close_tasks`` — process-wide because the supervisor uses a
          fresh adapter per attempt; any unresolved close fences this start.
        - ``_write_locks`` — the per-device lock must survive a restart so a new
          session's write to a device whose PRIOR write detached and is still in
          flight (holding that lock up to the #73 hard cap) serializes behind it
          rather than racing it on a fresh lock. Locks are keyed by device id,
          not session, and an idle entry just sits in the (bounded) dict.
        """
        unresolved_closes = [task for task in self._resource_close_tasks if not task.done()]
        if unresolved_closes:
            raise BusStartFencedError(
                f"prior bus resource shutdown still pending ({len(unresolved_closes)} task(s))"
            )
        with self._generation_lock:
            self._session += 1
            self._capture_generation += 1
            self._shutting_down = True
            self._applied_capture_generation = self._capture_generation
        self._privacy_revocation = None
        self._field_eras.clear()
        self._mesh_failed = False
        self._mesh_fatal = False
        # Not ready until this start() commits: _require_started keeps gating on
        # _own_device_id, so owning _obs/_proc early (below) never opens a window
        # for a caller to use a half-started adapter.
        self._own_device_id = None
        # Block admission (writes/dispatch/reconnect) until the session commits.
        self._shutting_down = True
        self._write_timed_out = False
        self._reconnect_times = []
        self._last_push = None
        self._resubscribe = None
        # Fresh peer-name suffix per attempt so a ghost registration left by a
        # prior failed attempt can never lock this one out (see _my_name_base).
        self._my_name = _session_client_name(self._my_name_base)
        return self._session

    def _advance_capture_generation(self) -> None:
        """Advance a loop-owned source boundary without resetting its sequence."""
        with self._generation_lock:
            self._capture_generation += 1
            self._applied_capture_generation = self._capture_generation
        self._privacy_revocation = None
        self._field_eras.clear()

    @property
    def capture_source(self) -> str:
        return self._capture_source

    @property
    def mesh_admission_open(self) -> bool:
        return not self._mesh_failed and not self._shutting_down

    def mesh_owner_live(self, owner: MeshSettlement) -> bool:
        """Live authorization for capture, timer, issue and publication effects.

        Registry current-binding and capacity checks are additional loop-owned
        checks. This fence observes a foreign reconnect before loop fan-out.
        """
        with self._generation_lock:
            return (
                not self._shutting_down
                and not self._mesh_failed
                and owner.active
                and owner.source == self._capture_source
                and owner.generation == self._capture_generation
            )

    def consume_mesh_fatal(self) -> bool:
        failed = self._mesh_fatal
        self._mesh_fatal = False
        return failed

    @property
    def mesh_creation_floor(self) -> int:
        """Floor for absent/new binding creation only, never existing field merges."""
        return self._mesh_creation_floor

    def advance_mesh_creation_floor(self, boundary: CaptureProvenance) -> None:
        if boundary.incarnation == self._capture_source:
            self._mesh_creation_floor = max(self._mesh_creation_floor, boundary.sequence)

    def outstanding_mesh_ticket(self, peripheral_id: str) -> AdmissionTicket | None:
        admission = self._write_serving.get("ble_mesh")
        if (
            admission is not None
            and admission.peripheral_id == peripheral_id
            and admission.issued
            and not admission.ticket.settled
        ):
            return admission.ticket
        return None

    def revoke_mesh_waiting(self) -> None:
        """Close existing waiting admissions permanently; issued RPCs keep their lock."""
        for admission in tuple(self._write_admissions.values()):
            if admission.device_id == "ble_mesh" and not admission.issued:
                self._cancel_waiting(admission.ticket)
        for ticket in tuple(self._mesh_preparing):
            if ticket.issued_at is None:
                self._cancel_waiting(ticket)

    def register_mesh_write_operation(
        self, ticket: AdmissionTicket, peripheral_id: str
    ) -> Callable[[], None]:
        """Track the actual resident ticket before its preparation can await."""
        if ticket._owner is not None or ticket.settled or ticket in self._mesh_preparing:
            raise TicketAdoptionError("resident operation ticket is already in use")
        ticket._owner = self
        self._mesh_preparing.add(ticket)
        ticket._cancel_waiting = lambda: self._cancel_waiting(ticket)
        if not self._mesh_eligible(ticket, peripheral_id):
            self._refuse_mesh_ticket(ticket)

        def remove() -> None:
            self._mesh_preparing.discard(ticket)
            if ticket not in self._write_admissions:
                ticket._cancel_waiting = None

        return remove

    def register_mesh_write_guard(
        self, guard: Callable[[AdmissionTicket, str], bool]
    ) -> Callable[[], None]:
        """Current binding/enabled/slider eligibility, evaluated outside the lock."""
        if self._mesh_write_guard is not None:
            raise ValueError("mesh write guard already installed")
        self._mesh_write_guard = guard

        def remove() -> None:
            if self._mesh_write_guard is guard:
                self._mesh_write_guard = None

        return remove

    def bind_mesh_ticket(
        self,
        ticket: AdmissionTicket,
        owner: MeshSettlement,
        *,
        on_issue: Callable[[CaptureProvenance], None],
        on_settle: Callable[[str | BaseException], None],
        on_refused: Callable[[], None],
    ) -> None:
        """Install owner callbacks with fail-closed issue replay and return dispatch."""
        if ticket.mesh_owner is not None and ticket.mesh_owner is not owner:
            raise TicketAdoptionError("mesh ticket belongs to another owner")
        ticket.mesh_owner = owner
        try:
            ticket.set_issue_callback(on_issue)
        except Exception as error:
            self._fail_mesh(error)
            raise
        ticket._on_refused = on_refused
        self.set_mesh_settle_callback(ticket, on_settle)

    def set_mesh_settle_callback(
        self, ticket: AdmissionTicket, callback: Callable[[str | BaseException], None]
    ) -> None:
        """Install/replay a fatal-latching command or exact-ticket completion listener."""

        def settle(outcome: str | BaseException) -> None:
            try:
                callback(outcome)
            except Exception as error:
                self._fail_mesh(error)

        ticket.set_settle_callback(settle)

    def _refuse_mesh_issue(self, admission: _WriteAdmission) -> None:
        admission.tombstoned = True
        self._refuse_mesh_ticket(admission.ticket)

    def _refuse_mesh_ticket(self, ticket: AdmissionTicket) -> None:
        if ticket.issued_at is not None or ticket.settled:
            return
        if ticket._owner is None:
            ticket._owner = self
        ticket._on_issued = None
        callback, ticket._on_refused = ticket._on_refused, None
        if callback is not None:
            try:
                callback()
            except Exception as error:
                self._fail_mesh(error)
        ticket.mark_settled(WriteCancelled())

    def _mesh_eligible(self, ticket: AdmissionTicket, peripheral_id: str) -> bool:
        owner = ticket.mesh_owner
        try:
            if not self.mesh_admission_open or (
                owner is not None
                and (
                    not self.mesh_owner_live(owner)
                    or owner.metadata.device_id != "ble_mesh"
                    or owner.metadata.peripheral_id != peripheral_id
                )
            ):
                return False
            return self._mesh_write_guard is None or self._mesh_write_guard(ticket, peripheral_id)
        except Exception as error:
            self._fail_mesh(error)
            return False

    def _prepare_mesh_issue(self, admission: _WriteAdmission, boundary: CaptureProvenance) -> bool:
        ticket = admission.ticket
        try:
            if not self._mesh_eligible(ticket, admission.peripheral_id):
                return False
            if ticket._on_issued is not None:
                ticket._on_issued(boundary)
            return self._mesh_eligible(ticket, admission.peripheral_id)
        except Exception as error:
            self._fail_mesh(error)
            return False

    def _commit_mesh_issue(self, admission: _WriteAdmission, boundary: CaptureProvenance) -> bool:
        """Only simple state and immutable owner identity inside the hook lock."""
        owner = admission.ticket.mesh_owner
        with self._generation_lock:
            if (
                self._shutting_down
                or self._mesh_failed
                or admission.session != self._session
                or admission.tombstoned
                or admission.acquired.cancelled()
                or boundary.source_generation != self._capture_generation
                or (
                    owner is not None
                    and (
                        not owner.active
                        or owner.source != self._capture_source
                        or owner.generation != self._capture_generation
                    )
                )
            ):
                return False
            admission.issued = True
            admission.ticket._issued_at = boundary
            admission.ticket._on_issued = None
            admission.ticket._on_refused = None
            return True

    def _native_return(self, admission: _WriteAdmission, outcome: str | BaseException) -> None:
        if admission.device_id == "ble_mesh":
            boundary = self._next_capture_provenance("native")
            self.advance_mesh_creation_floor(boundary)
            admission.ticket.mark_settled(outcome, boundary)
        else:
            admission.ticket.mark_settled(outcome)

    def fail_mesh(self, error: Exception) -> None:
        """Latch the existing adapter fatal for a noncooperative owner effect."""
        self._fail_mesh(error)

    def _fail_mesh(self, error: Exception) -> None:
        if self._mesh_failed:
            return
        self._mesh_failed = True
        self._mesh_fatal = True
        self.revoke_mesh_waiting()
        logger.error("MESH_SINK_FAILED %s", type(error).__name__)

    def register_mesh_sink(
        self,
        callback: Callable[[MeshIngress], None],
        *,
        want_fields: Callable[[str], frozenset[str] | None],
        want_inventory: Callable[[], bool] = lambda: True,
    ) -> Callable[[], None]:
        """Install authoritative ingress before any async delivery; remove idempotently.

        ``None`` field scope closes that peripheral; an empty set admits metadata.
        Inventory scope is independent, so capacity recovery can keep receiving
        existing reads while fields are closed. Registered mesh full-read batches
        carry metadata only: state/capabilities come from the admitted owner.
        """
        sink = MeshSink(callback, want_fields, want_inventory)
        self._mesh_sinks.append(sink)

        def remove() -> None:
            if sink in self._mesh_sinks:
                self._mesh_sinks.remove(sink)

        return remove

    def _mesh_deliver(self, event: MeshIngress, sinks: Iterable[MeshSink]) -> None:
        if not self.mesh_admission_open:
            return
        try:
            for sink in tuple(sinks):
                if sink in self._mesh_sinks:
                    sink.callback(event)
        except Exception as error:
            self._fail_mesh(error)

    def _mesh_control_sinks(self) -> tuple[MeshSink, ...]:
        if not self.mesh_admission_open:
            return ()
        try:
            return tuple(sink for sink in self._mesh_sinks if sink.want_inventory())
        except Exception as error:
            self._fail_mesh(error)
            return ()

    def _mesh_control(self, event: MeshIngress) -> None:
        self._mesh_deliver(event, self._mesh_control_sinks())

    def _mesh_fields(self, peripheral_id: str) -> tuple[tuple[MeshSink, frozenset[str]], ...]:
        if not self.mesh_admission_open:
            return ()
        try:
            return tuple(
                (sink, fields)
                for sink in tuple(self._mesh_sinks)
                if (fields := sink.want_fields(peripheral_id)) is not None
            )
        except Exception as error:
            self._fail_mesh(error)
            return ()

    def _mesh_capture(
        self,
        peripheral_id: str,
        snapshot: _PeripheralSnapshot,
        boundary: CaptureProvenance,
        scopes: tuple[tuple[MeshSink, frozenset[str]], ...],
        *,
        complete: bool,
        mask: _PeripheralMask | None = None,
    ) -> MeshMetadata:
        display = snapshot.variables.get("display_name")
        name = str(display.value) if display is not None and display.value else None
        metadata = MeshMetadata(
            "ble_mesh",
            peripheral_id,
            name or _resolve_name({}, snapshot, peripheral_id),
            kind_for_peripheral_type(snapshot.peripheral_type),
            snapshot.peripheral_type,
        )
        admitted_fields = frozenset().union(*(fields for _, fields in scopes))
        primitive_fields = {
            field_name: PrimitiveField(
                field_name,
                str(variable.value),
                variable.externally_settable,
                variable.timestamp
                if isinstance(variable.timestamp, int) and not isinstance(variable.timestamp, bool)
                else int(variable.timestamp)
                if isinstance(variable.timestamp, float) and math.isfinite(variable.timestamp)
                else None,
            )
            for field_name, variable in snapshot.variables.items()
            if field_name in admitted_fields and variable.value is not None
        }
        for sink, fields in scopes:
            reliable = bool(fields) and (
                complete
                or (
                    mask is not None
                    and mask.reliable
                    and mask.reported.intersection(fields) <= snapshot.variables.keys()
                    and not mask.removed.intersection(fields).intersection(snapshot.variables)
                )
            )
            values = tuple(value for name, value in primitive_fields.items() if name in fields)
            self._mesh_deliver(
                MeshCapture(
                    boundary,
                    metadata,
                    PrimitiveCapture(
                        values,
                        complete=complete and bool(fields),
                        reliable=reliable,
                        reported=mask.reported.intersection(fields)
                        if reliable and mask
                        else frozenset(),
                        removed=mask.removed.intersection(fields)
                        if reliable and mask
                        else frozenset(),
                    ),
                ),
                (sink,),
            )
        return metadata

    @staticmethod
    def _mesh_carrier(
        metadata: MeshMetadata, boundary: CaptureProvenance, *, complete: bool
    ) -> BrilliantDevice:
        """Routing metadata only; typed ingress/owner owns all observed state."""
        return BrilliantDevice(
            metadata.device_id,
            metadata.peripheral_id,
            metadata.name,
            metadata.kind,
            peripheral_type=metadata.peripheral_type,
            capture_provenance=boundary,
            capture_complete=complete,
        )

    @property
    def capture_generation(self) -> int:
        with self._generation_lock:
            return self._capture_generation

    @property
    def own_device_id(self) -> str | None:
        """Return the local panel's bus device_id once start() has committed."""
        return self._own_device_id

    @property
    def capture_sequence(self) -> int:
        """Latest allocated boundary, including undelivered pushes and empty reads."""
        return self._capture_sequence

    @property
    def privacy_revocation(self) -> CaptureProvenance | None:
        if self._shutting_down:
            return CaptureProvenance(self._capture_generation, self._capture_sequence)
        return self._privacy_revocation

    def _capture_privacy_revocation(
        self, device_id: str, boundary: CaptureProvenance, peripherals: Iterable[Any]
    ) -> None:
        """Retain denial ordering even when its callbacks are delayed or coalesced away."""
        if (
            device_id != self._own_device_id
            or boundary.source_generation != self._capture_generation
        ):
            return
        hardware = [
            p
            for p in peripherals
            if kind_for_peripheral_type(int(p.peripheral_type)) is DeviceKind.HARDWARE
        ]
        var = hardware[0].variables.get("privacy_toggle") if len(hardware) == 1 else None
        if var is not None and str(_coerce_scalar(var.value)).strip() == "0":
            return
        previous = self._privacy_revocation
        if previous is None or boundary.sequence > previous.sequence:
            self._privacy_revocation = boundary

    def _capture_generation_snapshot(self) -> int:
        with self._generation_lock:
            session, generation = self._session, self._capture_generation
        if generation > self._applied_capture_generation:
            # A ready write/push can run ahead of the foreign hook's queued
            # fanout. Reset eras/privacy before recording new-generation data.
            self._apply_reconnect(session, generation, from_hook=False)
        return generation

    def _next_capture_provenance(self, origin: str = "capture") -> CaptureProvenance:
        return self._allocate_capture_provenance(origin, self._capture_generation_snapshot())

    def _allocate_capture_provenance(
        self, origin: str, generation: int, *, captured_at: float | None = None
    ) -> CaptureProvenance:
        self._capture_sequence += 1
        return CaptureProvenance(
            generation,
            self._capture_sequence,
            incarnation=self._capture_source,
            origin=origin,
            captured_at=self._clock() if captured_at is None else captured_at,
        )

    def reserve_mesh_boundary(self, origin: str) -> CaptureProvenance:
        """Reserve a loop-local event, applying any pending generation fanout inline."""
        return self._next_capture_provenance(origin)

    def _field_capture(
        self,
        boundary: CaptureProvenance,
        device_id: str,
        peripheral_id: str,
        names: Mapping[str, Any],
        *,
        complete: bool = False,
    ) -> CaptureProvenance:
        if device_id == "ble_mesh":
            return boundary
        fields = set(names)
        if complete:
            fields.update(
                name
                for owner, peripheral, name in self._field_eras
                if (owner, peripheral) == (device_id, peripheral_id)
            )
        return replace(
            boundary,
            field_eras=tuple(
                (name, self._field_eras.get((device_id, peripheral_id, name), 0)) for name in fields
            ),
        )

    async def start(self) -> None:
        """Connect to the bus following the poc-findings §2 recipe.

        Owns the observer and processor (assigns ``self._obs``/``self._proc``)
        BEFORE starting either, and unwinds a partial startup on any
        exception/cancellation, so a failure between the first allocation and
        the final commit can never strand a live processor (which owns the
        automatic-reconnect work) — #88.
        """
        # Deferred imports — see the module docstring. Never hoist these.
        import lib.protocol.message_bus_peer_service as mbps
        from lib.message_bus_api.observer_interface import RPCObserver
        from lib.protocol.processor import SinglePeerProcessor
        from thrift_types.message_bus.ttypes import SubscriptionRequest

        loop = asyncio.get_running_loop()
        session = self._begin_session()

        observer_cls = _make_observer_class(RPCObserver)
        # Bind this session's token into the observer's callbacks so a late push
        # from a torn-down prior session (a stale observer that outlived its
        # shutdown) is dropped rather than dispatched into — or resetting the
        # liveness clock of — the current session.
        obs = observer_cls(
            loop,
            lambda raw: self._dispatch_raw_device(raw, session),
            lambda: self._note_push(session),
        )
        try:
            # Own the observer BEFORE constructing/starting anything that can
            # fail — inside the try, so even a raising SinglePeerProcessor(...)
            # constructor unwinds the already-owned observer (#88).
            self._obs = obs
            proc = SinglePeerProcessor(
                socket_path=_SOCKET_PATH,
                my_name=self._my_name,
                handler=mbps.PeripheralServer(obs),
                client_class=mbps.MessageBusClient,
                loop=loop,
            )
            # Own the processor immediately too: it owns automatic-reconnect
            # work, so a failure past this point must be able to shut it down.
            self._proc = proc
            await proc.start()

            # Poll until the handshake completes (poc-findings §2). Fail fast on timeout.
            waited = 0.0
            while not proc.is_connected():
                if waited >= _CONNECT_TIMEOUT_S:
                    raise TimeoutError(
                        f"message bus did not connect within {_CONNECT_TIMEOUT_S:.0f}s"
                    )
                await asyncio.sleep(_CONNECT_POLL_S)
                waited += _CONNECT_POLL_S

            # Observer must start AFTER the processor is connected (poc-findings §2:
            # otherwise the observer's first client call hits a NoneType client).
            await obs.start(proc, None)

            own_device_id = obs.get_owning_device_id()
            obs.bind_device_ids(frozenset({own_device_id, *self._extra_device_ids}))

            async def resubscribe() -> None:
                # Re-issue EVERY subscription (own + extras): the closure runs at
                # connect time AND after each processor reconnect, where the bus
                # forgets all of this session's subscriptions.
                await obs.subscribe(SubscriptionRequest(device_id=own_device_id))
                for extra in self._extra_device_ids:
                    await obs.subscribe(SubscriptionRequest(device_id=extra))

            await resubscribe()
            self._resubscribe = resubscribe

            # The pilot showed the notification stream can die and recover with the
            # underlying connection (2026-06-12: pushes silently lost for minutes,
            # the observer's get_all mirror frozen, then both self-healed). Hook the
            # processor's reconnect signal so the bridge can re-reconcile the gap.
            # The lib does not document the callback's invocation thread, so marshal
            # the work onto the loop and scope it to this session (#88).
            def reconnect_hook(*args: Any, **kwargs: Any) -> None:
                generation = self._publish_reconnect(session)
                if generation is None:
                    return
                try:
                    same_loop = asyncio.get_running_loop() is loop
                except RuntimeError:
                    same_loop = False
                if same_loop:
                    self._apply_reconnect(session, generation)
                else:
                    loop.call_soon_threadsafe(self._apply_reconnect, session, generation)

            proc.add_reconnect_callback(reconnect_hook)

            # Start the stale-stream clock at connect time so a quiet-but-healthy
            # session reads as "old push", not "no push ever".
            self._note_push(session)

            # Commit: the session is fully live. Open admission (writes/dispatch/
            # reconnect) and mark readiness LAST so no earlier failure leaves a
            # half-started adapter usable.
            with self._generation_lock:
                self._shutting_down = False
                self._own_device_id = own_device_id
            logger.info("bus connected; owning device id=%s", own_device_id)
        except BaseException:
            # Unwind whatever was constructed/started — however far we got
            # (proc-start, handshake, observer start, any subscription) or if we
            # were cancelled. The shared close helper releases obs then proc.
            await self._close_bus_resources()
            raise

    def _require_started(self) -> tuple[Any, str]:
        """Return ``(observer, owning_device_id)`` or raise if not started.

        Returning the id as a guaranteed ``str`` (not ``str | None``) lets the
        callers pass it to :func:`normalize_peripheral` without a cast.
        """
        if self._obs is None or self._own_device_id is None:
            raise RuntimeError("RpcBusAdapter.start() must be called before use")
        return self._obs, self._own_device_id

    def _dispatch_raw_device(self, raw_device: Any, session: int | None = None) -> None:
        """Normalize a wanted changed device and dispatch by callback policy.

        A live per-callback scope predicate (``want_device``) is evaluated on
        the raw device id FIRST. Unwanted extra devices are dropped before
        snapshotting (issue #98); own-panel privacy denial is always captured.
        For a wanted device, every peripheral is captured into an IMMUTABLE
        primitive snapshot here and now (synchronously — the raw structs come
        from a mutable mirror, poc-findings §8b), but the expensive normalization
        is DEFERRED to delivery: a coalescing callback replaces its pending
        snapshot for this raw device with the newest one — discarding the
        superseded snapshot before it is ever normalized — while a lossless
        callback drains every snapshot in arrival order after any in-flight call.
        Legacy consumers recapture the whole device. Registered mesh ingress uses
        only frozen, sanitized delta masks to scope fields and reporting evidence.

        The device id comes from the RAW device itself (the bus device the
        peripherals actually live on — "ble_mesh" for mesh pushes, the own
        32-hex id otherwise), so each delivered BrilliantDevice carries its
        true owner and writes can be routed back. A missing/falsy raw id falls
        back to our own device id (the pre-M11 behaviour).

        This is the notification-admission choke point (runs synchronously on
        the observer's own loop, no interleaving await before the fence): a
        dispatch is dropped when the adapter is tearing down or when it belongs
        to a prior session (#88). ``session`` defaults to the current one for
        direct callers; the observer passes its bound session token.
        """
        if session is None:
            session = self._session
        if self._shutting_down or session != self._session:
            return
        raw_id = getattr(raw_device, "id", None)
        device_id = str(raw_id) if raw_id else self._own_device_id
        if device_id is None:
            return
        mesh_generation = None
        if device_id == "ble_mesh" and self._mesh_sinks:
            # Lifecycle fanout precedes every live scope decision. A hook after
            # this snapshot leaves the notification in the older generation.
            mesh_generation = self._capture_generation_snapshot()
            if self._shutting_down or session != self._session:
                return
        # Scope pre-filter (issue #98): decide which callbacks want THIS device
        # by its id BEFORE touching its peripherals. A device no registered
        # consumer currently wants — a mesh push while this panel is a mesh
        # standby, or the mesh device seen by the panel bridge — is dropped here
        # having done zero normalization and zero Variable allocation. Each
        # want_device predicate is opaque (str -> bool). The own-panel exception
        # preserves synchronous camera revocation independently of delivery.
        admitted = [
            (cb, coalesce_pushes)
            for cb, coalesce_pushes, want_device in list(self._change_cbs)
            if want_device is None or want_device(device_id)
        ]
        if mesh_generation is not None:
            self._dispatch_mesh_push(raw_device, admitted, session, mesh_generation)
            return
        if not admitted and device_id != self._own_device_id:
            return
        # Same defensive access as get_all(): a peripheral-less housekeeping
        # notification is routine, not worth a logger.exception from the
        # handler's broad catch.
        peripherals = getattr(raw_device, "peripherals", None)
        if not peripherals:
            return
        # Capture an immutable primitive snapshot of every peripheral NOW,
        # synchronously (issue #98). This is the only place the raw structs are
        # touched: no raw Thrift reference — peripheral or variable — is ever
        # retained past this point, only the plain-scalar snapshot, which the
        # notification-fed mirror can never mutate (poc-findings §8b). The
        # expensive normalize (Variable/BrilliantDevice construction, kind
        # lookup, name resolution) is deferred to delivery. The tuple of holders
        # is shared read-only across every admitted callback: the snapshot
        # inputs are immutable, and each holder memoizes its normalized
        # BrilliantDevice so a push delivered to several callbacks (the panel
        # bridge AND the lossless scene bridge on the own device) is normalized
        # at most once total — like main, which shared one BrilliantDevice.
        capture_provenance = self._next_capture_provenance("push")
        raw_peripherals = dict(peripherals)
        hardware_count = sum(
            kind_for_peripheral_type(int(raw.peripheral_type)) is DeviceKind.HARDWARE
            for raw in raw_peripherals.values()
        )
        snapshot = tuple(
            _PendingPeripheral(
                peripheral_id,
                _snapshot_peripheral(raw_peripheral),
                self._field_capture(
                    capture_provenance,
                    device_id,
                    peripheral_id,
                    dict(raw_peripheral.variables),
                ),
                hardware_count,
            )
            for peripheral_id, raw_peripheral in raw_peripherals.items()
        )
        self._capture_privacy_revocation(
            device_id, capture_provenance, (p.snapshot for p in snapshot)
        )
        for cb, coalesce_pushes in admitted:
            key = (device_id if coalesce_pushes else None, cb)
            pending = self._pending_pushes.setdefault(key, deque())
            if coalesce_pushes:
                # Discard this callback's superseded snapshot before it is ever
                # normalized — the discarded primitive copy never reaches the
                # expensive path (issue #98).
                pending.clear()
            pending.append((device_id, snapshot))
            if key in self._push_tasks:
                continue
            task = asyncio.ensure_future(self._drain_pushes(key, cb, session))
            self._push_tasks[key] = task
            self._track_task(task)

    def _dispatch_mesh_push(
        self,
        raw_device: Any,
        admitted: list[tuple[Callable[[BrilliantDevice], Awaitable[None]], bool]],
        session: int,
        generation: int,
    ) -> None:
        boundary: CaptureProvenance | None = None

        def push_boundary() -> CaptureProvenance:
            nonlocal boundary
            if boundary is None:
                boundary = self._allocate_capture_provenance("push", generation)
            return boundary

        if getattr(raw_device, "deleted", False) is True:
            sinks = self._mesh_control_sinks()
            if sinks:
                self._mesh_deliver(MeshInventory(push_boundary(), frozenset()), sinks)
            return
        peripherals = getattr(raw_device, "peripherals", None)
        if peripherals is None:
            return
        modified = getattr(raw_device, "modified_peripherals", None)
        count, candidates = _mesh_reports(modified, peripherals)
        if count > MESH_RECORD_LIMIT:
            self._mesh_control(MeshInventory(push_boundary(), None, count))
            return
        holders: list[_PendingPeripheral] = []
        legacy_variables = any(cb not in self._mesh_metadata_cbs for cb, _ in admitted)
        for pid, entry in candidates:
            if getattr(entry, "deleted", False) is True:
                sinks = self._mesh_control_sinks()
                if sinks:
                    self._mesh_deliver(MeshPeripheralAbsent(push_boundary(), pid), sinks)
                continue
            scopes = self._mesh_fields(pid)
            if not scopes:
                continue
            mask = _notification_mask(pid, entry) if entry is not None else None
            capture_boundary = push_boundary()
            fields = frozenset().union(*(names for _, names in scopes))
            snapshot = _snapshot_peripheral(
                peripherals[pid], None if legacy_variables else fields | {"display_name"}
            )
            metadata = self._mesh_capture(
                pid, snapshot, capture_boundary, scopes, complete=False, mask=mask
            )
            holder = _PendingPeripheral(pid, snapshot, capture_boundary, 0)
            holder.metadata_carrier = self._mesh_carrier(metadata, capture_boundary, complete=False)
            holders.append(holder)
        if not self.mesh_admission_open:
            return
        for cb, coalesce in admitted:
            if not holders:
                continue
            key = ("ble_mesh" if coalesce else None, cb)
            pending = self._pending_pushes.setdefault(key, deque())
            if coalesce:
                pending.clear()
            pending.append(("ble_mesh", tuple(holders)))
            if key not in self._push_tasks:
                task = asyncio.ensure_future(self._drain_pushes(key, cb, session))
                self._push_tasks[key] = task
                self._track_task(task)

    async def _drain_pushes(
        self,
        key: tuple[str | None, Callable[[BrilliantDevice], Awaitable[None]]],
        cb: Callable[[BrilliantDevice], Awaitable[None]],
        session: int,
    ) -> None:
        """Deliver queued whole-device snapshots serially for one callback.

        Each queued item is an immutable primitive snapshot; the expensive
        normalization runs HERE, right before delivery (issue #98), and is
        memoized on the shared per-peripheral holder so a push delivered to
        several callbacks normalizes at most once total — while a snapshot a
        coalescing consumer superseded (and cleared from the queue) is never
        normalized at all. Normalize runs inside the per-peripheral guard, so a
        normalize failure logs and skips that peripheral rather than killing the
        worker and dropping its siblings.

        Session-scoped (#88): a non-cooperative callback can keep this task
        alive past its own session's bounded teardown. If a new session has
        since started, stop draining and do NOT pop ``_push_tasks`` — that key
        may now hold the NEW session's live drain worker, and evicting it would
        let a duplicate worker spawn for it. The check is repeated inside the
        per-device loop too, so a session boundary that lands between two
        devices of one snapshot stops delivery immediately rather than draining
        the rest of that snapshot into the callback.
        """
        try:
            while True:
                if self._shutting_down or session != self._session:
                    return
                pending = self._pending_pushes.get(key)
                if not pending:
                    self._pending_pushes.pop(key, None)
                    return
                device_id, peripherals = pending.popleft()
                for pending_peripheral in peripherals:
                    if self._shutting_down or session != self._session:
                        return
                    try:
                        if device_id == "ble_mesh" and cb in self._mesh_metadata_cbs:
                            carrier = pending_peripheral.metadata_carrier
                            if carrier is not None:
                                await cb(carrier)
                                continue
                        # Normalize inside the guard so a normalize failure logs
                        # and skips this peripheral (as main's broad handler
                        # catch did) instead of killing the worker and silently
                        # dropping siblings/queued snapshots. Memoized on the
                        # shared holder: at most one normalize per delivered
                        # peripheral, reused across every consumer (issue #98).
                        device = pending_peripheral.normalized
                        if device is None:
                            device = replace(
                                normalize_peripheral(
                                    device_id,
                                    pending_peripheral.peripheral_id,
                                    pending_peripheral.snapshot,
                                ),
                                capture_provenance=pending_peripheral.capture_provenance,
                                capture_complete=False,
                                capture_hardware_count=pending_peripheral.hardware_count,
                            )
                            pending_peripheral.normalized = device
                        await cb(device)
                    except Exception:
                        logger.exception("bus change callback failed; continuing")
        finally:
            if session == self._session:
                self._push_tasks.pop(key, None)

    def _spawn(self, coro: Awaitable[None]) -> None:
        """Schedule *coro* on the running loop, retaining a strong reference."""
        task = asyncio.ensure_future(coro)
        self._track_task(task)

    def _track_task(self, task: asyncio.Task[None]) -> None:
        """Retain *task* until completion."""
        self._pending_tasks.add(task)
        task.add_done_callback(self._pending_tasks.discard)

    def _note_push(self, session: int | None = None) -> None:
        """Record that an inbound push arrived (stale-stream watchdog clock).

        Epoch-gated (#88): a late push from a torn-down prior session must not
        reset the new session's watchdog clock. ``session`` defaults to the
        current one for direct callers; the observer passes its bound token.
        """
        if session is not None and session != self._session:
            return
        self._last_push = self._clock()

    def seconds_since_last_push(self) -> float | None:
        """Seconds since the last inbound push; None before the first one."""
        if self._last_push is None:
            return None
        return self._clock() - self._last_push

    def _note_reconnect(self) -> None:
        """Record that the processor reconnected (reconnect-rate clock)."""
        self._reconnect_times.append(self._clock())
        # The library hook marshals onto the loop; the admission fence in
        # _on_proc_reconnect has already passed, before asynchronous fan-out.
        if self._diagnostics is not None:
            self._diagnostics.note_bus_reconnect()

    def recent_reconnects(self, window_s: float) -> int:
        """Count processor reconnects within the last *window_s* seconds.

        Prunes older timestamps as a side effect so the buffer stays bounded
        even through a sustained storm (the run loop queries every tick).
        """
        cutoff = self._clock() - window_s
        self._reconnect_times = [t for t in self._reconnect_times if t >= cutoff]
        return len(self._reconnect_times)

    def on_reconnect(self, cb: Callable[[], Awaitable[None]]) -> None:
        """Add a callback fired after the bus session reconnects."""
        self._reconnect_cbs.append(cb)

    def _on_proc_reconnect(self, session: int | None = None) -> None:
        """Processor reconnect signal (runs on the loop) → async fan-out.

        ``start()`` registers a wrapper that absorbs the lib's undocumented
        callback args, marshals this onto the loop, and passes the session
        token. A reconnect proves the stream is alive again, so the stale clock
        resets here — otherwise the watchdog could tear down a session that just
        recovered.

        Reconnect-admission fence (#88): dropped once the adapter is tearing
        down, or if it belongs to a prior session — otherwise a stale reconnect
        would reset the new session's clocks and spawn work against it.
        """
        if session is None:
            session = self._session
        generation = self._publish_reconnect(session)
        if generation is not None:
            self._apply_reconnect(session, generation)

    def _publish_reconnect(self, session: int) -> int | None:
        """The native hook's linearization point; no callbacks under this lock."""
        with self._generation_lock:
            if self._shutting_down or session != self._session:
                return None
            self._capture_generation += 1
            return self._capture_generation

    def _apply_reconnect(self, session: int, generation: int, *, from_hook: bool = True) -> None:
        with self._generation_lock:
            if self._shutting_down or session != self._session:
                return
            generation = max(generation, self._capture_generation)
        if from_hook:
            self._note_push()
            self._note_reconnect()
        if generation <= self._applied_capture_generation:
            return
        self._applied_capture_generation = generation
        logger.warning("bus processor reconnected; re-subscribing and re-reconciling")
        self._privacy_revocation = None
        self._field_eras.clear()
        self._mesh_control(
            MeshGeneration(self._allocate_capture_provenance("lifecycle", generation))
        )
        self._spawn(self._after_reconnect(session))

    async def _after_reconnect(self, session: int | None = None) -> None:
        """Re-subscribe (belt-and-braces) then notify the bridge to reconcile.

        Session-scoped (#88), like :meth:`_drain_pushes`: a slow or
        non-cooperative reconnect callback can keep this coroutine alive past
        its session's bounded teardown, so re-check the token after each await
        and stop before re-subscribing the new session's observer or firing
        bridge reconciles against it. ``session`` defaults to the current one
        for direct callers; ``_on_proc_reconnect`` passes its bound token.
        """
        if session is None:
            session = self._session
        if self._shutting_down or session != self._session:
            return
        if self._resubscribe is not None:
            try:
                await self._resubscribe()
            except Exception:
                logger.exception("re-subscribe after reconnect failed")
        for cb in list(self._reconnect_cbs):
            if self._shutting_down or session != self._session:
                return
            try:
                await cb()
            except Exception:
                logger.exception("reconnect callback failed")

    async def get_all(self, *, include_extras: bool = True) -> list[BrilliantDevice]:
        """Return the normalized peripherals of every bridged bus device.

        Fetches the panel's own CONTROL device plus each configured extra
        (e.g. "ble_mesh"), each via the SCOPED ``obs.get_device(device_id)``
        rather than ``obs.get_all()`` (whole home graph, poc-findings §5) —
        same data at a fraction of the work, which matters now that the hot
        poll calls this every couple of seconds. Each peripheral is normalized
        with the device id it actually lives on so writes can be routed back.

        A device that comes back missing/peripheral-less is warned about and
        skipped — an absent extra (e.g. a home with no mesh devices) must
        never fail the whole snapshot.

        The panel RPC layer's ``TimeoutError`` deliberately propagates so each
        caller can apply its own policy (best-effort hot poll versus fatal
        startup/reconcile).

        ``include_extras=False`` restricts a standby hot poll to the panel's
        own device. Full reads remain the default for reconcile callers.

        With a mesh sink installed, mesh entries are metadata-only carriers;
        observations/capabilities belong to typed ingress and owner materialization.
        Inventory is delivered before extracting any fields, including empty maps.
        """
        obs, own_id = self._require_started()
        devices: list[BrilliantDevice] = []
        device_ids = (own_id, *self._extra_device_ids) if include_extras else (own_id,)
        for device_id in device_ids:
            boundary = self._next_capture_provenance("read")
            raw_device = await asyncio.wait_for(
                obs.get_device(device_id),
                timeout=_READ_DEADLINE_S,
            )
            boundary = replace(boundary, completed_at=self._clock())
            if raw_device is None or getattr(raw_device, "peripherals", None) is None:
                if device_id == "ble_mesh":
                    self._mesh_control(MeshScopeUnknown(boundary))
                self._capture_privacy_revocation(device_id, boundary, ())
                label = "own device" if device_id == own_id else "extra device"
                logger.warning("%s id=%s not returned by get_device()", label, device_id)
                continue
            if device_id == "ble_mesh" and self._mesh_sinks:
                count = len(raw_device.peripherals)
                ids = frozenset(raw_device.peripherals) if count <= MESH_RECORD_LIMIT else None
                # Capacity uses every raw ID. Only a read fenced against creation
                # needs to compare supported membership with existing owners.
                supported = None
                if ids is not None and boundary.sequence < self.mesh_creation_floor:
                    supported = frozenset(
                        pid
                        for pid in ids
                        if kind_for_peripheral_type(
                            int(raw_device.peripherals[pid].peripheral_type)
                        )
                        in AUX_SPECS
                    )
                self._mesh_control(MeshInventory(boundary, ids, count, supported))
                if ids is None:
                    continue
                for pid in raw_device.peripherals:
                    scopes = self._mesh_fields(pid)
                    if not scopes:
                        continue
                    fields = frozenset().union(*(names for _, names in scopes))
                    snapshot = _snapshot_peripheral(
                        raw_device.peripherals[pid], fields | {"display_name"}
                    )
                    metadata = self._mesh_capture(pid, snapshot, boundary, scopes, complete=True)
                    if self.mesh_admission_open:
                        devices.append(self._mesh_carrier(metadata, boundary, complete=True))
                continue
            raw_peripherals = dict(raw_device.peripherals)
            self._capture_privacy_revocation(device_id, boundary, raw_peripherals.values())
            devices.extend(
                replace(
                    normalize_peripheral(device_id, peripheral_id, raw_peripheral),
                    capture_provenance=self._field_capture(
                        boundary,
                        device_id,
                        peripheral_id,
                        dict(raw_peripheral.variables),
                        complete=True,
                    ),
                )
                for peripheral_id, raw_peripheral in raw_peripherals.items()
            )
        return devices

    async def get_peripheral(self, device_id: str, peripheral_id: str) -> BrilliantDevice | None:
        """Return real variables for an explicit scoped compatibility read.

        Owned mesh ingress runs first. Resident slider backup/read-back also uses
        this API without a load owner and must retain its switch_config variables.
        """
        obs, _ = self._require_started()
        boundary = self._next_capture_provenance("read")
        raw = await obs.get_peripheral(device_id, peripheral_id)
        boundary = replace(boundary, completed_at=self._clock())
        if raw is None:
            if device_id == "ble_mesh":
                self._mesh_control(MeshPeripheralAbsent(boundary, peripheral_id))
            return None
        if device_id == "ble_mesh" and self._mesh_sinks:
            scopes = self._mesh_fields(peripheral_id)
            if scopes:
                # Scoped reads are also an explicit compatibility data request,
                # including resident slider backup/read-back without a load owner.
                raw = _snapshot_peripheral(raw)
                self._mesh_capture(peripheral_id, raw, boundary, scopes, complete=True)
        return replace(
            normalize_peripheral(device_id, peripheral_id, raw),
            capture_provenance=self._field_capture(
                boundary,
                device_id,
                peripheral_id,
                dict(raw.variables),
                complete=True,
            ),
        )

    def on_change(
        self,
        cb: Callable[[BrilliantDevice], Awaitable[None]],
        *,
        coalesce_pushes: bool = True,
        want_device: Callable[[str], bool] | None = None,
        mesh_metadata_only: bool = False,
    ) -> None:
        """Register a change callback fired by :meth:`_dispatch_raw_device`.

        May be called more than once: the panel bridge and the mesh publisher
        each consume the same bus stream, so changes fan out to ALL callbacks.

        *want_device* is a live device-id scope predicate (``None`` = wants
        every device). :meth:`_dispatch_raw_device` evaluates it BEFORE
        normalizing a push, so a device no registered callback wants is dropped
        with zero normalization/allocation (issue #98). The adapter stays
        Bridge/mesh-agnostic — it only ever calls an opaque ``str -> bool``.

        ``mesh_metadata_only`` opts an owner-driven mesh consumer into metadata
        carriers. Other callbacks retain real variables; wired delivery is unchanged.
        """
        self._change_cbs.append((cb, coalesce_pushes, want_device))
        if mesh_metadata_only:
            self._mesh_metadata_cbs.add(cb)

    def consume_write_timeout(self) -> bool:
        """Return and clear the outbound-write timeout latch."""
        timed_out = self._write_timed_out
        self._write_timed_out = False
        return timed_out

    def try_supersede(self, ticket: AdmissionTicket, new_payload: list[VarSet]) -> bool:
        admission = self._write_admissions.get(ticket)
        values = {item.name: item.value for item in new_payload}
        if (
            admission is None
            or self._shutting_down
            or admission.session != self._session
            or admission.issued
            or admission.tombstoned
            or admission.acquired.cancelled()
            or admission.result.done()
            or admission.write_class is not WriteClass.INTERACTIVE_LATEST
            or not values.keys() >= admission.values.keys()
            or (
                admission.device_id == "ble_mesh"
                and not self._mesh_eligible(ticket, admission.peripheral_id)
            )
        ):
            return False
        # The ticket cannot jump another admission for the same RPC target.
        waiters = self._write_waiters.get(admission.device_id, [])
        after = waiters[waiters.index(admission) + 1 :] if admission in waiters else waiters
        if any(item.peripheral_id == admission.peripheral_id for item in after):
            return False
        predecessor, previous_acquired = admission.result, admission.acquired
        logger.debug(
            "set_variables(%s) superseded before issue; old keys=%s; new keys=%s",
            admission.record.label,
            sorted(admission.values),
            sorted(values),
        )
        # D12: replace the payload in place, retaining the predecessor's queue
        # position. The survivor does not re-arrive: P1 class FIFO orders slots
        # by original arrival, not payload revisions. This preserves baseline
        # order and prevents slider revisions from starving their own slot by
        # repeatedly moving it to the tail. The same-peripheral guard above
        # separately preserves higher-precedence per-target order and barriers.
        admission.values = values
        admission.result = asyncio.get_running_loop().create_future()
        admission.acquired = asyncio.get_running_loop().create_future()
        # No await: payload replacement and predecessor settlement are atomic.
        predecessor.set_result(Superseded())
        if not previous_acquired.done():
            previous_acquired.set_result(None)
        if self._diagnostics is not None:
            self._diagnostics.note_superseded()
        return True

    def _serve_next(self, device_id: str) -> None:
        if device_id in self._write_serving:
            return
        waiters = self._write_waiters.get(device_id, [])
        if not waiters:
            return
        # Per-target order > effective class priority > FIFO. Only the first
        # waiter for each target is eligible, including aged maintenance.
        seen: set[str] = set()
        eligible: list[_WriteAdmission] = []
        for item in waiters:
            if item.peripheral_id not in seen:
                eligible.append(item)
                seen.add(item.peripheral_id)
        now = self._clock()

        def priority(item: _WriteAdmission) -> bool:
            return (
                item.write_class is WriteClass.MAINTENANCE
                and now - item.record.queued_at < _MAINTENANCE_AGE_S
                and item.bypasses < _MAINTENANCE_BYPASSES
            )

        selected = min(eligible, key=priority)
        waiters.remove(selected)
        self._write_serving[device_id] = selected
        selected.ready.set()

    def _cancel_waiting(self, ticket: AdmissionTicket) -> None:
        admission = self._write_admissions.pop(ticket, None)
        ticket._cancel_waiting = None
        if admission is None and ticket in self._mesh_preparing and ticket.issued_at is None:
            self._refuse_mesh_ticket(ticket)
        if admission is not None and not admission.issued and admission.task is not None:
            admission.tombstoned = True
            if admission.device_id == "ble_mesh":
                self._refuse_mesh_issue(admission)
            else:
                admission.ticket.mark_settled(WriteCancelled())
            admission.task.cancel()

    async def set_variables(
        self,
        device_id: str,
        peripheral_id: str,
        sets: list[VarSet],
        *,
        write_class: WriteClass = WriteClass.INTERACTIVE_FIFO,
        ticket: AdmissionTicket | None = None,
    ) -> WriteResult:
        """Admit a write; the response deadline still starts after lock acquisition.

        Superseded callers settle without an error. The lane reuses their ticket
        for the replacement, so it observes the same native write, never a copy.
        Caller cancellation tombstones waiting work; issued RPCs retain the lock.
        """
        obs, _ = self._require_started()
        if self._shutting_down:
            raise RuntimeError("bus adapter shutting down; write rejected")
        ticket = AdmissionTicket() if ticket is None else ticket
        admission = self._write_admissions.get(ticket)
        values = {s.name: s.value for s in sets}
        if (
            ticket in self._mesh_preparing
            and ticket.issued_at is None
            and isinstance(ticket.outcome, WriteCancelled)
        ):
            raise WriteCancelled()
        if admission is None and (
            ticket.settled
            or ticket._owner is not None
            and not (ticket._owner is self and ticket in self._mesh_preparing)
        ):
            raise TicketAdoptionError("admission ticket belongs to another or completed write")
        if admission is not None and (
            admission.session != self._session
            or (admission.device_id, admission.peripheral_id) != (device_id, peripheral_id)
            or admission.values != values
            or admission.write_class is not write_class
        ):
            raise TicketAdoptionError("admission ticket does not match this write")
        if device_id == "ble_mesh" and not self._mesh_eligible(ticket, peripheral_id):
            if admission is not None and not admission.issued:
                self._cancel_waiting(ticket)
            else:
                self._refuse_mesh_ticket(ticket)
            raise WriteCancelled()
        if admission is None:
            ticket._owner = self
            loop = asyncio.get_running_loop()
            admission = _WriteAdmission(
                ticket,
                device_id,
                peripheral_id,
                values,
                write_class,
                self._session,
                _WriteRecord(label=f"{device_id}/{peripheral_id}", queued_at=self._clock()),
                asyncio.Event(),
                loop.create_future(),
                loop.create_future(),
            )
            self._write_admissions[ticket] = admission
            ticket._cancel_waiting = lambda: self._cancel_waiting(ticket)
            self._write_waiters.setdefault(device_id, []).append(admission)
            task = asyncio.create_task(self._run_write(obs, admission), name=admission.record.label)
            admission.task = task
            self._write_tasks.add(task)
            task.add_done_callback(lambda done: self._finish_admission(admission, done))
            self._serve_next(device_id)
        result, acquired = admission.result, admission.acquired
        try:
            # Await directly so Task.cancel() synchronously tombstones this
            # future, even before the caller gets its next event-loop turn.
            await acquired
            # Python 3.10 wait_for can swallow caller cancellation when its
            # future finishes concurrently. wait preserves that cancellation
            # without cancelling the independently owned admission result.
            done, _ = await asyncio.wait({result}, timeout=_WRITE_DEADLINE_S)
            if done:
                return result.result()
            admission.record.detached = True
            logger.warning(
                "set_variables(%s) unresolved after %.0fs; detaching from the caller "
                "(RPC keeps running, device lock held; queue wait %.3fs)",
                admission.record.label,
                _WRITE_DEADLINE_S,
                self._queue_wait(admission.record),
            )
            raise asyncio.TimeoutError
        except asyncio.CancelledError:
            if result is not admission.result:
                # Cancellation of an already superseded caller cannot revoke
                # the replacement's independently owned admission.
                raise
            if not admission.issued and admission.task is not None:
                self._cancel_waiting(ticket)
            raise
        finally:
            if not (
                result.done()
                and not result.cancelled()
                and result.exception() is None
                and isinstance(result.result(), Superseded)
            ):
                self._write_admissions.pop(ticket, None)
                ticket._cancel_waiting = None

    def _finish_admission(self, admission: _WriteAdmission, task: asyncio.Task[str]) -> None:
        if not admission.issued and not admission.ticket.settled:
            if admission.device_id == "ble_mesh":
                self._refuse_mesh_issue(admission)
            else:
                admission.ticket.mark_settled(WriteCancelled())
        self._settle_write(task, admission=admission)
        if not admission.acquired.done():
            admission.acquired.set_result(None)
        if not admission.result.done():
            if task.cancelled():
                admission.result.set_exception(WriteCancelled())
                admission.result.exception()
            elif (error := task.exception()) is not None:
                admission.result.set_exception(error)
                # A detached/cancelled caller may never retrieve this future.
                admission.result.exception()
            else:
                admission.result.set_result(task.result())
        waiters = self._write_waiters.get(admission.device_id, [])
        if admission in waiters:
            waiters.remove(admission)
        if self._write_serving.get(admission.device_id) is admission:
            del self._write_serving[admission.device_id]
        self._serve_next(admission.device_id)

    async def _run_write(self, obs: Any, admission: _WriteAdmission) -> str:
        """Keep native task ownership independent of waiter/ticket membership."""
        await admission.ready.wait()
        lock = self._write_locks.setdefault(admission.device_id, asyncio.Lock())
        async with lock:
            if (
                admission.session != self._session
                or self._shutting_down
                or admission.acquired.cancelled()
            ):
                raise asyncio.CancelledError
            record, acquired = admission.record, admission.acquired
            record.started_at = self._clock()
            if not acquired.done():
                acquired.set_result(None)
            logger.debug(
                "set_variables(%s) acquired device lock after %.3fs queue wait",
                record.label,
                self._queue_wait(record),
            )
            cap = asyncio.get_running_loop().call_later(_WRITE_HARD_CAP_S, self._cap_write, record)
            try:
                # Wired issue follows lock acquisition without an await; reuse
                # its stamp to preserve the existing write clock-read budget.
                boundary = replace(
                    self._next_capture_provenance("issue")
                    if admission.device_id == "ble_mesh"
                    else self._allocate_capture_provenance(
                        "issue", self._capture_generation_snapshot(), captured_at=record.started_at
                    ),
                    issued_values=tuple(admission.values.items()),
                )
                if admission.device_id == "ble_mesh":
                    if not self._prepare_mesh_issue(admission, boundary):
                        self._refuse_mesh_issue(admission)
                        raise WriteCancelled()
                else:
                    admission.issued = True
                    try:
                        for name in admission.values:
                            key = (admission.device_id, admission.peripheral_id, name)
                            self._field_eras[key] = self._field_eras.get(key, 0) + 1
                        admission.ticket.mark_issued(
                            self._field_capture(
                                boundary,
                                admission.device_id,
                                admission.peripheral_id,
                                admission.values,
                            )
                        )
                    except Exception as error:
                        logger.warning("WIRED_ISSUE_CALLBACK_FAILED %s", type(error).__name__)
                if admission.write_class is not WriteClass.MAINTENANCE:
                    for waiter in self._write_waiters.get(admission.device_id, []):
                        if waiter.write_class is WriteClass.MAINTENANCE:
                            waiter.bypasses += 1
                if admission.device_id == "ble_mesh" and not self._commit_mesh_issue(
                    admission, boundary
                ):
                    self._refuse_mesh_issue(admission)
                    raise WriteCancelled()
                response = await obs.request_set_variables_in_peripheral(
                    admission.peripheral_id,
                    admission.values,
                    device_id=admission.device_id,
                )
                receipt = _normalize_receipt(response)
                self._native_return(admission, receipt)
            except asyncio.CancelledError:
                if admission.issued:
                    self._native_return(admission, WriteCancelled())
                    logger.info("set_variables(%s) cancelled at session teardown", record.label)
                raise
            except Exception as error:
                if admission.issued:
                    self._native_return(admission, error)
                if record.detached:
                    logger.warning(
                        "detached set_variables(%s) failed after %.1fs (queue wait %.3fs)",
                        record.label,
                        self._rpc_elapsed(record),
                        self._queue_wait(record),
                        exc_info=True,
                    )
                raise
            finally:
                cap.cancel()
        if record.detached:
            logger.warning(
                "detached set_variables(%s) completed after %.1fs (queue wait %.3fs); receipt: %s",
                record.label,
                self._rpc_elapsed(record),
                self._queue_wait(record),
                receipt,
            )
        else:
            logger.debug(
                "set_variables(%s) receipt: %s (rpc %.3fs, queue wait %.3fs)",
                record.label,
                receipt,
                self._rpc_elapsed(record),
                self._queue_wait(record),
            )
        return receipt

    def _cap_write(self, record: _WriteRecord) -> None:
        """Hard-cap timer: the RPC is still unresolved — latch a session rebuild."""
        logger.error(
            "set_variables(%s) still unresolved %.0fs after acquiring its device lock; "
            "latching session rebuild",
            record.label,
            _WRITE_HARD_CAP_S,
        )
        self._write_timed_out = True
        if self._diagnostics is not None:
            self._diagnostics.note_hard_cap()

    def _settle_write(self, task: asyncio.Task[str], *, admission: _WriteAdmission) -> None:
        """Done-callback: drop the strong ref and mark any exception retrieved.

        A detached caller never awaits its task, so without this asyncio would
        log "Task exception was never retrieved" at garbage collection.
        The diagnostics path reads ``self._clock()`` exactly once per settled write.
        The ``record.settled`` latch rejects repeat callbacks and double-recording.
        """
        self._write_tasks.discard(task)
        error = None if task.cancelled() else task.exception()
        record = admission.record
        if record.settled:
            return
        record.settled = True
        if self._diagnostics is None:
            return
        # Every native task reaches this boundary, including pre-step cancellation.
        # Its lock is released and the scheduler has not admitted the next write.
        settled_at = self._clock()
        queue_wait_s = rpc_s = None
        if record.started_at is not None:
            queue_wait_s = record.started_at - record.queued_at
            rpc_s = settled_at - record.started_at
        outcome: WriteOutcome
        if task.cancelled():
            outcome = "cancelled"
            if admission.tombstoned and not admission.issued:
                self._diagnostics.note_ticket_revoked_before_rpc()
        # These are distinct classes on Python 3.10; subclasses are ordinary errors.
        elif type(error) is TimeoutError:
            outcome = "timeout_bus"
        elif type(error) is asyncio.TimeoutError:
            outcome = "timeout_async"
        elif error is not None:
            outcome = "detached_late_error" if record.detached else "error"
        else:
            outcome = "detached_late_ok" if record.detached else "ok"
        self._diagnostics.note_write_settled(outcome, queue_wait_s, rpc_s)

    def _queue_wait(self, record: _WriteRecord) -> float:
        started = record.started_at if record.started_at is not None else self._clock()
        return started - record.queued_at

    def _rpc_elapsed(self, record: _WriteRecord) -> float:
        started = record.started_at if record.started_at is not None else record.queued_at
        return self._clock() - started

    async def _settle_writes(self) -> None:
        """Session teardown: cancel every outstanding write task, wait a bounded time.

        Stragglers that outlive _WRITE_SETTLE_TIMEOUT_S are logged and left to
        finish on their own: they stay strongly referenced in _write_tasks and
        their done-callback (_settle_write) still consumes any exception.
        """
        self.revoke_mesh_waiting()
        self._mesh_preparing.clear()
        admissions = tuple(self._write_admissions.values())
        for admission in admissions:
            admission.ticket._cancel_waiting = None
        self._write_admissions.clear()
        outstanding = [task for task in self._write_tasks if not task.done()]
        if not outstanding:
            return
        logger.warning(
            "cancelling %d outstanding bus write(s) at session teardown", len(outstanding)
        )
        for task in outstanding:
            task.cancel()
        _, pending = await asyncio.wait(outstanding, timeout=_WRITE_SETTLE_TIMEOUT_S)
        if pending:
            # The bounded teardown may detach a waiter from an uncooperative
            # RPC. Its ticket/physical lock still belong to the real outcome.
            for admission in admissions:
                if admission.task in pending and not admission.result.done():
                    admission.result.set_exception(WriteCancelled())
                    admission.result.exception()
            logger.error(
                "%d bus write(s) did not settle within %.0fs of cancellation; closing the "
                "observer anyway: %s",
                len(pending),
                _WRITE_SETTLE_TIMEOUT_S,
                sorted(task.get_name() for task in pending),
            )

    async def _settle_pending(self) -> None:
        """Session teardown: cancel every tracked callback task, wait a bounded time.

        Mirrors :meth:`_settle_writes` for the ``_pending_tasks`` collection
        (push-drain workers and reconnect fan-out): snapshot, cancel each, wait
        up to ``_PENDING_SETTLE_TIMEOUT_S``, then log any straggler and leave it
        tracked — its done-callback (``_pending_tasks.discard``) still removes it
        by identity when it finally ends, and the session token keeps it from
        touching a newer session. Kept separate from _settle_writes so #73's
        write semantics (the hard-cap / _write_timed_out latch) are untouched.
        """
        outstanding = [task for task in self._pending_tasks if not task.done()]
        if not outstanding:
            return
        logger.warning(
            "cancelling %d outstanding bus callback task(s) at session teardown",
            len(outstanding),
        )
        for task in outstanding:
            task.cancel()
        _, pending = await asyncio.wait(outstanding, timeout=_PENDING_SETTLE_TIMEOUT_S)
        if pending:
            logger.error(
                "%d bus callback task(s) did not settle within %.0fs of cancellation; "
                "closing the bus anyway",
                len(pending),
                _PENDING_SETTLE_TIMEOUT_S,
            )

    async def _shutdown_bus_resource(self, resource: Any, label: str) -> None:
        """Close one bus resource, logging ordinary failures without raising."""
        try:
            await resource.shutdown()
        except Exception:
            logger.exception("%s shutdown failed", label)

    def _resource_close_finished(self, task: asyncio.Task[None]) -> None:
        """Release a completed close-task reference and retrieve its outcome."""
        self._resource_close_tasks.discard(task)
        if not task.cancelled():
            task.exception()

    async def _close_bus_resources(self) -> None:
        """Release observer and processor within one total best-effort deadline.

        The single place that knows how to close these two resources, shared by
        :meth:`shutdown` and :meth:`start`'s partial-startup unwind so it runs
        correctly however far startup got. Clears ``self._obs``/``self._proc``
        first so a second call (double shutdown, or shutdown after a failed
        start) is a no-op rather than a double close.

        Each resource gets its own retained task so processor cleanup starts even
        if observer cleanup stalls. ``asyncio.wait`` applies one shared deadline
        without cancelling or awaiting cancellation-resistant stragglers. Any
        such task stays tracked process-wide and fences the supervisor's next
        adapter from allocating another peer until it settles.
        """
        obs = self._obs
        proc = self._proc
        self._obs = None
        self._proc = None
        close_tasks: list[asyncio.Task[None]] = []
        for resource, label in ((obs, "observer"), (proc, "processor")):
            if resource is None:
                continue
            task = asyncio.create_task(
                self._shutdown_bus_resource(resource, label),
                name=f"bus-{label}-shutdown",
            )
            self._resource_close_tasks.add(task)
            task.add_done_callback(self._resource_close_finished)
            close_tasks.append(task)
        if not close_tasks:
            return

        done, pending = await asyncio.wait(close_tasks, timeout=_RESOURCE_CLOSE_TIMEOUT_S)
        if pending:
            logger.error(
                "%d bus resource shutdown(s) did not settle within the %.0fs total "
                "deadline; retaining and fencing the stragglers: %s",
                len(pending),
                _RESOURCE_CLOSE_TIMEOUT_S,
                sorted(task.get_name() for task in pending),
            )
        for task in done:
            # Ordinary close failures are logged inside the task; only an
            # in-resource CancelledError can escape here.
            task.result()

    async def shutdown(self) -> None:
        """Best-effort teardown; tolerant of a never-started adapter.

        Order matters (#88): fence admission, settle the detached writes (#73)
        and then the tracked callback tasks, clear the push snapshots, and only
        then close the observer/processor — so no tracked callback can keep
        reconciling/publishing against a session whose bus is already gone.
        """
        with self._generation_lock:
            self._shutting_down = True
        await self._settle_writes()
        await self._settle_pending()
        # A cancelled _drain_pushes lands its CancelledError inside the awaited
        # cb() and can skip its own deque cleanup, so clear the snapshots
        # explicitly rather than relying on task self-cleanup.
        self._pending_pushes.clear()
        self._push_tasks.clear()
        self._mesh_sinks.clear()
        self._mesh_write_guard = None
        await self._close_bus_resources()


async def _await_if_coroutine(result: Any) -> None:
    """Await a borrowed firmware method's result when it is a coroutine."""
    if hasattr(result, "__await__"):
        await result


class HostedVirtualPeripheralAdapter(VirtualPeripheralHostProtocol):
    """Concrete :class:`VirtualPeripheralHostProtocol` backed by ``PeripheralHost``.

    All firmware imports (``lib.*`` / ``peripherals.*``) are deferred to runtime
    methods so this module imports cleanly on any machine without panel libraries,
    matching :mod:`brilliant_ha_mirror.hosting`.
    """

    def __init__(
        self,
        spec: VirtualPeripheralSpec,
        on_external_set: Callable[[str, Any], Awaitable[None]],
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        self._spec = spec
        self._on_external_set = on_external_set
        self._loop = loop
        self._host: Any = None
        self._instance: Any = None

    def _build_peripheral_class(self) -> Any:
        from peripherals.lib.peripheral_service.peripheral import (
            Peripheral,
            VariableSpec,
        )

        spec = self._spec
        on_ext = self._on_external_set
        adapter = self

        def _make_push(var_name: str) -> Callable[[Any], Awaitable[bool]]:
            async def _push(val: Any) -> bool:
                await on_ext(var_name, val)
                return True

            return _push

        def _build_variables() -> dict[str, Any]:
            specs: dict[str, Any] = {}
            for k, default_val in spec.initial_variables.items():
                is_settable = k in spec.settable_variables
                vtype = int if isinstance(default_val, int) else str
                specs[k] = VariableSpec(
                    vtype,
                    is_settable,
                    default_value=default_val,
                    push_func=_make_push(k) if is_settable else None,
                )
            return specs

        class _DynamicVirtualPeripheral(Peripheral):
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                super().__init__(*args, **kwargs)
                adapter._instance = self

            @property
            def name(self) -> str:
                return spec.peripheral_id

            @property
            def peripheral_type(self) -> int:
                return spec.peripheral_type

            def _my_variables(self) -> dict[str, Any]:
                return _build_variables()

        return _DynamicVirtualPeripheral

    async def start(self) -> None:
        if self._host is not None:
            return
        from lib.startables.startable import HostedStartableSpec
        from peripherals.lib.peripheral_service.peripheral_host import (
            PeripheralConfig,
            PeripheralHost,
        )

        try:
            import gflags

            flags = gflags.FLAGS
            try:
                _ = flags.message_bus_server_socket_path
            except gflags.UnparsedFlagAccessError:
                flags([""])
            flags.message_bus_server_socket_path = _SOCKET_PATH
        except ImportError:
            pass

        loop = self._loop or asyncio.get_running_loop()
        p_cls = self._build_peripheral_class()
        startable_id = self._spec.peripheral_id
        config = PeripheralConfig(startable_id, p_cls)
        host = PeripheralHost(
            loop=loop,
            startable_id=startable_id,
            startables_to_host=[HostedStartableSpec(startable_id, config, {})],
            parallel_registration_limit=1,
            raise_errors_for_lost_user_configured_data=False,
            message_bus_address_override=None,
        )
        try:
            await host.start()
        except BaseException:
            self._instance = None
            raise
        self._host = host

    async def set_variable(self, name: str, value: Any) -> None:
        instance = self._instance
        if instance is None:
            return
        try:
            from peripherals.lib.peripheral_service.peripheral import Peripheral

            update = Peripheral.__dict__.get("_set_value_internal")
            if update is not None:
                await _await_if_coroutine(update(instance, name, value, notify=True))
                return
        except ImportError:
            pass
        if hasattr(instance, "set_value"):
            await _await_if_coroutine(instance.set_value(name, value))

    async def shutdown(self) -> None:
        host = self._host
        self._host = None
        if host is None:
            self._instance = None
            return
        try:
            from peripherals.lib.peripheral_service.conditional_peripheral_host import (
                ConditionalPeripheralHost,
            )

            delete_impl = ConditionalPeripheralHost.__dict__.get("delete_peripheral")
            if delete_impl is not None:
                await _await_if_coroutine(
                    delete_impl(host, self._spec.peripheral_id, int(time.time() * 1000))
                )
        except ImportError:
            pass
        except Exception:
            logger.exception(
                "failed to delete hosted virtual peripheral %s during shutdown",
                self._spec.peripheral_id,
            )
        finally:
            self._instance = None
            if hasattr(host, "shutdown"):
                await _await_if_coroutine(host.shutdown())
