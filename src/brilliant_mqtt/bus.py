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
import time
from collections import deque
from collections.abc import Awaitable, Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, replace
from enum import Enum
from types import MappingProxyType
from typing import Any, NamedTuple

from brilliant_mqtt.bus_fence import RESOURCE_CLOSE_TASKS as _RESOURCE_CLOSE_TASKS
from brilliant_mqtt.bus_fence import fence_bus_start, run_bounded
from brilliant_mqtt.commands import VarSet
from brilliant_mqtt.diagnostics import ResponseDiagnostics, WriteOutcome
from brilliant_mqtt.model import (
    MESH_CAPACITY,
    BrilliantDevice,
    CaptureProvenance,
    DeviceKind,
    MeshInventory,
    Variable,
    kind_for_peripheral_type,
)
from brilliant_mqtt.protocols import (
    VirtualPeripheralHostProtocol,
    VirtualPeripheralSpec,
)
from brilliant_mqtt.slider_config import SWITCH_CONFIGURATION_TYPE
from brilliant_mqtt.write_admission import (
    AdmissionTicket,
    SettleOutcome,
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
# One total limit for a bus start. The panel library's own start and subscribe
# calls have none, and a call that never returned left the agent connected to
# the broker but silent (#391). Healthy connects take under a second. The limit
# is generous because a panel that always needed longer could never start. It
# must stay well below heartbeat.DEAD_WRITER_RETENTION_S, or the bus watchdog
# would lose the failure history between two attempts.
_START_TIMEOUT_S = 120.0
# Last-resort RPC backstops. Healthy panel calls complete in tens of
# milliseconds; these only prevent a wedged bus request from holding its
# caller forever.
_READ_DEADLINE_S = 5.0
# How much longer to wait for a read that ignores cancellation. Its late answer
# still counts, so a slow but working bus does not lose its session.
_READ_SETTLE_S = 10.0
_RESUBSCRIBE_TIMEOUT_S = 10.0
_RESUBSCRIBE_BACKOFF_S = 5.0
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
# How long closing one hosted virtual peripheral may hold up session teardown.
_HOSTED_CLOSE_TIMEOUT_S = 5.0
# How long hosting one virtual peripheral may take. A start that never returned
# kept the session from polling while the panel still showed as online (#391).
# Generous: the live pilot tools under tools/ allow 10 s for the same call.
_HOSTED_START_TIMEOUT_S = 30.0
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


class ReceiptClass(str, Enum):
    """Diagnostic-only shape of one set-variables response (#142).

    Derived from the PUBLIC schema (thrift_types b12fe27, message_bus.thrift):
    ``SetVariableResponse{1: i64 timestamp, 4: list<ModifiedVariable>
    modified_variables = []}``. What the panel returns for a same-value write
    has never been captured, so these classes are hypotheses for logs only.
    They never settle, confirm or reject a write, and never cross the
    ``BusClient`` boundary. See docs/issue-142-mode-noop-evidence.md.
    """

    # Schema-shaped, but the reported modifications do not cover the request.
    ACCEPTED = "accepted"
    # Every requested variable is reported modified to the requested value.
    CHANGED = "changed"
    # Schema-shaped with no reported modifications (unvalidated hypothesis).
    SAME_VALUE = "same_value"
    # The RPC raised.
    FAILED = "failed"
    # Not the public schema's shape.
    UNKNOWN = "unknown"


def classify_receipt(response: object, requested: Mapping[str, str]) -> ReceiptClass:
    """Classify a response by its public-schema shape; never raises."""
    try:
        timestamp = getattr(response, "timestamp", None)
        modified = getattr(response, "modified_variables", None)
        if type(timestamp) is not int or not isinstance(modified, list):
            return ReceiptClass.UNKNOWN
        reported: dict[str, str | None] = {}
        for item in modified:
            name = getattr(item, "variable_name", None)
            if not isinstance(name, str):
                return ReceiptClass.UNKNOWN
            variable = getattr(item, "variable", None)
            value = None if variable is None else getattr(variable, "value", None)
            reported[name] = value if isinstance(value, str) else None
        if not reported:
            return ReceiptClass.SAME_VALUE
        if requested and all(reported.get(key) == value for key, value in requested.items()):
            return ReceiptClass.CHANGED
        return ReceiptClass.ACCEPTED
    except Exception:
        return ReceiptClass.UNKNOWN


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
        "binding_reported",
        "revoked",
        "delivering",
    )

    def __init__(
        self,
        peripheral_id: str,
        snapshot: _PeripheralSnapshot,
        capture_provenance: CaptureProvenance,
        hardware_count: int,
        binding_reported: bool,
    ) -> None:
        self.peripheral_id = peripheral_id
        self.snapshot = snapshot
        self.capture_provenance = capture_provenance
        self.hardware_count = hardware_count
        self.binding_reported = binding_reported
        self.normalized: BrilliantDevice | None = None
        self.revoked = False
        self.delivering = False


def _settable(flag: object) -> bool:
    """Accept a native boolean or its integer encoding, never truthy strings."""
    return isinstance(flag, int) and flag == 1


def _snapshot_peripheral(raw: Any) -> _PeripheralSnapshot:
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
            _settable(raw_var.externally_settable),
            _coerce_timestamp(getattr(raw_var, "timestamp", None)),
        )
        for var_name, raw_var in dict(raw.variables).items()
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
    - ``kind`` from :func:`kind_for_peripheral_type`, with an instance-level
      check for switchable BLE mesh loads.
    - ``name`` from the ``display_name`` variable's value when present and
      non-empty, else the raw peripheral ``name``, else ``peripheral_id``.
    - ``variables`` is a dict of
      ``Variable(name, str(value), settable, timestamp_ms)``,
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
            externally_settable=_settable(raw_var.externally_settable),
            timestamp_ms=timestamp_ms,
        )

    # Require evidence on the load itself for every mesh primary. Reuse the
    # monitoring-only mapping so motion and telemetry survive loss of control.
    if device_id == "ble_mesh" and kind in (
        DeviceKind.LIGHT,
        DeviceKind.SWITCH,
        DeviceKind.ALWAYS_ON,
    ):
        on = variables.get("on")
        if on is None or not on.externally_settable or on.value not in ("0", "1"):
            kind = DeviceKind.ALWAYS_ON
        elif kind is DeviceKind.ALWAYS_ON:
            kind = DeviceKind.SWITCH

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


def _reported_mesh_bindings(
    notification: Any, peripherals: Mapping[str, _PeripheralSnapshot]
) -> frozenset[str]:
    """Identify reliable positive PID reports without trusting copied members."""
    if getattr(notification, "deleted", None) is not False:
        return frozenset()
    reports = getattr(notification, "modified_peripherals", None)
    if not isinstance(reports, (list, tuple)):
        return frozenset()
    missing = object()
    seen: set[str] = set()
    positive: set[str] = set()
    for report in reports:
        peripheral_id = getattr(report, "peripheral_id", None)
        if not isinstance(peripheral_id, str) or not peripheral_id:
            continue
        frozen = peripherals.get(peripheral_id)
        if frozen is None:
            continue
        if peripheral_id in seen:
            positive.discard(peripheral_id)
            continue
        seen.add(peripheral_id)
        fields = getattr(report, "modified_variables", None)
        if getattr(report, "deleted", None) is not False or not isinstance(fields, (list, tuple)):
            continue
        type_changed = getattr(report, "peripheral_type_changed", None)
        if type_changed is not None and not isinstance(type_changed, bool):
            continue
        declared_type = getattr(report, "peripheral_type", None)
        if declared_type is not None or type_changed:
            if (
                isinstance(declared_type, bool)
                or not isinstance(declared_type, int)
                or declared_type != frozen.peripheral_type
            ):
                continue
        field_names: set[str] = set()
        for field in fields:
            name = getattr(field, "variable_name", None)
            variable = getattr(field, "variable", missing)
            deletion_timestamp = getattr(field, "deletion_timestamp", missing)
            if (
                not isinstance(name, str)
                or not name
                or variable is missing
                or deletion_timestamp is missing
            ):
                break
            if name in field_names:
                break
            # Native updates carry a Variable, even when its value is None.
            # Only the frozen mirror supplies values; delta names and markers
            # establish whether this PID report agrees with that mirror.
            deletion = variable is None
            if deletion:
                if isinstance(deletion_timestamp, bool) or not isinstance(deletion_timestamp, int):
                    break
            elif deletion_timestamp is not None or getattr(variable, "name", None) != name:
                break
            # Updates require presence; deletions require absence.
            if deletion == (name in frozen.variables):
                break
            field_names.add(name)
        else:
            positive.add(peripheral_id)
    return frozenset(positive)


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
            dispatch: Callable[[Any, Any], None],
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
                self._dispatch(updated, notification)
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
        # Local ordering only: incremented exactly where raw observations are
        # captured and where a native write is issued. A processor reconnect
        # starts a new incomparable source generation.
        self._capture_generation = 0
        self._capture_sequence = 0
        self._latest_mesh_read: CaptureProvenance | None = None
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
        self._mesh_inventory_cbs: list[
            tuple[
                Callable[[MeshInventory], bool],
                Callable[[], frozenset[str]],
                Callable[[str], bool],
                Callable[[str], bool],
            ]
        ] = []
        self._reconnect_cbs: list[Callable[[], Awaitable[None]]] = []
        # Re-issues this session's subscription; bound as a closure in start()
        # so the reconnect path never needs panel imports of its own.
        self._resubscribe: Callable[[float | None], Awaitable[None]] | None = None
        self._mesh_subscription_pending = False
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
        # Reads that did not settle, by what they were reading.
        self._stuck_reads: dict[asyncio.Future[Any], str] = {}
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

    def on_mesh_inventory(
        self,
        callback: Callable[[MeshInventory], bool],
        *,
        tracked_ids: Callable[[], frozenset[str]],
        want_device: Callable[[str], bool],
        can_write: Callable[[str], bool],
    ) -> None:
        self._mesh_inventory_cbs.append((callback, tracked_ids, want_device, can_write))

    def _mesh_can_write(self, peripheral_id: str) -> bool:
        return not self._mesh_inventory_cbs or any(
            want("ble_mesh") and can_write(peripheral_id)
            for _, _, want, can_write in self._mesh_inventory_cbs
        )

    def _mesh_frames(self) -> Iterator[tuple[str, tuple[_PendingPeripheral, ...]]]:
        for key, frames in self._pending_pushes.items():
            scope = next((want for cb, _, want in self._change_cbs if cb == key[1]), None)
            if key[0] not in (None, "ble_mesh") or (scope is not None and not scope("ble_mesh")):
                continue
            for frame in frames:
                if frame[0] == "ble_mesh":
                    yield frame

    def _mesh_candidate_count(self, incoming: frozenset[str]) -> int:
        candidates = set(incoming)
        if len(candidates) > MESH_CAPACITY:
            return MESH_CAPACITY + 1
        for _, tracked_ids, want, _ in self._mesh_inventory_cbs:
            if want("ble_mesh"):
                candidates.update(tracked_ids())
                if len(candidates) > MESH_CAPACITY:
                    return MESH_CAPACITY + 1
        for _, holders in self._mesh_frames():
            for holder in holders:
                if not holder.revoked:
                    candidates.add(holder.peripheral_id)
                    if len(candidates) > MESH_CAPACITY:
                        return MESH_CAPACITY + 1
        return len(candidates)

    def _mesh_inventory(self, evidence: MeshInventory) -> bool:
        if evidence.provenance is not None and (
            evidence.provenance.source_generation != self._capture_generation
        ):
            return False
        callbacks = [
            callback for callback, _, want, _ in self._mesh_inventory_cbs if want("ble_mesh")
        ]
        accepted = evidence.count <= MESH_CAPACITY
        for callback in callbacks:
            accepted = callback(evidence) and accepted
        if not callbacks:
            return accepted
        for admission in tuple(self._write_admissions.values()):
            if (
                admission.device_id == "ble_mesh"
                and not admission.issued
                and not self._mesh_can_write(admission.peripheral_id)
            ):
                self._cancel_waiting(admission.ticket)
        if (
            evidence.phase in ("begin", "failed")
            or evidence.deleted
            or evidence.count > MESH_CAPACITY
        ):
            for _, holders in self._mesh_frames():
                for holder in holders:
                    if evidence.provenance is None or (
                        holder.capture_provenance.source_generation,
                        holder.capture_provenance.sequence,
                    ) <= (evidence.provenance.source_generation, evidence.provenance.sequence):
                        holder.revoked = True
        if evidence.deleted or evidence.count > MESH_CAPACITY:
            for key in tuple(self._field_eras):
                if key[0] == "ble_mesh":
                    self._field_eras.pop(key, None)
        return accepted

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
        self._session += 1
        self._advance_capture_generation()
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
        self._mesh_subscription_pending = False
        # Fresh peer-name suffix per attempt so a ghost registration left by a
        # prior failed attempt can never lock this one out (see _my_name_base).
        self._my_name = _session_client_name(self._my_name_base)
        return self._session

    def _advance_capture_generation(self) -> None:
        self._capture_generation += 1
        self._capture_sequence = 0
        self._privacy_revocation = None
        self._field_eras.clear()

    @property
    def capture_generation(self) -> int:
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

    def _next_capture_provenance(self, captured_at: float | None = None) -> CaptureProvenance:
        self._capture_sequence += 1
        return CaptureProvenance(
            self._capture_generation,
            self._capture_sequence,
            captured_at=self._clock() if captured_at is None else captured_at,
        )

    def _field_capture(
        self,
        boundary: CaptureProvenance,
        device_id: str,
        peripheral_id: str,
        names: Mapping[str, Any],
        *,
        complete: bool = False,
    ) -> CaptureProvenance:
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
        start_deadline = loop.time() + _START_TIMEOUT_S

        async def step(call: Awaitable[Any], label: str, resource: Any = None) -> None:
            await run_bounded(
                call,
                max(0.0, start_deadline - loop.time()),
                label,
                None if resource is None else lambda: self._shutdown_bus_resource(resource, label),
            )

        observer_cls = _make_observer_class(RPCObserver)
        # Bind this session's token into the observer's callbacks so a late push
        # from a torn-down prior session (a stale observer that outlived its
        # shutdown) is dropped rather than dispatched into — or resetting the
        # liveness clock of — the current session.
        obs = observer_cls(
            loop,
            lambda raw, notification: self._dispatch_raw_device(
                raw, session, notification=notification
            ),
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
            await step(proc.start(), "message bus connection start", proc)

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
            await step(obs.start(proc, None), "message bus observer start", obs)

            own_device_id = obs.get_owning_device_id()
            obs.bind_device_ids(frozenset({own_device_id, *self._extra_device_ids}))

            own_generation: int | None = None

            async def resubscribe(deadline: float | None) -> None:
                # Re-issue EVERY subscription (own + extras): the closure runs at
                # connect time AND after each processor reconnect, where the bus
                # forgets all of this session's subscriptions.
                nonlocal own_generation
                generation = self._capture_generation
                if own_generation != generation:
                    await obs.subscribe(SubscriptionRequest(device_id=own_device_id))
                    if deadline is not None and loop.time() >= deadline:
                        raise asyncio.TimeoutError
                    if generation != self._capture_generation or session != self._session:
                        return
                    # Retrying a failed extra must not disturb a working panel stream.
                    own_generation = generation
                for extra in self._extra_device_ids:
                    if generation != self._capture_generation or session != self._session:
                        return
                    await obs.subscribe(SubscriptionRequest(device_id=extra))

            await step(resubscribe(None), "message bus subscription")
            self._resubscribe = resubscribe

            # The pilot showed the notification stream can die and recover with the
            # underlying connection (2026-06-12: pushes silently lost for minutes,
            # the observer's get_all mirror frozen, then both self-healed). Hook the
            # processor's reconnect signal so the bridge can re-reconcile the gap.
            # The lib does not document the callback's invocation thread, so marshal
            # the work onto the loop and scope it to this session (#88).
            def reconnect_hook(*args: Any, **kwargs: Any) -> None:
                loop.call_soon_threadsafe(self._on_proc_reconnect, session)

            proc.add_reconnect_callback(reconnect_hook)

            # Start the stale-stream clock at connect time so a quiet-but-healthy
            # session reads as "old push", not "no push ever".
            self._note_push(session)

            # Commit: the session is fully live. Open admission (writes/dispatch/
            # reconnect) and mark readiness LAST so no earlier failure leaves a
            # half-started adapter usable.
            self._shutting_down = False
            self._own_device_id = own_device_id
            logger.info("bus connected; owning device id=%s", own_device_id)
        except BaseException:
            # Unwind whatever was constructed/started — however far we got
            # (proc-start, handshake, observer start, any subscription) or if we
            # were cancelled. The shared close helper releases obs then proc.
            # Retiring the token stops a late subscribe call from going on.
            self._session += 1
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

    def _dispatch_raw_device(
        self,
        raw_device: Any,
        session: int | None = None,
        *,
        reported_peripheral_ids: frozenset[str] = frozenset(),
        notification: Any = None,
    ) -> None:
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
        The whole device is always (re)captured for compatible state updates.
        Reliable positive mesh PID reports are retained separately so copied
        members cannot establish or change a command binding.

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
        cbs = list(self._change_cbs)
        raw_id = getattr(raw_device, "id", None)
        device_id = str(raw_id) if raw_id else self._own_device_id
        if device_id is None:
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
            for cb, coalesce_pushes, want_device in cbs
            if want_device is None or want_device(device_id)
        ]
        if not admitted and device_id != self._own_device_id:
            return
        # Same defensive access as get_all(): a peripheral-less housekeeping
        # notification is routine, not worth a logger.exception from the
        # handler's broad catch.
        peripherals = getattr(raw_device, "peripherals", None)
        capture_provenance = self._next_capture_provenance()
        if device_id == "ble_mesh":
            count = len(peripherals) if peripherals is not None else 0
            if count > MESH_CAPACITY:
                self._mesh_inventory(MeshInventory(count, provenance=capture_provenance))
                return
            incoming = frozenset(peripherals or ())
            evidence = MeshInventory(
                self._mesh_candidate_count(incoming),
                incoming,
                provenance=capture_provenance,
                deleted=(
                    getattr(notification, "deleted", None) is True
                    and not peripherals
                    and getattr(notification, "modified_peripherals", None) == []
                ),
            )
            if not self._mesh_inventory(evidence):
                return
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
        frozen_peripherals = {
            peripheral_id: _snapshot_peripheral(raw_peripheral)
            for peripheral_id, raw_peripheral in dict(peripherals).items()
        }
        # Compare declarations with the same frozen fields and types delivered below.
        # Queued captures retain evidence bits, never the mutable notification.
        if device_id == "ble_mesh" and notification is not None:
            reported_peripheral_ids = _reported_mesh_bindings(notification, frozen_peripherals)
        hardware_count = sum(
            kind_for_peripheral_type(frozen.peripheral_type) is DeviceKind.HARDWARE
            for frozen in frozen_peripherals.values()
        )
        snapshot = tuple(
            _PendingPeripheral(
                peripheral_id,
                frozen,
                self._field_capture(
                    capture_provenance,
                    device_id,
                    peripheral_id,
                    frozen.variables,
                ),
                hardware_count,
                peripheral_id in reported_peripheral_ids,
            )
            for peripheral_id, frozen in frozen_peripherals.items()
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
                active = (
                    pending[0]
                    if pending and pending[0][1] and pending[0][1][0].delivering
                    else None
                )
                pending.clear()
                if active is not None:
                    pending.append(active)
            pending.append((device_id, snapshot))
            if key in self._push_tasks:
                continue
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
                frame = pending[0]
                device_id, peripherals = frame
                if peripherals:
                    peripherals[0].delivering = True
                for pending_peripheral in peripherals:
                    if self._shutting_down or session != self._session:
                        return
                    if pending_peripheral.revoked:
                        continue
                    try:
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
                                capture_binding_reported=pending_peripheral.binding_reported,
                                capture_hardware_count=pending_peripheral.hardware_count,
                            )
                            pending_peripheral.normalized = device
                        await cb(device)
                    except Exception:
                        logger.exception("bus change callback failed; continuing")
                if pending and pending[0] is frame:
                    pending.popleft()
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
        if self._shutting_down or session != self._session:
            return
        logger.warning("bus processor reconnected; re-subscribing and re-reconciling")
        self._advance_capture_generation()
        self._mesh_subscription_pending = (
            "ble_mesh" in self._extra_device_ids and self._resubscribe is not None
        )
        self._mesh_inventory(
            MeshInventory(0, provenance=self._next_capture_provenance(), phase="begin")
        )
        self._note_push()
        self._note_reconnect()
        self._spawn(self._after_reconnect(session, self._capture_generation))

    async def _after_reconnect(
        self, session: int | None = None, generation: int | None = None
    ) -> None:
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
        if generation is None:
            generation = self._capture_generation

        def current() -> bool:
            return (
                not self._shutting_down
                and session == self._session
                and generation == self._capture_generation
            )

        async def restore(deadline: float | None = None) -> None:
            if current() and self._resubscribe is not None:
                await self._resubscribe(deadline)
                # wait_for can return success when a native coroutine swallows
                # cancellation. An expired attempt cannot certify this stream.
                if deadline is not None and asyncio.get_running_loop().time() >= deadline:
                    raise asyncio.TimeoutError
                if current():
                    self._mesh_subscription_pending = False

        delay = _RESUBSCRIBE_BACKOFF_S
        first = True
        while current():
            try:
                if self._mesh_subscription_pending:
                    deadline = asyncio.get_running_loop().time() + _RESUBSCRIBE_TIMEOUT_S
                    await asyncio.wait_for(restore(deadline), _RESUBSCRIBE_TIMEOUT_S)
                else:
                    await restore()
            except Exception:
                logger.exception("re-subscribe after reconnect failed")
            if not current():
                return
            # Reconcile the wired side even on failure, then again on recovery.
            if first or not self._mesh_subscription_pending:
                for cb in list(self._reconnect_cbs):
                    if not current():
                        return
                    try:
                        await cb()
                    except Exception:
                        logger.exception("reconnect callback failed")
            if not current() or not self._mesh_subscription_pending:
                return
            first = False
            await asyncio.sleep(delay)
            delay = min(60.0, delay * 2)

    async def _read(self, target: str, read: Callable[..., Awaitable[Any]], *args: str) -> Any:
        """Await one bus read of *target*, for a limited time in every case.

        A read that never settles is left behind and fenced against the next bus
        start. Until it settles, another read of the same target fails at once,
        so retries cannot pile up calls the panel never answers.
        """
        if target in self._stuck_reads.values():
            raise TimeoutError(f"an earlier bus read of {target} is still unanswered")
        task = asyncio.ensure_future(read(*args))
        try:
            await asyncio.wait({task}, timeout=_READ_DEADLINE_S)
            if not task.done():
                task.cancel()
                await asyncio.wait({task}, timeout=_READ_SETTLE_S)
            # Cancelling the caller interrupts the waits above. A read that ended
            # as cancelled here is therefore a failed read, never our own shutdown.
            if not task.done() or task.cancelled():
                raise TimeoutError(f"bus read of {target} was not answered")
            return task.result()
        finally:
            if not task.done():
                task.cancel()
                self._stuck_reads[task] = target
                task.add_done_callback(self._stuck_reads.pop)
                fence_bus_start(task)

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
        """
        obs, own_id = self._require_started()
        devices: list[BrilliantDevice] = []
        mesh_inventory: MeshInventory | None = None
        device_ids = (own_id, *self._extra_device_ids) if include_extras else (own_id,)
        mesh_boundary = self._next_capture_provenance() if "ble_mesh" in device_ids else None
        if mesh_boundary is not None:
            self._latest_mesh_read = mesh_boundary
            self._mesh_inventory(MeshInventory(0, provenance=mesh_boundary, phase="begin"))
        try:
            for device_id in device_ids:
                boundary = (
                    mesh_boundary
                    if device_id == "ble_mesh" and mesh_boundary is not None
                    else self._next_capture_provenance()
                )
                # Keep the generation's begin fence until subscription succeeds.
                # No mesh read was issued, so don't report a new failure (and
                # force another retained OFFLINE) on every wired poll.
                if device_id == "ble_mesh" and self._mesh_subscription_pending:
                    continue
                raw_device = await self._read(device_id, obs.get_device, device_id)
                # Superseded reads cannot revoke a newer inventory, even if
                # their delayed answer exceeds capacity. Skip before preflight.
                if device_id == "ble_mesh" and boundary != self._latest_mesh_read:
                    continue
                if raw_device is None or getattr(raw_device, "peripherals", None) is None:
                    if device_id == "ble_mesh":
                        self._mesh_inventory(MeshInventory(0, provenance=boundary, phase="failed"))
                    self._capture_privacy_revocation(device_id, boundary, ())
                    logger.warning("device id=%s not returned by get_device()", device_id)
                    continue
                if device_id == "ble_mesh":
                    count = len(raw_device.peripherals)
                    ids = (
                        frozenset(raw_device.peripherals) if count <= MESH_CAPACITY else frozenset()
                    )
                    count = self._mesh_candidate_count(ids) if count <= MESH_CAPACITY else count
                    if not self._mesh_inventory(
                        MeshInventory(count, ids, provenance=boundary, phase="preflight")
                    ):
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
                if device_id == "ble_mesh":
                    mesh_inventory = MeshInventory(
                        len(raw_peripherals),
                        frozenset(raw_peripherals),
                        complete=True,
                        provenance=boundary,
                        phase="complete",
                    )
            if mesh_inventory is not None:
                if not self._mesh_inventory(mesh_inventory):
                    devices = [d for d in devices if d.device_id != "ble_mesh"]
            return devices
        except (Exception, asyncio.CancelledError):
            if mesh_boundary is not None:
                self._mesh_inventory(MeshInventory(0, provenance=mesh_boundary, phase="failed"))
            raise

    async def mesh_readable(self) -> bool:
        """Whether this panel could read the mesh inventory right now (#390).

        For a panel that does not lead. The answer is only looked at here: it is
        no inventory evidence and reaches no bridge.
        """
        obs, _ = self._require_started()
        if self._mesh_subscription_pending:
            return False
        raw_device = await self._read("ble_mesh", obs.get_device, "ble_mesh")
        return 0 < len(getattr(raw_device, "peripherals", None) or ()) <= MESH_CAPACITY

    async def get_peripheral(self, device_id: str, peripheral_id: str) -> BrilliantDevice | None:
        """Return one normalized peripheral via an on-demand scoped read."""
        return await self._read_peripheral(device_id, peripheral_id, verify_slider=False)

    async def get_slider_readback(self, peripheral_id: str) -> BrilliantDevice | None:
        """Verify an issued mesh slider write without admitting a new binding."""
        return await self._read_peripheral("ble_mesh", peripheral_id, verify_slider=True)

    async def _read_peripheral(
        self, device_id: str, peripheral_id: str, *, verify_slider: bool
    ) -> BrilliantDevice | None:
        obs, _ = self._require_started()
        boundary = self._next_capture_provenance()
        raw = await self._read(
            f"{device_id}/{peripheral_id}", obs.get_peripheral, device_id, peripheral_id
        )
        if raw is None:
            return None
        if device_id == "ble_mesh":
            incoming = frozenset((peripheral_id,))
            slider = (
                verify_slider
                and peripheral_id.startswith("switch_config:")
                and peripheral_id != "switch_config:"
                and raw.peripheral_type == SWITCH_CONFIGURATION_TYPE
            )
            if not self._mesh_inventory(
                MeshInventory(
                    self._mesh_candidate_count(incoming),
                    incoming,
                    provenance=boundary,
                    phase="slider_read" if slider else "scoped_read",
                )
            ):
                return None
            if verify_slider and not slider:
                return None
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
    ) -> None:
        """Register a change callback fired by :meth:`_dispatch_raw_device`.

        May be called more than once: the panel bridge and the mesh publisher
        each consume the same bus stream, so changes fan out to ALL callbacks.

        *want_device* is a live device-id scope predicate (``None`` = wants
        every device). :meth:`_dispatch_raw_device` evaluates it BEFORE
        normalizing a push, so a device no registered callback wants is dropped
        with zero normalization/allocation (issue #98). The adapter stays
        Bridge/mesh-agnostic — it only ever calls an opaque ``str -> bool``.
        """
        self._change_cbs.append((cb, coalesce_pushes, want_device))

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
        if admission is not None and not admission.issued and admission.task is not None:
            admission.tombstoned = True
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
        if device_id == "ble_mesh" and not self._mesh_can_write(peripheral_id):
            raise WriteCancelled()
        ticket = AdmissionTicket() if ticket is None else ticket
        admission = self._write_admissions.get(ticket)
        values = {s.name: s.value for s in sets}
        if admission is None:
            if ticket._owner is not None:
                raise TicketAdoptionError("admission ticket belongs to another or completed write")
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
        elif (
            admission.session != self._session
            or (admission.device_id, admission.peripheral_id) != (device_id, peripheral_id)
            or admission.values != values
            or admission.write_class is not write_class
        ):
            raise TicketAdoptionError("admission ticket does not match this write")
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
        # Success was reported synchronously at native return. This idempotent
        # fallback also settles failures and never-issued/cancelled work.
        outcome: SettleOutcome
        if task.cancelled():
            outcome = WriteCancelled()
        elif (task_error := task.exception()) is not None:
            outcome = task_error
        else:
            outcome = task.result()
        try:
            admission.ticket.mark_settled(outcome)
        except Exception as error:
            logger.warning("WRITE_SETTLE_CALLBACK_FAILED %s", type(error).__name__)

    async def _run_write(self, obs: Any, admission: _WriteAdmission) -> str:
        """Keep native task ownership independent of waiter/ticket membership."""
        await admission.ready.wait()
        lock = self._write_locks.setdefault(admission.device_id, asyncio.Lock())
        async with lock:
            if (
                admission.session != self._session
                or self._shutting_down
                or admission.acquired.cancelled()
                or admission.tombstoned
                or (
                    admission.device_id == "ble_mesh"
                    and not self._mesh_can_write(admission.peripheral_id)
                )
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
                admission.issued = True
                try:
                    for name in admission.values:
                        key = (admission.device_id, admission.peripheral_id, name)
                        self._field_eras[key] = self._field_eras.get(key, 0) + 1
                    boundary = self._next_capture_provenance(record.started_at)
                    admission.ticket.mark_issued(
                        replace(
                            self._field_capture(
                                boundary,
                                admission.device_id,
                                admission.peripheral_id,
                                admission.values,
                            ),
                            issued_values=tuple(admission.values.items()),
                        )
                    )
                except Exception as error:
                    logger.warning("WIRED_ISSUE_CALLBACK_FAILED %s", type(error).__name__)
                if admission.write_class is not WriteClass.MAINTENANCE:
                    for waiter in self._write_waiters.get(admission.device_id, []):
                        if waiter.write_class is WriteClass.MAINTENANCE:
                            waiter.bypasses += 1
                response = await obs.request_set_variables_in_peripheral(
                    admission.peripheral_id,
                    admission.values,
                    device_id=admission.device_id,
                )
                native_returned_at = self._clock()
                accepted_at = self._next_capture_provenance(native_returned_at)
                receipt = _normalize_receipt(response)
                receipt_class = classify_receipt(response, admission.values)
                # Publish acceptance synchronously before a queued notification
                # can drain; its capture fence belongs to the native return.
                try:
                    admission.ticket.mark_settled(receipt, accepted_at=accepted_at)
                except Exception as error:
                    logger.warning("WRITE_SETTLE_CALLBACK_FAILED %s", type(error).__name__)
            except asyncio.CancelledError:
                logger.info("set_variables(%s) cancelled at session teardown", record.label)
                raise
            except Exception:
                logger.debug(
                    "set_variables(%s) receipt_class=%s", record.label, ReceiptClass.FAILED.value
                )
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
                "detached set_variables(%s) completed after %.1fs (queue wait %.3fs); "
                "receipt: %s receipt_class=%s",
                record.label,
                native_returned_at - record.started_at,
                self._queue_wait(record),
                receipt,
                receipt_class.value,
            )
        else:
            logger.debug(
                "set_variables(%s) receipt: %s receipt_class=%s (rpc %.3fs, queue wait %.3fs)",
                record.label,
                receipt,
                receipt_class.value,
                native_returned_at - record.started_at,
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
        for admission in list(self._write_admissions.values()):
            admission.ticket._cancel_waiting = None
            if not admission.result.done():
                admission.result.set_exception(WriteCancelled())
                admission.result.exception()
            if not admission.acquired.done():
                admission.acquired.set_result(None)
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
        self._shutting_down = True
        await self._settle_writes()
        await self._settle_pending()
        # A cancelled _drain_pushes lands its CancelledError inside the awaited
        # cb() and can skip its own deque cleanup, so clear the snapshots
        # explicitly rather than relying on task self-cleanup.
        self._pending_pushes.clear()
        self._push_tasks.clear()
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
            if spec.room_ids:
                from thrift_types.configuration.ttypes import RoomAssignment

                specs["room_assignment"] = VariableSpec(
                    RoomAssignment,
                    True,
                    default_value=RoomAssignment(room_ids=list(spec.room_ids)),
                    push_func=_make_push("room_assignment"),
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
        self._host = host
        try:
            await run_bounded(
                host.start(),
                _HOSTED_START_TIMEOUT_S,
                f"starting hosted virtual peripheral {startable_id}",
                # A start that finishes after the rollback below has hosted the
                # device again. Close it before the next session may host the same id.
                lambda: self._close_host(host),
            )
        except BaseException:
            try:
                await asyncio.wait_for(self.shutdown(), timeout=5.0)
            except Exception:
                logger.exception("failed to roll back virtual peripheral %s", startable_id)
            raise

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
        await run_bounded(
            self._close_host(host),
            _HOSTED_CLOSE_TIMEOUT_S,
            f"closing hosted virtual peripheral {self._spec.peripheral_id}",
        )

    async def _close_host(self, host: Any) -> None:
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
