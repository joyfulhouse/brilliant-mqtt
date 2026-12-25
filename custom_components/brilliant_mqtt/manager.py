"""PanelManager — per-entry runtime: MQTT watchers and the OTA state machine.

State machine (one panel): the availability LWT and the retained bridge meta drive
everything. offline → (grace timer) → auto-repair (restore unit/env, enable) →
(recovery timer) → online ? repair_succeeded : escalate. A repair cooldown stops a
flapping panel from being repaired in a tight loop; auto-repair can be turned off
per panel, in which case an outage only notifies. A firmware change on the meta topic
fires panel_updated and re-stages the OTA-proof config copies.
"""

from __future__ import annotations

import asyncio
import copy
import errno
import json
import logging
import random
import re
import socket
import tarfile
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import AsyncExitStack, asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any, Literal, Protocol
from uuid import UUID

import asyncssh
from homeassistant.components import mqtt, persistent_notification
from homeassistant.components.mqtt.models import ReceiveMessage
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.dispatcher import async_dispatcher_send
from homeassistant.helpers.event import async_call_later

from . import panel_ops
from .broker import PanelBrokerReleaseSettings
from .certificates import canonical_hue_ca_certificate
from .const import (
    AVAILABILITY_OFFLINE,
    AVAILABILITY_ONLINE,
    COMPONENT_BRIDGE,
    COMPONENT_BUS_WATCHDOG,
    COMPONENT_HA_MIRROR,
    COMPONENT_HUE_CA,
    COMPONENT_VOICE,
    COMPONENT_WIFI_WATCHDOG,
    CONF_COMPONENTS,
    CONF_FEATURE_OVERRIDES,
    CONF_HA_MIRROR_LEADER_PRIORITY,
    CONF_HA_MIRROR_TOKEN,
    CONF_HA_MIRROR_WS_URL,
    CONF_HOST,
    CONF_HOT_POLL_SECONDS,
    CONF_HUE_CA_CERT,
    CONF_IDENTITY_FINGERPRINT,
    CONF_MESH_PRIORITY,
    CONF_PANEL,
    CONF_RESYNC_SECONDS,
    CONF_ROOT_PASSWORD,
    CONF_VOICE_HA_HOST,
    CONF_VOICE_WAKE_WORD,
    DATA_HA_MIRROR_RETIRE_VERIFIED,
    DATA_LAST_FIRMWARE,
    DATA_SSH_HOST_KEY,
    DEFAULT_AUTO_REPAIR,
    DEFAULT_OFFLINE_GRACE_MINUTES,
    DEFAULT_REBOOT_JOURNAL_LINES,
    DEFAULT_REPAIR_COOLDOWN_MINUTES,
    DEFAULT_TRUST_HOST_KEY_CHANGES,
    DEFAULT_VOICE_WAKE_WORD,
    DIAGNOSTICS_RETENTION,
    DIAGNOSTICS_SUBDIR,
    DOMAIN,
    EVENT_AGENT_UPDATED,
    EVENT_HOST_KEY_REPINNED,
    EVENT_NEEDS_ATTENTION,
    EVENT_PANEL_UPDATED,
    EVENT_REPAIR_FAILED,
    EVENT_REPAIR_STARTED,
    EVENT_REPAIR_SUCCEEDED,
    EVENT_TYPE,
    OPT_AUTO_REPAIR,
    OPT_OFFLINE_GRACE_MINUTES,
    OPT_REPAIR_COOLDOWN_MINUTES,
    OPT_TRUST_HOST_KEY_CHANGES,
    PANEL_MQTT_TLS_DIR,
    SIGNAL_PANEL_STATE,
    VOICE_PAYLOAD_VERSION,
    availability_topic,
    meta_topic,
    panel_device_name,
)
from .entry_data import (
    EntryDataError,
    FleetConfig,
    FleetPanelStore,
    LegacyPanelStore,
    PanelConfigStore,
    effective_hue_ca_cert,
)
from .incumbent_health import REHEARSAL_ERRORS, UpdatePilot
from .mqtt_payload import decode_mqtt_payload
from .mutation_fence import PanelWriterError
from .panel_ops import PanelOpError
from .provisioning_journal import ProvisioningJournal, ProvisioningJournalError
from .shell import (
    AsyncsshShell as _StrictAsyncsshShell,
)
from .shell import (
    HostIdentity,
    PanelIdentityError,
    PanelShell,
    RunResult,
    _LegacyAsyncsshShell,
    _ShellOperations,
)
from .soak_rollover import SoakRetained as _SoakRetained
from .soak_rollover import SoakRollover, bind_soak
from .update_intent import AuthorizedShell, UpdateIntent
from .voice_payload import VoicePayloadError, async_fetch_voice_payload

AsyncsshShell = _StrictAsyncsshShell
LegacyAsyncsshShell = _LegacyAsyncsshShell

_LOGGER = logging.getLogger(__name__)

# Which operation armed the recovery timer, so its escalation reason names the
# real preceding action (#77 honesty): a repair with no update must not claim one.
_RecoveryOrigin = Literal["update", "repair"]

_RECOVERY_SECONDS = 60.0
# One bounded extension when the broker saw the bridge trying to come back (an
# LWT, an availability change, a meta publish) but it is not online yet: weak-Wi-Fi
# panels routinely need more than _RECOVERY_SECONDS to settle after a restart (#77).
_RECOVERY_EXTENSION_SECONDS = 90.0
# The agent's only panel-library import is ``lib.message_bus_api...RPCObserver``
# (bus.load_rpc_observer_class). A journal line pairing an import/attribute error
# with that library or class is the bus-lib API-drift signature; nothing else is.
_BUS_LIB_DRIFT_SIGNATURE = re.compile(
    r"(?:ImportError|ModuleNotFoundError|AttributeError).*(?:message_bus_api|RPCObserver)"
)
_UNREACHABLE_RECHECK_SECONDS = 300.0
# The agent's own default, and the longest resync interval whose last report still
# counts as recent when an update retires the previous rollback point (#219).
_DEFAULT_RESYNC_SECONDS = 300
_MAX_REPORT_RESYNC_SECONDS = 3600
_LEGACY_RETIRE_TIMEOUT_SECONDS = 30.0
_SHELL_CLOSE_TIMEOUT_SECONDS = 5.0
# One retry budget starts at first fleet SSH lock acquisition (#219). Connect
# and identity probes have a shorter limit. Baseline rehearsal and the original
# 120 s upload count against the overall deadline, leaving only the remainder
# for fenced staging retries, including backoff, reconnect and verification.
_UPDATE_RETRY_DEADLINE_S = 300.0
_ARCHIVE_MAX_RETRIES = 2
_CONNECT_RETRY_MAX_ATTEMPTS = 5
_CONNECT_RETRY_BASE_DELAY_S = 5.0
_CONNECT_RETRY_MAX_DELAY_S = 30.0
_CONNECT_RETRY_DEADLINE_S = 120.0
_CONNECT_RETRY_JITTER_MIN = 0.5
# Network faults only. Authentication, host-key, key-exchange and protocol failures
# are permanent: password-only root SSH must never be retried into a lockout, and a
# changed host key must never be retried around. These classes can still occur
# AFTER asyncssh began user authentication (connect_timeout spans the handshake and
# auth), so the retry loop additionally refuses any failure whose shell reports
# connect_reached_auth(): only a connect that never offered the password repeats.
_TRANSIENT_CONNECT_ERRNOS: dict[int, str] = {
    errno.EHOSTUNREACH: "host_unreachable",
    errno.EHOSTDOWN: "host_unreachable",
    errno.ENETUNREACH: "network_unreachable",
    errno.ENETDOWN: "network_unreachable",
    errno.ECONNREFUSED: "connection_refused",
    errno.ECONNRESET: "connection_reset",
    errno.ECONNABORTED: "connection_reset",
    errno.ETIMEDOUT: "timeout",
}


def _connect_retry_jitter() -> float:
    """Return the backoff scale factor (indirected so tests can pin it)."""
    return random.uniform(_CONNECT_RETRY_JITTER_MIN, 1.0)


# Indirected so tests drive the retry loop without real waits.
_connect_retry_clock: Callable[[], float] = time.monotonic
_connect_retry_sleep: Callable[[float], Awaitable[None]] = asyncio.sleep


def _classify_transient_connect_failure(error: BaseException) -> str | None:
    """Return a fixed retry reason for a transient connect failure, else None."""
    if isinstance(error, PanelWriterError) and error.__cause__ is not None:
        error = error.__cause__
    if isinstance(error, socket.gaierror):
        return "dns_temporary_failure" if error.errno == socket.EAI_AGAIN else None
    if isinstance(error, TimeoutError):
        return "timeout"
    if isinstance(error, OSError):
        return _TRANSIENT_CONNECT_ERRNOS.get(error.errno) if error.errno is not None else None
    if isinstance(error, asyncssh.ConnectionLost):
        return "connection_lost"
    return None


_GAI_ERROR_NAMES: dict[int, str] = {
    value: name
    for name in dir(socket)
    if name.startswith("EAI_") and isinstance(value := getattr(socket, name), int)
}


def _failure_errno(error: BaseException | None) -> tuple[int, str] | None:
    """Return a failure's errno and symbolic name, never ``strerror`` (#219).

    asyncio's connect messages carry the panel address, so only the number and
    its fixed name leave this boundary. A writer refusal reports its cause.
    """
    if isinstance(error, PanelWriterError) and error.__cause__ is not None:
        error = error.__cause__
    if not isinstance(error, OSError) or type(error.errno) is not int:
        return None
    code = error.errno
    if isinstance(error, socket.gaierror):
        return code, _GAI_ERROR_NAMES.get(code, "unknown")
    return code, errno.errorcode.get(code, "unknown")


def _errno_suffix(error: BaseException | None) -> str:
    failure = _failure_errno(error)
    return "" if failure is None else f" (errno {failure[0]} {failure[1]})"


def _connect_retry_delay(failed_attempt: int) -> float:
    """Capped exponential backoff with jitter after *failed_attempt* (1-based)."""
    ceiling = min(
        _CONNECT_RETRY_MAX_DELAY_S,
        _CONNECT_RETRY_BASE_DELAY_S * 2.0 ** (failed_attempt - 1),
    )
    return round(ceiling * _connect_retry_jitter(), 1)


_RETAINED_LEDGER_DEGRADED = "retained_ledger"
_RETAINED_LEDGER_PROBLEM = (
    "agent retained-topic ownership ledger is unreadable or unwritable; "
    "check /var/brilliant-mqtt/state/owned-topics.json and panel storage"
)
_SAFE_PANEL_OP_DETAILS = {
    "staging_archive_invalid": (
        "staging_archive_invalid: could not verify or unpack the staged bridge archive; "
        "check panel storage and recovery status"
    ),
    "soak_retired_install_aborted": (
        "soak_retired_install_aborted: the old rollback was finalized. "
        "Check current panel health before retrying the update"
    ),
    "snapshot_probe_failed": (
        "snapshot_probe_failed: wait for restarting panel services to settle, "
        "check connectivity, and retry"
    ),
    "service_crash_looping": (
        "service_crash_looping: the installed bridge or a watchdog kept restarting, so no "
        "safe rollback baseline was taken. An incumbent rehearsal may already have restarted "
        "the bridge and changed its deployment ID. Fix it so it stays up "
        "(check broker credentials and reachability) or uninstall and re-add; "
        "see docs/TROUBLESHOOTING.md"
    ),
    "baseline_capture_interrupted": (
        "baseline_capture_interrupted: cleanup of this attempt's capture was not confirmed; "
        "see docs/canary-rollback.md"
    ),
    "baseline_admission_occupied": (
        "baseline_admission_occupied: admission found an existing panel capture before "
        "starting a new one; preserve it and see docs/canary-rollback.md"
    ),
    "baseline_inventory_ambiguous": (
        "baseline_inventory_ambiguous: unexpected rollback artifacts; preserve all evidence; "
        "see docs/canary-rollback.md"
    ),
    "mqtt_ca_promotion_failed": "mqtt_ca_promotion_failed",
    "mqtt_ca_verification_failed": "mqtt_ca_verification_failed",
    "mqtt_tls_downgrade_refused": "mqtt_tls_downgrade_refused",
    "release_identity_read_failed": "release_identity_read_failed: inspect the installed release",
    "release_identity_changed": "release_identity_changed: inspect the panel and retry",
    "release_candidate_changed": "release_candidate_changed: rebuild the reviewed payload",
    "release_identity_invalid": "release_identity_invalid: rebuild the reviewed payload",
    "release_payload_required": "release_payload_required: run an admitted redeploy",
    "release_override_mismatch": "release_override_mismatch: obtain a fresh single-panel override",
    "release_override_used_or_write_failed": (
        "release_override_used_or_write_failed: obtain a fresh override"
    ),
    "release_auto_admission_record_failed": (
        "release_auto_admission_record_failed: check panel storage and retry"
    ),
    "release_update_required": (
        "release_update_required: repair and component enablement keep installed code; "
        "update this panel with the Update entity or brilliant_mqtt.redeploy"
    ),
    "release_config_source_missing": (
        "release_config_source_missing: the installed release's unit is missing; "
        "update this panel with the Update entity or brilliant_mqtt.redeploy"
    ),
}
_PANEL_OP_CODE_PREFIX_LIMIT = 64
for _canary_code in (
    *REHEARSAL_ERRORS,
    "update_state_failed",
    "update_owner_changed",
    "update_audit_uncertain",
    "panel_writer_unsettled",
    "baseline_capture_failed",
    "baseline_capture_invalid",
    "baseline_changed",
    "baseline_incomplete",
    "baseline_correlation_unsupported",
    "baseline_verify_failed",
    "baseline_read_failed",
    "baseline_retained_finalize_first",
    "transaction_in_progress",
    "provisioning_recovery_required",
    "rollback_failed",
    "rollback_health_failed",
    "rollback_deadline_exceeded",
    "health_failed",
):
    _SAFE_PANEL_OP_DETAILS[_canary_code] = f"{_canary_code}: see docs/canary-rollback.md"
_SAFE_PANEL_OP_DETAILS["baseline_retained_finalize_first"] = (
    "baseline_retained_finalize_first: after canary sign-off, explicitly finalize the retained "
    "baseline by transaction name (or roll back) before changing this panel's code; "
    "see docs/canary-rollback.md"
)
_SAFE_PANEL_OP_DETAILS["baseline_offline"] = (
    "baseline_offline: check the panel connection and MQTT broker, then wait for "
    "the panel to report online before retrying"
)
_SAFE_PANEL_OP_DETAILS["baseline_health_unconfirmed"] = (
    "baseline_health_unconfirmed: check panel health and wait for fresh matching "
    "version and deployment reports before retrying; a panel with a resync interval "
    "over an hour must have reported within the last hour, so restart its bridge first"
)
_SAFE_PANEL_OP_DETAILS["provisioning_recovery_required"] = (
    "provisioning_recovery_required: an interrupted provisioning transaction "
    "must be recovered first; check diagnostics and see docs/canary-rollback.md"
)


class _HostKeyChanged(Exception):
    """Pinned SSH host key no longer matches and auto-re-pin is disabled."""


class ComponentSelectionChanged(Exception):
    """The reviewed component operation no longer matches the panel."""


@dataclass
class _ConnectTrace:
    """What one _connect_for_repair call did, for retry classification."""

    # Set once the opt-in unpinned re-pin connect starts: it offers the password to
    # a host presenting a NEW key, so a failure from that point is never retried.
    repin_started: bool = False
    allow_repin: bool = True
    # Set when a failed connect had reached SSH user authentication, so the
    # password may have been offered: never retried (lockout avoidance).
    reached_auth: bool = False
    authorize: Callable[[], None] | None = None


class _PanelConnectFailed(Exception):
    """The update connect stage gave up; carries the last failure and attempt count.

    ``shutdown`` marks a stop caused by the entry unloading rather than by the
    panel, which must not raise a panel Repair issue.
    """

    def __init__(
        self,
        error: OSError | asyncssh.Error | None,
        attempts: int,
        *,
        shutdown: bool = False,
    ) -> None:
        super().__init__(type(error).__name__ if error is not None else "shutdown")
        self.error = error
        self.attempts = attempts
        self.shutdown = shutdown


def _safe_failure_summary(summary: str, error: BaseException | None = None) -> str:
    """Return fixed context plus an explicitly allowlisted panel-operation code."""
    if isinstance(error, panel_ops.ReleaseIdentityBlocked):
        return str(error)
    if isinstance(error, PanelOpError):
        # Panel operations may append diagnostics after ``"<stable-code>: "``.
        # Match only the bounded code field and never export the appended detail.
        code = str(error)[:_PANEL_OP_CODE_PREFIX_LIMIT].partition(":")[0]
        if safe_code := _SAFE_PANEL_OP_DETAILS.get(code):
            return f"{summary} ({safe_code})"
    return summary


def _log_connect_failure(panel: str, error: OSError | asyncssh.Error) -> None:
    """Log the connect exception type and operator-safe diagnostic fields.

    An OSError logs its errno and symbolic name, never ``strerror``: asyncio's
    connect failures read ``Connect call failed ('<address>', 22)``.
    """
    if isinstance(error, OSError):
        code = error.errno
        details = (
            f"{code} {errno.errorcode.get(code, 'unknown')}" if code is not None else "no errno"
        )
    elif isinstance(error, asyncssh.KeyExchangeFailed):
        details = "key exchange failed"
    else:
        details = "SSH connection failed"
    _LOGGER.warning(
        "%s: panel connect failed: %s %s",
        panel,
        type(error).__name__,
        details,
    )


def _pinned_fingerprint(shell: PanelShell) -> str | None:
    key = shell.pinned_host_key()
    if key is None:
        return None
    try:
        return str(asyncssh.import_public_key(key).get_fingerprint("sha256"))
    except (asyncssh.KeyImportError, ValueError):
        return None


async def async_core_code_policy(
    hass: HomeAssistant, shell: PanelShell, panel: str | None
) -> panel_ops.CodePolicy:
    """Return the code policy for writers outside the canaried update path (#220).

    A retained rollback baseline in any state, whether proven by the on-panel
    marker or by an HA retained record for this panel (slug or pinned host-key
    fingerprint), freezes the panel's selected core code until it is finalized or
    rolled back. Otherwise these writers may only bootstrap missing code; replacing
    installed code is left to the canaried update, which captures a baseline first.
    """
    if await panel_ops.baseline_retained(shell):
        return "frozen"
    fingerprint = _pinned_fingerprint(shell)
    try:
        records = await ProvisioningJournal(hass).async_retained_records()
    except ProvisioningJournalError:
        raise PanelOpError("baseline_read_failed") from None
    for retained in records:
        request = retained.record.panel_request
        if (panel is not None and request.slug == panel) or (
            fingerprint is not None and request.fingerprint == fingerprint
        ):
            return "frozen"
    return "bootstrap"


def _broker_assumed_available() -> bool:
    """Fallback broker-health reader for a runtime that wires none (tests/tools).

    Production always threads FleetManager's live flag; when nothing is wired the
    safe default is "available" so a directly constructed PanelManager keeps its
    pre-#95 behaviour and never gates on a broker signal it cannot observe.
    """
    return True


@callback
def async_delete_panel_issues(hass: HomeAssistant, management_id: str) -> None:
    """Delete every repair issue owned by one removed panel runtime."""
    from .components import REGISTRY  # lazy: components imports manager

    issue_ids = (
        f"needs_attention_{management_id}",
        f"voice_missing_{management_id}",
        f"ha_mirror_retired_{management_id}",
        *(
            f"component_state_unverified_{management_id}_{component.id}"
            for component in REGISTRY.values()
            if not component.deprecated
        ),
    )
    for issue_id in issue_ids:
        ir.async_delete_issue(hass, DOMAIN, issue_id)


def _payload_dir() -> Path:
    """The bundled agent payload (built by scripts/build_payload.sh / release CI)."""
    return Path(__file__).parent / "agent_payload"


def _write_diagnostics_bundle(directory: str, content: str) -> str:
    """Write *content* to a timestamped .log in *directory*, keeping only the newest N.

    Runs in the executor (blocking file I/O off the event loop). Names are UTC
    yyyymmdd-HHMMSS stamps so they sort chronologically; a same-second burst gets a
    `_N` suffix (which sorts AFTER the bare stamp) so a write never clobbers a sibling.
    Retention prunes by that filename sort, keeping the newest DIAGNOSTICS_RETENTION.
    """
    dir_path = Path(directory)
    dir_path.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%d-%H%M%S")
    target = dir_path / f"{stamp}.log"
    collision = 1
    while target.exists():
        target = dir_path / f"{stamp}_{collision}.log"
        collision += 1
    target.write_text(content, encoding="utf-8")
    for stale in sorted(dir_path.glob("*.log"))[:-DIAGNOSTICS_RETENTION]:
        stale.unlink(missing_ok=True)
    return str(target)


class _PayloadState(Protocol):
    @property
    def payload_present(self) -> bool: ...

    @property
    def version(self) -> str | None: ...


@dataclass(frozen=True)
class _WatchdogRelaySpec:
    label: str  # log noun: "watchdog" (Wi-Fi) / "bus watchdog"
    service_filename: str
    payload_subdir: str
    inspect: Callable[[PanelShell], Awaitable[_PayloadState]]
    deploy: Callable[[PanelShell, str, str], Awaitable[bool]]
    ensure_unit: Callable[[PanelShell, str], Awaitable[None]]
    enable: Callable[[PanelShell], Awaitable[None]]
    restart: Callable[[PanelShell], Awaitable[None]]


_WIFI_WATCHDOG_RELAY = _WatchdogRelaySpec(
    label="watchdog",
    service_filename="brilliant-wifi-watchdog.service",
    payload_subdir="wifi_watchdog",
    inspect=panel_ops.inspect_wifi_watchdog,
    deploy=panel_ops.deploy_wifi_watchdog,
    ensure_unit=panel_ops.ensure_wifi_watchdog_unit,
    enable=panel_ops.enable_wifi_watchdog,
    restart=panel_ops.restart_wifi_watchdog,
)
_BUS_WATCHDOG_RELAY = _WatchdogRelaySpec(
    label="bus watchdog",
    service_filename="brilliant-bus-watchdog.service",
    payload_subdir="bus_watchdog",
    inspect=panel_ops.inspect_bus_watchdog,
    deploy=panel_ops.deploy_bus_watchdog,
    ensure_unit=panel_ops.ensure_bus_watchdog_unit,
    enable=panel_ops.enable_bus_watchdog,
    restart=panel_ops.restart_bus_watchdog,
)

_WATCHDOG_RELAY_RETRY_DELAY_S = 15

# _relay_selected_components warning suffix per calling site (texts preserved from
# the three formerly duplicated relay blocks so log greps keep working).
_RELAY_CONTEXT_SUFFIX = {
    "repair": "repair failed",
    "refresh": "refresh failed; will retry next reconcile",
    "update": "update failed",
}


class PanelManager:
    """Owns one panel's state. Entities read it; the state machine mutates it."""

    def __init__(
        self,
        hass: HomeAssistant,
        store: PanelConfigStore,
        fleet: FleetConfig,
        ssh_lock: asyncio.Lock,
        broker_available: Callable[[], bool | None] = _broker_assumed_available,
    ) -> None:
        self.hass = hass
        self.store = store
        self.fleet = fleet
        self.panel: str = str(store.data[CONF_PANEL])
        self._ssh_lock = ssh_lock  # fleet-wide: ONE panel SSH op at a time
        # Reads FleetManager's single live broker-connection flag at DECISION time
        # (grace expiry, after the SSH lock, recovery expiry) — never a construction
        # snapshot — so automatic repair/escalation is gated on current broker health.
        self._broker_available = broker_available
        self.availability: str | None = None  # None until the retained LWT arrives
        self.meta: dict[str, Any] | None = None
        self._meta_seen: float | None = None
        self._online_seen: float | None = None
        self.problem = False
        self.problem_reason: str | None = None
        self.legacy_mirror_problem: str | None = None
        self._unsubs: list[Any] = []
        self._grace_cancel: CALLBACK_TYPE | None = None
        self._recovery_cancel: CALLBACK_TYPE | None = None
        self._recovery_activity = False
        self._recovery_window = _RECOVERY_SECONDS
        self._recovery_origin: _RecoveryOrigin = "update"
        # A recovery window whose verdict was suspended because HA's broker link was
        # down when the timer fired (#95). It preserves RECOVERY semantics across the
        # outage: async_broker_reconnected re-arms the recovery window (not grace) so an
        # 'online' LWT still fires repair_succeeded and a still-offline panel still gets
        # the correct 'did not come back' repair_failed with journal diagnosis.
        self._recovery_deferred = False
        # Monotonic marker of the current recovery window. A running _recovery_timeout
        # captures it before its SSH/journal await and defers if it changed — a fresh
        # window superseded this one. The nullable _recovery_cancel handle cannot serve
        # this role: a fresh _recovery_timeout nulls it at its own entry before taking
        # the ssh lock, which would fool a stale timeout into a second escalation.
        self._recovery_generation = 0
        self._last_repair_mono: float | None = None
        self._repairing = False
        # Visible state of a pending update connect retry (#219): attempt, budget,
        # classified reason and backoff. None when no retry is waiting.
        self.update_connect_retry: dict[str, Any] | None = None
        self.update_status: dict[str, Any] = {}
        self._abandoned_close_tasks: set[asyncio.Task[None]] = set()
        # Set true by async_shutdown. A repair already awaiting inside the ssh_lock
        # resumes AFTER shutdown's one-shot cancel; this flag stops it re-arming a
        # timer that would then fire on a torn-down entry and SSH a removed panel.
        self._shutting_down = False
        self._last_firmware: Any = (
            store.data.get(DATA_LAST_FIRMWARE) if isinstance(store, LegacyPanelStore) else None
        )
        # Set by FleetManager for one migration-restoration setup: skip setup work
        # that would contact the panel (the legacy HA-mirror retirement audit).
        self.defer_setup_panel_contact = False

    @property
    def management_id(self) -> str:
        """Return the stable identity used by signals, events, and entities."""
        return self.store.management_id

    def update_config(self, store: PanelConfigStore, fleet: FleetConfig) -> None:
        """Adopt a validated live config snapshot without restarting MQTT watchers."""
        if (
            store.panel_id != self.store.panel_id
            or store.management_id != self.management_id
            or store.data[CONF_PANEL] != self.panel
        ):
            raise ValueError("immutable_panel_runtime_identity")
        self.store = store
        self.fleet = fleet
        self._notify()

    @callback
    def mark_runtime_degraded(self, reason: str) -> None:
        """Expose an isolated setup failure without leaking its exception text."""
        self._set_problem(True, reason)

    @property
    def signal(self) -> str:
        """Dispatcher signal entities subscribe to for state refreshes."""
        return f"{SIGNAL_PANEL_STATE}_{self.management_id}"

    @property
    def _issue_id(self) -> str:
        """Stable issue-registry id for this panel's 'needs attention' repair issue."""
        return f"needs_attention_{self.management_id}"

    @property
    def _voice_issue_id(self) -> str:
        """Issue-registry id for 'voice enabled but satellite not running'."""
        return f"voice_missing_{self.management_id}"

    def _component_issue_id(self, component_id: str) -> str:
        """Return one stable issue ID for an unverified component mutation."""
        return f"component_state_unverified_{self.management_id}_{component_id}"

    def _create_component_state_issue(self, component_id: str, *, enabled: bool) -> None:
        """Report an unproven physical component state without exception text."""
        action = "installation" if enabled else "removal"
        ir.async_create_issue(
            self.hass,
            DOMAIN,
            self._component_issue_id(component_id),
            is_fixable=False,
            severity=ir.IssueSeverity.ERROR,
            translation_key="needs_attention",
            translation_placeholders={
                "panel": self.panel,
                "reason": (
                    f"{component_id} component physical state is unverified after "
                    f"{action}; retry the same component action"
                ),
            },
            learn_more_url=(
                "https://github.com/joyfulhouse/brilliant-mqtt/blob/main/docs/ha-integration.md"
            ),
        )

    def _clear_component_state_issue(self, component_id: str) -> None:
        """Clear an unverified-state issue only after a proven later mutation."""
        ir.async_delete_issue(
            self.hass,
            DOMAIN,
            self._component_issue_id(component_id),
        )

    @property
    def _ha_mirror_issue_id(self) -> str:
        return f"ha_mirror_retired_{self.management_id}"

    def _shell(self) -> PanelShell:
        host = self.store.data[CONF_HOST]
        password = self.store.data[CONF_ROOT_PASSWORD]
        pinned_host_key = self.store.data.get(DATA_SSH_HOST_KEY)
        if isinstance(self.store, LegacyPanelStore):
            return LegacyAsyncsshShell(host, password, pinned_host_key)
        if not isinstance(pinned_host_key, str):
            raise PanelIdentityError("pinned_host_key_required")
        return AsyncsshShell(host, password, pinned_host_key)

    def _shell_unpinned(self) -> PanelShell:
        # Mirrors _shell() but with NO pinned key: this connect WILL offer the root
        # password to whatever host answers. Used only after an explicit opt-in to
        # re-pin a rotated host key (see _connect_for_repair).
        if not isinstance(self.store, LegacyPanelStore):
            raise RuntimeError("fleet_unpinned_shell_forbidden")
        return LegacyAsyncsshShell(
            self.store.data[CONF_HOST],
            self.store.data[CONF_ROOT_PASSWORD],
            None,
        )

    def _host_key_changed_guidance(self) -> str:
        """Return architecture-appropriate recovery without unsafe fleet advice."""
        if isinstance(self.store, LegacyPanelStore):
            return (
                "panel SSH host key changed — open Reconfigure to re-pin, or "
                "enable 'Trust host-key changes' in options"
            )
        return (
            "panel SSH host key changed — verify the configured address; for a "
            "deliberately replaced or reflashed panel, use its explicit Rebind action"
        )

    def _retain_abandoned_close(self, task: asyncio.Task[None]) -> None:
        """Strongly retain and eventually consume a cancellation-resistant close."""
        self._abandoned_close_tasks.add(task)

        def _consume(done: asyncio.Task[None]) -> None:
            self._abandoned_close_tasks.discard(done)
            try:
                done.result()
            except BaseException:
                pass

        task.add_done_callback(_consume)

    async def _async_close_shell(self, shell: PanelShell) -> bool:
        """Close once within a hard bound; never await a stuck task after cancel."""
        close_task = asyncio.create_task(shell.close(), name=f"{self.panel}-bounded-shell-close")
        try:
            done, _pending = await asyncio.wait({close_task}, timeout=_SHELL_CLOSE_TIMEOUT_SECONDS)
        except asyncio.CancelledError:
            close_task.cancel()
            self._retain_abandoned_close(close_task)
            raise
        if close_task not in done:
            close_task.cancel()
            self._retain_abandoned_close(close_task)
            return False
        try:
            close_task.result()
        except BaseException:
            return False
        return True

    async def _async_close_shell_or_raise(self, shell: PanelShell) -> None:
        """Fail closed when a management session cannot be proven closed."""
        if not await self._async_close_shell(shell):
            raise OSError("panel SSH session could not be closed") from None

    async def _connect_for_repair(self, trace: _ConnectTrace | None = None) -> PanelShell:
        """Connect for a management op, honoring the host-key trust policy.

        Pinned connect (verify-before-auth) normally. On a rotated host key
        (HostKeyNotVerifiable):
          - auto-re-pin OFF (default): raise _HostKeyChanged — the password is NEVER
            offered to the new-key host.
          - auto-re-pin ON: one fresh UNPINNED connect (which DOES offer the password to
            the host presenting the new key — the opt-in tradeoff), persist the new key
            to the entry, fire EVENT_HOST_KEY_REPINNED, return the connected shell.
        Any other connect failure propagates unchanged to the caller's handler.
        """
        shell = self._shell()
        try:
            await shell.connect()
        except asyncssh.HostKeyNotVerifiable:
            # Caught BEFORE any generic asyncssh.Error (this is the only except here,
            # so every other connect failure propagates to the caller's handler).
            await self._async_close_shell_or_raise(shell)
            if (
                (trace is not None and not trace.allow_repin)
                or not isinstance(self.store, LegacyPanelStore)
                or not self._opt(OPT_TRUST_HOST_KEY_CHANGES, DEFAULT_TRUST_HOST_KEY_CHANGES)
            ):
                raise _HostKeyChanged from None
            if trace is not None:
                trace.repin_started = True
                if trace.authorize is not None:
                    trace.authorize()
            repinned = self._shell_unpinned()
            try:
                await repinned.connect()  # unpinned: captures the new key (offers the password)
            except asyncio.CancelledError:
                await self._async_close_shell(repinned)
                raise
            except BaseException:
                await self._async_close_shell_or_raise(repinned)
                raise
            new_key = repinned.pinned_host_key()
            if new_key is None:
                await self._async_close_shell_or_raise(repinned)
                # A fresh failure (the unpinned connect succeeded but exposed no key),
                # not caused by the host-key mismatch — chain to None, and it reaches
                # the caller's (OSError, asyncssh.Error) handler as "unreachable".
                raise OSError("no host key captured on re-pin") from None
            if trace is not None and trace.authorize is not None:
                try:
                    trace.authorize()
                except BaseException:
                    await self._async_close_shell(repinned)
                    raise
            self.store.update_data({**self.store.data, DATA_SSH_HOST_KEY: new_key})
            self._fire(EVENT_HOST_KEY_REPINNED, {"new_host_key": new_key})
            return repinned
        except asyncio.CancelledError:
            await self._async_close_shell(shell)
            raise
        except BaseException:
            if trace is not None:
                trace.reached_auth = shell.connect_reached_auth()
            await self._async_close_shell_or_raise(shell)
            raise
        return shell

    def _record_update_errno(self, error: BaseException) -> None:
        """Keep the failing stage's errno and name in update status (#219)."""
        failure = _failure_errno(error)
        if failure is None:
            self.update_status.pop("errno", None)
            self.update_status.pop("errno_name", None)
        else:
            self.update_status["errno"], self.update_status["errno_name"] = failure

    def _set_update_connect_retry(self, state: dict[str, Any] | None) -> None:
        self.update_connect_retry = state
        self._notify()

    @asynccontextmanager
    async def _async_locked_update_connect(
        self, intent: UpdateIntent, *, pilot: UpdatePilot | None = None
    ) -> AsyncIterator[PanelShell]:
        """Yield a connected shell under the fleet SSH lock, retrying transient faults.

        Only connect and the non-enrolling identity probe are retried (#219).
        A repeat cannot duplicate admission, baseline capture or any
        later stage. The caller must already own this panel's ``_repairing`` mutex,
        which stays held across the backoff so no other update or repair of THIS
        panel is admitted. The fleet-wide ``_ssh_lock`` is released while waiting so
        other panels are not stalled by an unreachable one; it is held, uninterrupted,
        from the successful connect through the whole update body.

        Raises ``_PanelConnectFailed`` (with the attempt count) for an exhausted,
        expired or permanent connect failure; ``_HostKeyChanged`` and identity errors
        propagate unchanged on their first occurrence. A failure is retried only when
        it is a classified network fault before authentication or while reading
        identities after a successful pinned connection. Never retry the opt-in
        re-pin connect. Cancellation (HA shutdown, entity removal) interrupts the
        backoff or a lock wait immediately; a latched shutdown is re-checked after
        every lock acquisition and after every backoff and stops without connecting.
        The deadline runs from the first lock acquisition (see the constants).
        """
        connect_deadline: float | None = None
        attempt = 0
        failure: OSError | asyncssh.Error | None = None
        try:
            while True:
                attempt += 1
                trace = _ConnectTrace(authorize=intent.authorize, allow_repin=pilot is None)
                if connect_deadline is None:
                    await self._ssh_lock.acquire()
                    started = _connect_retry_clock()
                    intent.deadline = started + _UPDATE_RETRY_DEADLINE_S
                    connect_deadline = started + _CONNECT_RETRY_DEADLINE_S
                else:
                    remaining = connect_deadline - _connect_retry_clock()
                    if remaining <= 0:
                        raise _PanelConnectFailed(failure, attempt - 1) from None
                    try:
                        async with asyncio.timeout(remaining):
                            await self._ssh_lock.acquire()
                    except TimeoutError:
                        raise _PanelConnectFailed(failure, attempt - 1) from None
                try:
                    if self._shutting_down:
                        raise _PanelConnectFailed(failure, attempt - 1, shutdown=True)
                    if attempt > 1 and _connect_retry_clock() >= connect_deadline:
                        raise _PanelConnectFailed(failure, attempt - 1)
                    self.update_status = {"stage": "connect", "attempt": attempt}
                    await self._async_require_update_slot(intent)
                    if intent.soak is not None:
                        trace.allow_repin = False
                    await intent.checkpoint(
                        "connect",
                        attempt=attempt,
                        max_attempts=_CONNECT_RETRY_MAX_ATTEMPTS,
                        deadline=time.time() + intent.deadline - _connect_retry_clock(),
                    )
                    await intent.check_candidate(str(_payload_dir()))
                    shell: PanelShell | None = None
                    try:
                        remaining = connect_deadline - _connect_retry_clock()
                        if remaining <= 0:
                            raise _PanelConnectFailed(failure, attempt - 1)
                        async with asyncio.timeout(remaining):
                            shell = await self._connect_for_repair(trace)
                            if self._shutting_down:
                                raise _PanelConnectFailed(None, attempt, shutdown=True)
                            intent.authorize()
                            if pilot is not None and shell.pinned_host_key() != self.store.data.get(
                                DATA_SSH_HOST_KEY
                            ):
                                raise PanelOpError("update_owner_changed")
                            self.update_status["stage"] = "identity_probe"
                            intent.probe = await panel_ops._read_release_identities(
                                shell, probe=True
                            )
                            await intent.check_candidate(str(_payload_dir()))
                            if _connect_retry_clock() >= connect_deadline:
                                raise _PanelConnectFailed(None, attempt)
                    except (OSError, asyncssh.Error) as error:
                        if shell is not None:
                            closed = await self._async_close_shell(shell)
                            if not closed or not self.store.data.get(DATA_SSH_HOST_KEY):
                                raise _PanelConnectFailed(error, attempt) from None
                        failure = error
                        self.update_status["error"] = _classify_transient_connect_failure(
                            error
                        ) or (
                            "authentication_failed"
                            if isinstance(error, asyncssh.PermissionDenied)
                            else "connect_failed"
                        )
                        self._record_update_errno(error)
                    except BaseException:
                        if shell is not None:
                            await self._async_close_shell(shell)
                        raise
                    else:
                        self._set_update_connect_retry(None)
                        yield shell
                        return
                finally:
                    self._ssh_lock.release()
                _log_connect_failure(self.panel, failure)
                reason = (
                    None
                    if trace.repin_started or trace.reached_auth
                    else _classify_transient_connect_failure(failure)
                )
                if reason is None or attempt >= _CONNECT_RETRY_MAX_ATTEMPTS:
                    raise _PanelConnectFailed(failure, attempt) from None
                if self._shutting_down:
                    raise _PanelConnectFailed(failure, attempt, shutdown=True) from None
                delay = _connect_retry_delay(attempt)
                if _connect_retry_clock() + delay > connect_deadline:
                    raise _PanelConnectFailed(failure, attempt) from None
                _LOGGER.warning(
                    "%s: agent update connect attempt %d/%d failed (%s); retrying in %.1f s",
                    self.panel,
                    attempt,
                    _CONNECT_RETRY_MAX_ATTEMPTS,
                    reason,
                    delay,
                )
                self.update_status.update(
                    next_attempt=attempt + 1,
                    retry_in_seconds=delay,
                )
                self._set_update_connect_retry(
                    {
                        "attempt": attempt,
                        "max_attempts": _CONNECT_RETRY_MAX_ATTEMPTS,
                        "reason": reason,
                        "retry_in_seconds": delay,
                    }
                )
                await _connect_retry_sleep(delay)
                if self._shutting_down:
                    raise _PanelConnectFailed(failure, attempt, shutdown=True) from None
        finally:
            if self.update_connect_retry is not None:
                self._set_update_connect_retry(None)

    async def async_setup(self) -> None:
        self._shutting_down = False
        try:
            self._unsubs.append(
                await mqtt.async_subscribe(
                    self.hass, availability_topic(self.panel), self._on_availability
                )
            )
            self._unsubs.append(
                await mqtt.async_subscribe(self.hass, meta_topic(self.panel), self._on_meta)
            )
            if (
                not self.defer_setup_panel_contact
                and isinstance(self.store, LegacyPanelStore)
                and self._legacy_retirement_evidence(include_verified_history=True)
            ):
                await self.async_retire_legacy_ha_mirror(force_history_audit=True)
        except BaseException:
            for failure in self._drain_unsubscribers():
                _LOGGER.warning(
                    "%s: subscription cleanup failed after setup failure (%s)",
                    self.panel,
                    type(failure).__name__,
                )
            raise

    def _drain_unsubscribers(self) -> list[BaseException]:
        """Release every MQTT subscriber and clear ownership before callbacks run."""
        unsubscribers = tuple(self._unsubs)
        self._unsubs.clear()
        failures: list[BaseException] = []
        for unsubscribe in unsubscribers:
            try:
                unsubscribe()
            except BaseException as error:
                failures.append(error)
        return failures

    async def async_shutdown(self) -> None:
        # Latch shutdown FIRST: a repair wedged in the ssh_lock checks this flag
        # before (re-)arming a timer, so it cannot schedule one past this cancel.
        self._shutting_down = True
        # Cancel any in-flight timers BEFORE dropping the subscriptions so an entry
        # unload (or reload) never leaves a grace/recovery callback dangling.
        failures: list[BaseException] = []
        for attribute in ("_grace_cancel", "_recovery_cancel"):
            cancel: CALLBACK_TYPE | None = getattr(self, attribute)
            setattr(self, attribute, None)
            if cancel is None:
                continue
            try:
                cancel()
            except BaseException as error:
                failures.append(error)
        failures.extend(self._drain_unsubscribers())
        if failures:
            for secondary in failures[1:]:
                _LOGGER.warning(
                    "%s: additional runtime cleanup failed (%s)",
                    self.panel,
                    type(secondary).__name__,
                )
            raise failures[0]

    @callback
    def _notify(self) -> None:
        async_dispatcher_send(self.hass, self.signal)

    def _opt(self, key: str, default: Any) -> Any:
        if isinstance(self.store, LegacyPanelStore):
            return self.store.options.get(key, default)
        if key == OPT_TRUST_HOST_KEY_CHANGES:
            return default
        fleet_default = default
        if key == OPT_AUTO_REPAIR:
            fleet_default = self.fleet.auto_repair
        elif key == OPT_OFFLINE_GRACE_MINUTES:
            fleet_default = self.fleet.offline_grace_minutes
        elif key == OPT_REPAIR_COOLDOWN_MINUTES:
            fleet_default = self.fleet.repair_cooldown_minutes
        return self.store.options.get(key, fleet_default)

    def _panel_override(self, key: str, default: Any) -> Any:
        """Read new-fleet feature overrides while preserving legacy data layout."""
        if isinstance(self.store, LegacyPanelStore):
            return self.store.data.get(key, default)
        return self.store.options.get(key, default)

    def _stored_hue_ca_cert(self) -> str:
        """Resolve the effective diyHue CA from the authoritative stored config.

        Callers hold the fleet-wide SSH lock, which the fleet and panel CA edit flows
        also take, so the value cannot change between this read and the panel write.
        The runtime ``self.fleet`` snapshot is deliberately not used: an asynchronous
        reconcile refreshes it and may still be pending after a fleet CA edit. A
        panel's non-blank override wins over the fleet default. Returns the canonical
        PEM (pure ASCII, LF, re-encoded from DER — what the panel's hue-ca tool parses)
        of exactly one valid certificate, or "" when none is configured.
        """
        store = self.store
        if isinstance(store, FleetPanelStore):
            subentry = store.entry.subentries.get(store.subentry_id)
            overrides = subentry.data.get(CONF_FEATURE_OVERRIDES) if subentry else None
            try:
                fleet_default = FleetConfig.from_entry(store.entry).hue_ca_cert
            except EntryDataError:
                return ""
            if not isinstance(overrides, Mapping):
                return ""
        else:
            overrides = {CONF_HUE_CA_CERT: self._panel_override(CONF_HUE_CA_CERT, "")}
            fleet_default = self.fleet.hue_ca_cert
        candidate = effective_hue_ca_cert(overrides, fleet_default)
        return canonical_hue_ca_certificate(candidate) or ""

    def _fire(self, event_type: str, data: dict[str, Any] | None = None) -> None:
        self.hass.bus.async_fire(
            EVENT_TYPE,
            {
                "type": event_type,
                "panel": self.panel,
                "entry_id": self.management_id,
            }
            | (data or {}),
        )

    @callback
    def _set_problem(
        self,
        problem: bool,
        reason: str | None,
        *,
        notify: bool = True,
    ) -> None:
        changed = (self.problem, self.problem_reason) != (problem, reason)
        self.problem = problem
        self.problem_reason = reason
        if not problem:
            # The panel recovered (or the problem otherwise cleared): drop any open
            # "needs attention" repair issue so it doesn't linger after recovery.
            ir.async_delete_issue(self.hass, DOMAIN, self._issue_id)
        if notify and changed:
            self._notify()

    def _legacy_retirement_evidence(self, *, include_verified_history: bool = False) -> bool:
        if not isinstance(self.store, LegacyPanelStore):
            return False
        components = self.store.data.get(CONF_COMPONENTS, {})
        component_evidence = (
            isinstance(components, Mapping) and components.get(COMPONENT_HA_MIRROR) is True
        )
        config_evidence = any(
            key in self.store.data
            for key in (
                CONF_HA_MIRROR_WS_URL,
                CONF_HA_MIRROR_TOKEN,
                CONF_HA_MIRROR_LEADER_PRIORITY,
            )
        )
        return (
            component_evidence
            or config_evidence
            or (
                include_verified_history
                and self.store.data.get(DATA_HA_MIRROR_RETIRE_VERIFIED) is True
            )
        )

    def _create_ha_mirror_retirement_issue(self) -> None:
        ir.async_create_issue(
            self.hass,
            DOMAIN,
            self._ha_mirror_issue_id,
            is_fixable=False,
            severity=ir.IssueSeverity.WARNING,
            translation_key="ha_mirror_retired",
            translation_placeholders={
                "panel": self.panel,
                "reason": "Physical-Control hosting was disabled for responsiveness safety",
            },
            learn_more_url="https://github.com/joyfulhouse/brilliant-mqtt/blob/main/docs/ha-integration.md",
        )

    @staticmethod
    def _ha_mirror_absent(state: panel_ops.HaMirrorState) -> bool:
        return not any(
            (
                state.unit_present,
                state.env_present,
                state.enabled,
                state.active,
                state.staged_env_present,
                state.payload_present,
            )
        )

    def _persist_verified_ha_mirror_retirement(self) -> None:
        if not isinstance(self.store, LegacyPanelStore):
            return
        data = dict(self.store.data)
        components = dict(data.get(CONF_COMPONENTS) or {})
        components[COMPONENT_HA_MIRROR] = False
        data[CONF_COMPONENTS] = components
        data[DATA_HA_MIRROR_RETIRE_VERIFIED] = True
        if self.fleet.ha_control_enabled:
            for key in (
                CONF_HA_MIRROR_WS_URL,
                CONF_HA_MIRROR_TOKEN,
                CONF_HA_MIRROR_LEADER_PRIORITY,
            ):
                data.pop(key, None)
        self.store.update_data(data)

    def _finalize_verified_ha_mirror_retirement(self) -> None:
        """Persist proof only after the owning shell has closed successfully."""
        self._persist_verified_ha_mirror_retirement()
        self.legacy_mirror_problem = None
        ir.async_delete_issue(self.hass, DOMAIN, self._ha_mirror_issue_id)

    def _complete_ha_mirror_retirement_after_close(
        self, result: bool | None, close_ok: bool
    ) -> None:
        """Finalize verified absence only after the transport has really closed."""
        if result is not True:
            return
        if close_ok:
            self._finalize_verified_ha_mirror_retirement()
            return
        self.legacy_mirror_problem = "Legacy HA mirror retirement could not be verified"
        self._create_ha_mirror_retirement_issue()

    async def _async_retire_legacy_ha_mirror_on_shell(self, shell: PanelShell) -> bool | None:
        """Uninstall and prove absence; the shell owner finalizes after close."""
        if await panel_ops.baseline_retained(shell):
            return None
        initial = await panel_ops.inspect_ha_mirror(shell)
        evidence = self._legacy_retirement_evidence() or not self._ha_mirror_absent(initial)
        if not evidence:
            return None
        self._create_ha_mirror_retirement_issue()
        await panel_ops.uninstall_ha_mirror(shell)
        verified = await panel_ops.inspect_ha_mirror(shell)
        if not self._ha_mirror_absent(verified):
            self.legacy_mirror_problem = "Legacy HA mirror retirement could not be verified"
            return False
        return True

    async def async_retire_legacy_ha_mirror(self, *, force_history_audit: bool = False) -> bool:
        """Best-effort bounded retirement; panel outages never block entry setup."""
        if not self._legacy_retirement_evidence(include_verified_history=force_history_audit):
            return True

        self._create_ha_mirror_retirement_issue()
        shell: PanelShell | None = None
        result: bool | None = False
        failure = False
        cancellation: asyncio.CancelledError | None = None
        try:
            async with asyncio.timeout(_LEGACY_RETIRE_TIMEOUT_SECONDS):
                async with self._ssh_lock:
                    try:
                        if self._shutting_down:
                            return False
                        shell = await self._connect_for_repair()
                        result = await self._async_retire_legacy_ha_mirror_on_shell(shell)
                    except asyncio.CancelledError as error:
                        cancellation = error
                    except (_HostKeyChanged, OSError, asyncssh.Error, PanelOpError):
                        failure = True
                    close_ok = True
                    if shell is not None:
                        close_ok = await self._async_close_shell(shell)
                    if cancellation is not None:
                        self.legacy_mirror_problem = "Legacy HA mirror retirement was interrupted"
                        raise cancellation
                    if failure or not close_ok:
                        self.legacy_mirror_problem = (
                            "Legacy HA mirror retirement could not be verified"
                        )
                        _LOGGER.warning(
                            "%s: legacy HA mirror retirement could not be verified",
                            self.panel,
                        )
                        return False
                    if result is True or (force_history_audit and result is None):
                        self._finalize_verified_ha_mirror_retirement()
                    return result is not False
        except asyncio.CancelledError:
            self.legacy_mirror_problem = "Legacy HA mirror retirement was interrupted"
            raise
        except (TimeoutError, _HostKeyChanged, OSError, asyncssh.Error, PanelOpError):
            self.legacy_mirror_problem = "Legacy HA mirror retirement could not be verified"
            _LOGGER.warning("%s: legacy HA mirror retirement could not be verified", self.panel)
            return False

    def _cancel(self, attr: str) -> None:
        cancel: CALLBACK_TYPE | None = getattr(self, attr)
        if cancel is not None:
            cancel()
            setattr(self, attr, None)

    def _broker_unavailable(self) -> bool:
        """True only when HA's own link to the MQTT broker is known to be down.

        A panel that merely LOOKS offline because HA itself lost the broker (not
        the panel) must not be auto-repaired or escalated (#95): the LWT/meta
        evidence the state machine reads is unobservable while the broker link is
        down. Unknown (None, before the first connection-status callback) and
        connected both read as available, so nothing is gated spuriously.
        """
        return self._broker_available() is False

    @callback
    def async_broker_reconnected(self) -> None:
        """Re-drive whatever automatic work the broker outage deferred (#95).

        Two kinds of work are DEFERRED (not escalated) while the broker is down:
          - a RECOVERY verdict suspended by _recovery_timeout: re-arm the SAME recovery
            window (origin preserved) so an 'online' LWT still reports repair_succeeded
            and a still-offline panel still gets the correct 'did not come back' verdict;
          - a grace-expiry auto-repair deferred by _grace_expired: a fresh grace window
            re-judges the still-offline panel from post-reconnect availability evidence.
        _arm_offline_grace is a guarded no-op for an online/repairing panel, one that
        already has a timer, or a retained-ledger fault, so re-arming never duplicates
        work; the recovery re-arm is likewise skipped while shutting down or repairing.
        """
        if self._recovery_deferred:
            self._recovery_deferred = False
            if not self._shutting_down and not self._repairing:
                self._arm_recovery(self._recovery_origin)
            return
        self._arm_offline_grace()

    @callback
    def _arm_offline_grace(self) -> None:
        """Ensure an offline panel retains exactly one path to recovery."""
        if (
            self._shutting_down
            or self.availability != AVAILABILITY_OFFLINE
            or self.problem_reason == _RETAINED_LEDGER_PROBLEM
            or self._grace_cancel is not None
            or self._recovery_cancel is not None
            or self._recovery_deferred
            or self._repairing
        ):
            # _recovery_deferred is a recovery window suspended by a broker outage (#95):
            # its verdict is re-armed as RECOVERY by async_broker_reconnected, so an
            # offline LWT / ledger-clear landing meanwhile must NOT also start a grace
            # timer that could race the reconnect into a within-cooldown escalation.
            return
        grace_s = self._opt(OPT_OFFLINE_GRACE_MINUTES, DEFAULT_OFFLINE_GRACE_MINUTES) * 60
        _LOGGER.info(
            "%s: bridge is unavailable (LWT offline); starting %d-minute grace period",
            self.panel,
            grace_s // 60,
        )
        self._grace_cancel = async_call_later(
            self.hass,
            grace_s,
            self._grace_expired,
        )

    async def _on_availability(self, msg: ReceiveMessage) -> None:
        if self._shutting_down:
            return  # defense-in-depth: never arm a timer on a torn-down entry
        previous_state = (self.availability, self.problem, self.problem_reason)
        try:
            payload = decode_mqtt_payload(msg.payload)
        except (TypeError, UnicodeDecodeError):
            _LOGGER.warning("%s: discarded invalid bridge availability payload", self.panel)
            payload = None
        else:
            # Any decodable LWT/availability publish is the bridge (or its broker
            # session) showing signs of life; undecodable bytes prove nothing.
            self._recovery_activity = True
        self._online_seen = time.monotonic() if payload == AVAILABILITY_ONLINE else None
        if self._online_seen is None:
            self._meta_seen = None
        self.availability = payload
        if payload == AVAILABILITY_ONLINE:
            self._cancel("_grace_cancel")
            if self._recovery_cancel is not None or self._recovery_deferred:
                # A pending recovery window OR one whose verdict was broker-outage
                # deferred (#95): the bridge is back → the repair succeeded.
                self._cancel("_recovery_cancel")
                self._recovery_deferred = False
                self._fire(EVENT_REPAIR_SUCCEEDED)
            # A retained online value can predate a newer bridge diagnostic.
            # Only ordinary bridge meta proves the ledger itself recovered.
            if self.problem_reason != _RETAINED_LEDGER_PROBLEM:
                self._set_problem(False, None, notify=False)
        elif payload == AVAILABILITY_OFFLINE:
            self._arm_offline_grace()
        if previous_state != (self.availability, self.problem, self.problem_reason):
            self._notify()

    async def _grace_expired(self, _now: datetime) -> None:
        self._grace_cancel = None
        if self._shutting_down:
            return
        if self.problem_reason == _RETAINED_LEDGER_PROBLEM:
            return
        if self.availability not in (AVAILABILITY_OFFLINE, None):
            return
        if self._broker_unavailable():
            # availability is OFFLINE or None here (checked just above). A panel can only
            # look offline THROUGH the broker; while HA's own link is down that evidence is
            # untrustworthy — defer BOTH auto-repair and the offline escalations below so a
            # broker outage triggers no SSH work and no misleading per-panel issue (#95).
            # async_broker_reconnected re-arms grace on reconnect, but only for an OFFLINE
            # panel; a None-availability panel it cannot re-arm, so arm an unreachable-style
            # _grace_expired recheck DIRECTLY (grace was cleared at the top of this call → no
            # stacking) rather than falling through to async_repair, which would spam
            # repair_started + payload fetches for the whole outage.
            if self.availability is None:
                self._grace_cancel = async_call_later(
                    self.hass, _UNREACHABLE_RECHECK_SECONDS, self._grace_expired
                )
            _LOGGER.info(
                "%s: bridge appears offline but HA's MQTT broker is unavailable; "
                "deferring auto-repair until the broker reconnects",
                self.panel,
            )
            return
        if not self._opt(OPT_AUTO_REPAIR, DEFAULT_AUTO_REPAIR):
            self._escalate("bridge offline past grace period (auto-repair is off)")
            return
        cooldown_s = self._opt(OPT_REPAIR_COOLDOWN_MINUTES, DEFAULT_REPAIR_COOLDOWN_MINUTES) * 60
        if (
            self._last_repair_mono is not None
            and time.monotonic() - self._last_repair_mono < cooldown_s
        ):
            self._escalate("bridge offline again within the repair cooldown")
            return
        await self.async_repair(trigger="auto")

    def _escalate(self, reason: str) -> None:
        self._fire(EVENT_NEEDS_ATTENTION, {"reason": reason})
        # Surface as a repair issue (was a persistent_notification). _set_problem(True)
        # below records the same problem/reason the binary_sensor reads; _set_problem(
        # False) on recovery deletes this issue.
        ir.async_create_issue(
            self.hass,
            DOMAIN,
            self._issue_id,
            is_fixable=False,
            severity=ir.IssueSeverity.ERROR,
            translation_key="needs_attention",
            translation_placeholders={"panel": self.panel, "reason": reason},
            learn_more_url="https://github.com/joyfulhouse/brilliant-mqtt/blob/main/docs/ha-integration.md",
        )
        self._set_problem(True, reason)

    @staticmethod
    def _translated_failure(translation_key: str, summary: str) -> HomeAssistantError:
        """Build one translated exception carrying only fixed failure context."""
        return HomeAssistantError(
            translation_domain=DOMAIN,
            translation_key=translation_key,
            translation_placeholders={"error": summary},
        )

    def _broker_release_settings(self) -> PanelBrokerReleaseSettings:
        """Render broker settings without exporting fleet credentials.

        A custom CA needs a nonempty path to release its public bytes. Connected
        operations stage those bytes first and render again with the exact
        content-addressed path returned by ``stage_mqtt_ca``.
        """
        mqtt_ca_path = (
            f"{PANEL_MQTT_TLS_DIR}/mqtt-ca-0000000000000000.pem"
            if self.fleet.broker.has_custom_ca
            else None
        )
        return self.fleet.broker.panel_release_settings(
            panel=self.panel,
            mesh_priority=self.store.data[CONF_MESH_PRIORITY],
            scene_bridge_enabled=self.fleet.ha_control_enabled,
            mqtt_ca_path=mqtt_ca_path,
            hot_poll_seconds=self.store.data.get(CONF_HOT_POLL_SECONDS),
            resync_seconds=self.store.data.get(CONF_RESYNC_SECONDS),
        )

    async def _async_stage_broker_ca(self, shell: PanelShell) -> str:
        """Stage optional public trust material and return its bound environment."""
        settings = self._broker_release_settings()
        if settings.mqtt_ca is not None:
            staged_path = await panel_ops.stage_mqtt_ca(shell, settings.mqtt_ca)
            settings = self.fleet.broker.panel_release_settings(
                panel=self.panel,
                mesh_priority=self.store.data[CONF_MESH_PRIORITY],
                scene_bridge_enabled=self.fleet.ha_control_enabled,
                mqtt_ca_path=staged_path,
                hot_poll_seconds=self.store.data.get(CONF_HOT_POLL_SECONDS),
                resync_seconds=self.store.data.get(CONF_RESYNC_SECONDS),
            )
            if staged_path not in settings.environment:
                raise PanelOpError("staged MQTT CA path did not match rendered environment")
        return settings.environment

    def _identity_components(self) -> tuple[str, ...]:
        from .components import selected_core_ids

        return selected_core_ids(self.store.data)

    async def _unit_contents(self) -> str:
        """Read the bundled service unit without creating a throwaway broker env."""
        return await self.hass.async_add_executor_job(
            (_payload_dir() / "brilliant-mqtt.service").read_text
        )

    async def _payload_version(self) -> str:
        """The bundled agent payload's version string (read off-thread; blocking IO)."""
        return (
            await self.hass.async_add_executor_job((_payload_dir() / "VERSION").read_text)
        ).strip()

    def _voice_env(self, wake_word: str | None = None) -> str:
        """Render the voice env. *wake_word* overrides the persisted value so a push can
        use a NOT-YET-persisted word (async_set_voice_wake_word persists only on success).
        """
        return panel_ops.render_voice_env(
            panel=self.panel,
            name=panel_device_name(self.panel),
            api_port=6053,  # LVA ESPHome API; not exposed per-panel this phase
            wake_word=wake_word
            if wake_word is not None
            else self._panel_override(CONF_VOICE_WAKE_WORD, DEFAULT_VOICE_WAKE_WORD),
            ha_host=self._panel_override(CONF_VOICE_HA_HOST, ""),
            enable_aec=False,  # AEC ships OFF (barge-in tuning is a follow-up)
        )

    async def _deploy_voice(self, shell: PanelShell, tarball: str) -> None:
        """Install/enable the voice satellite on a connected shell (idempotent).

        Deploys the payload only when absent (an OTA wipes /etc but not /var, so the
        common case just restores the unit/env from the surviving payload).
        """
        await panel_ops.require_voice_architecture(shell)
        vstate = await panel_ops.inspect_voice(shell)
        if not vstate.payload_present:
            await panel_ops.deploy_voice_payload(shell, tarball, VOICE_PAYLOAD_VERSION)
        await panel_ops.ensure_voice_config(shell, self._voice_env())
        await panel_ops.enable_voice(shell)

    async def _relay_watchdog(
        self,
        shell: PanelShell,
        spec: _WatchdogRelaySpec,
        version: str,
    ) -> Exception | None:
        """Restore one selected watchdog without blocking the bridge operation.

        A stale or missing VERSION marker prompts a deployment check. If
        the admitted code digest already matches, the installed marker stays
        unchanged. Restore the unit and enable the service in either case.
        Only a code swap requires a restart to load the new code.

        A known failure is retried once after a short delay (the relay runs
        inside a longer operation — a repair or an Update-entity install —
        whose SSH session is often slow on marginal links). A restart owed by
        this call's deploy is carried across the retry even when the VERSION
        marker already reads converged, and, when both attempts fail while the
        marker says the new code is live, the service is force-restarted once
        more. That closes the 2026-09-10 guest-bath hole: the first attempt
        failed AFTER the swap + VERSION stamp, and anything that trusts the
        marker alone skips the restart, leaving the pre-update process running
        code it never loaded.
        """
        payload_dir = _payload_dir()
        error: Exception | None = None
        owes_restart = False
        for attempt in range(2):
            if attempt:
                await asyncio.sleep(_WATCHDOG_RELAY_RETRY_DELAY_S)
            try:
                # The unit read stays inside the attempt: a missing/unreadable
                # bundled unit must degrade to a warning, never fail the bridge
                # operation the relay rides on.
                unit = await self.hass.async_add_executor_job(
                    (payload_dir / spec.service_filename).read_text
                )
                state = await spec.inspect(shell)
                # Outside the canaried update the transaction keeps differing installed
                # watchdog code (#220): re-lay its own unit and service, never upgrade.
                if (
                    not owes_restart
                    and not panel_ops.release_keeps_incumbent(spec.payload_subdir)
                    and (
                        not state.payload_present
                        or state.version != version
                        or panel_ops.release_component_changed(spec.payload_subdir)
                    )
                ):
                    owes_restart = await spec.deploy(
                        shell, str(payload_dir / spec.payload_subdir), version
                    )
                await spec.ensure_unit(shell, unit)
                await spec.enable(shell)
                if owes_restart:
                    # Owed by THIS call's deploy (or carried from the failed
                    # previous attempt): the VERSION marker alone must never
                    # excuse skipping it — the running process may predate the
                    # stamp (the 2026-09-10 guest-bath hole).
                    await spec.restart(shell)
                    owes_restart = False
            except (OSError, asyncssh.Error, PanelOpError, tarfile.TarError) as err:
                if isinstance(shell, AuthorizedShell):
                    shell.require_acknowledged()
                if isinstance(err, panel_ops.ReleaseIdentityBlocked):
                    raise
                if isinstance(err, panel_ops.ReleaseCodeChangeRefused):
                    return err  # a policy refusal: retrying cannot change it
                error = err
                continue
            return None
        if error is not None and owes_restart:
            # Both attempts failed while owing a restart; the marker may still
            # say the new code is live, so try once more before giving up.
            try:
                state = await spec.inspect(shell)
            except (OSError, asyncssh.Error, PanelOpError, tarfile.TarError):
                return error
            if state.payload_present and state.version == version:
                try:
                    await spec.restart(shell)
                except (OSError, asyncssh.Error, PanelOpError):
                    pass
        return error

    async def _relay_selected_components(
        self, shell: PanelShell, *, context: str, version: str
    ) -> None:
        """Re-lay every selected companion component on a connected shell.

        Shared by async_repair, _refresh_staged_copies and async_update_agent. An
        OTA wipes /etc/systemd/system/ (units) — and for hue-ca also /data — even
        though the code in /var survives, so each selected component gets its unit
        re-laid, its code updated when needed and allowed,
        and its service (re)enabled. A known relay failure is best effort, but
        an unacknowledged dispatch during a managed update requires recovery.
        *context* selects the warning suffix ("repair" / "refresh" / "update").
        """
        from .components import selected_ids  # lazy: components imports manager

        suffix = _RELAY_CONTEXT_SUFFIX[context]
        selected = selected_ids(self.store.data)
        for component_id, spec in (
            (COMPONENT_WIFI_WATCHDOG, _WIFI_WATCHDOG_RELAY),
            (COMPONENT_BUS_WATCHDOG, _BUS_WATCHDOG_RELAY),
        ):
            if component_id in selected:
                failure = await self._relay_watchdog(shell, spec, version)
                if isinstance(shell, AuthorizedShell):
                    shell.require_acknowledged()
                if failure:
                    _LOGGER.warning("%s: %s %s", self.panel, spec.label, suffix)
        if COMPONENT_HUE_CA in selected and not await panel_ops.baseline_retained(shell):
            if await self._relay_hue_ca(shell):
                _LOGGER.warning("%s: hue-ca %s", self.panel, suffix)

    async def _relay_hue_ca(self, shell: PanelShell) -> Exception | None:
        """Restore the selected hue-ca recovery hook without blocking the bridge op.

        Bespoke sibling of _relay_watchdog: the hook needs TWO unit files (a oneshot
        .service the .timer activates) plus the operator's CA PEM, so it can't reuse
        _WatchdogRelaySpec verbatim. An OTA wipes /etc/systemd/system/ (dropping the
        units) AND /data (the pinned Hue CA bundle the hook re-appends) — but the code
        + the CA PEM this hook already wrote to PANEL_HUE_CA_CERT_FILE both live under
        /var and normally survive. So the common case is a pure re-lay + re-enable;
        deploy_hue_ca (which re-writes the code AND the CA) only runs when the /var
        payload itself was also lost. Mirrors deploy_hue_ca's own contract (CA is
        written only after a successful code swap) by never redeploying with an empty
        CA — matching _hue_ca_install's guard — and skips the whole relay (not just
        the redeploy) when the code is gone and no CA is configured, since enabling
        the timer then would just fail every run.
        """
        try:
            payload_dir = _payload_dir()
            service = await self.hass.async_add_executor_job(
                (payload_dir / "brilliant-hue-ca.service").read_text
            )
            timer = await self.hass.async_add_executor_job(
                (payload_dir / "brilliant-hue-ca.timer").read_text
            )
            state = await panel_ops.inspect_hue_ca(shell)
            if not state.payload_present:
                ca_pem = self._stored_hue_ca_cert().strip()
                if not ca_pem:
                    _LOGGER.warning(
                        "%s: hue-ca code is missing and no CA certificate is "
                        "configured; skipping the hue-ca relay",
                        self.panel,
                    )
                    return None
                await panel_ops.deploy_hue_ca(shell, str(payload_dir / "hue_ca"), ca_pem)
            await panel_ops.ensure_hue_ca_units(shell, service, timer)
            await panel_ops.enable_hue_ca(shell)
        except (OSError, asyncssh.Error, PanelOpError) as err:
            return err
        return None

    def _auto_repair_still_warranted(self) -> bool:
        """Re-confirm an automatic repair is still needed after the fleet SSH-lock wait.

        An auto-repair queued behind the fleet-wide SSH lock can go stale while it
        waits (#95): the entry began shutting down, the panel reported back online, or
        HA lost the broker (so the offline evidence is no longer trustworthy). Any of
        these means the queued automatic mutation must be skipped rather than SSHing
        and rewriting config on a panel that no longer needs it. Manual repairs never
        consult this — an operator's explicit request runs regardless (criterion 3).
        """
        return not (
            self._shutting_down
            or self.availability not in (AVAILABILITY_OFFLINE, None)
            or self._broker_unavailable()
        )

    def _skip_stale_auto_repair(self) -> None:
        """Close out an auto-repair abandoned after the fleet SSH lock (#95).

        EVENT_REPAIR_STARTED already fired, so the started→terminal contract must be
        honoured: a panel that recovered on its own (online) met the repair's goal →
        repair_succeeded and the problem clears. A broker-drop/shutdown skip is a
        defer/abort with no verdict (re-driven by reconnect/teardown), logged only.
        No cooldown is recorded and no recovery timer is armed.

        The one exception is a broker-down skip while availability is UNKNOWN (None):
        async_broker_reconnected re-arms grace only for an OFFLINE panel, so a None
        panel would otherwise be re-drivable only by a fresh LWT. Arm an unreachable-
        style _grace_expired recheck (mirrors async_repair's connect-failure path) so
        it is re-evaluated after the broker likely returns.
        """
        if self.availability == AVAILABILITY_ONLINE:
            self._fire(EVENT_REPAIR_SUCCEEDED)
            if self.problem_reason != _RETAINED_LEDGER_PROBLEM:
                self._set_problem(False, None)
        elif self.availability is None and not self._shutting_down and self._grace_cancel is None:
            self._grace_cancel = async_call_later(
                self.hass, _UNREACHABLE_RECHECK_SECONDS, self._grace_expired
            )
        _LOGGER.info(
            "%s: auto-repair no longer warranted after the fleet SSH wait "
            "(shutting down, panel back online, or broker unavailable); skipping",
            self.panel,
        )

    def _bridge_seems_stuck(self) -> bool:
        """Whether a running bridge is confirmed offline, seen from a connected broker."""
        return (
            not self._shutting_down
            and self.availability == AVAILABILITY_OFFLINE
            and self._broker_available() is True
        )

    async def async_repair(self, trigger: str = "manual") -> None:
        """Restore unit/env + enable; recovery is confirmed by the availability LWT."""
        if self._repairing:
            return
        self._repairing = True
        # A grace timer may be pending (armed by _on_availability on offline). Cancel it
        # so it can't later fire _grace_expired → within-cooldown → a spurious
        # needs_attention during the recovery window this repair opens.
        self._cancel("_grace_cancel")
        self._fire(EVENT_REPAIR_STARTED, {"trigger": trigger})
        try:
            # Pre-fetch the voice tarball BEFORE taking the SSH lock (the download is slow
            # and lock-free), but INSIDE this try so its finally always resets _repairing.
            # async_fetch_voice_payload raises ONLY VoicePayloadError, but keep this defensive:
            # any escape here would otherwise wedge _repairing=True forever (it is called from
            # timers/the Repair button).
            voice_tarball: str | None = None
            if self.store.data.get(CONF_COMPONENTS, {}).get(COMPONENT_VOICE, False):
                try:
                    voice_tarball = await async_fetch_voice_payload(self.hass)
                except VoicePayloadError:
                    _LOGGER.warning(
                        "%s: voice payload fetch failed during repair",
                        self.panel,
                    )
            async with self._ssh_lock:
                if trigger == "auto" and not self._auto_repair_still_warranted():
                    # Revalidated AFTER acquiring the fleet-wide SSH lock (#95): a panel
                    # that recovered, a broker that dropped, or a shutdown that began
                    # while this auto-repair queued makes the work obsolete. Skip the
                    # connect/mutate entirely — no cooldown, no recovery timer.
                    self._skip_stale_auto_repair()
                    return
                try:
                    shell = await self._connect_for_repair()
                except _HostKeyChanged:
                    # A rotated host key with auto-re-pin OFF. Distinct from "unreachable":
                    # the password was NOT offered to the new-key host, and a recheck would
                    # just hit the same mismatch — so escalate for operator action and
                    # arm NO timer. _escalate already sets problem.
                    self._fire(EVENT_REPAIR_FAILED, {"reason": "host_key_changed"})
                    self._escalate(self._host_key_changed_guidance())
                    self._last_repair_mono = time.monotonic()
                    return  # needs operator action; a recheck would just hit the same mismatch
                except (OSError, asyncssh.Error, PanelOpError) as connect_err:
                    self._fire(EVENT_REPAIR_FAILED, {"reason": "unreachable"})
                    self._set_problem(
                        True,
                        _safe_failure_summary(
                            "panel unreachable during repair",
                            connect_err,
                        ),
                    )
                    # Record the cooldown so the recheck does not re-offer the root
                    # password to a flapping host every few minutes forever.
                    self._last_repair_mono = time.monotonic()
                    if self._shutting_down:
                        return  # entry torn down mid-repair: do not re-arm a timer
                    if self.availability is not None:
                        self._grace_cancel = async_call_later(
                            self.hass, _UNREACHABLE_RECHECK_SECONDS, self._grace_expired
                        )
                    return
                try:
                    retirement_result: bool | None = None
                    state = await panel_ops.inspect_panel(shell)
                    unit = await self._unit_contents()
                    # Re-validate ONE more time immediately before the FIRST remote mutation
                    # (#95 criterion 2 — "before automatic remote mutations"): the panel can
                    # recover, the broker can drop, or shutdown can begin DURING the slow
                    # connect/inspect awaits above. inspect_panel + _unit_contents are pure
                    # reads, but _async_stage_broker_ca below stages the CA file on the panel
                    # (a remote write) — so this gate must precede it. Skip cleanly — the
                    # finally still closes the shell, and nothing is staged / written / enabled.
                    if trigger == "auto" and not self._auto_repair_still_warranted():
                        self._skip_stale_auto_repair()
                        return
                    code_policy = await async_core_code_policy(self.hass, shell, self.panel)
                    async with panel_ops.release_transaction(
                        shell,
                        str(_payload_dir()),
                        panel=self.panel,
                        components=self._identity_components(),
                        code_policy=code_policy,
                    ):
                        if trigger == "auto" and not self._auto_repair_still_warranted():
                            self._skip_stale_auto_repair()
                            return
                        if not state.payload_present and code_policy == "frozen":
                            # A retained baseline freezes code; refuse before any write
                            # rather than invent state the baseline does not describe.
                            raise panel_ops.ReleaseCodeChangeRefused(
                                "baseline_retained_finalize_first"
                            )
                        env = await self._async_stage_broker_ca(shell)
                        # Bootstrap a code-less panel (never installed, or its /var code was
                        # lost): lay the agent payload down BEFORE enabling the unit, so the
                        # Repair button / auto-repair can install from scratch rather than
                        # enable a unit whose ExecStart points at code that isn't there. An
                        # already-installed panel (the common OTA-wiped-/etc case) keeps the
                        # light path — rewrite config + enable, no re-upload — and keeps its
                        # installed code and unit even when the loaded bundle is newer:
                        # upgrades go through the canaried update path only (#220).
                        if not state.payload_present:
                            await panel_ops.async_assert_no_mqtt_tls_downgrade(shell, env)
                            await panel_ops.deploy_payload(
                                shell, str(_payload_dir()), await self._payload_version()
                            )
                        await panel_ops.ensure_configs(shell, unit, env)
                        await panel_ops.enable_now(shell)
                        if trigger != "auto" and state.active and self._bridge_seems_stuck():
                            # enable --now does nothing to a bridge that runs (#391).
                            await panel_ops.restart_running(shell)
                        if voice_tarball is not None:
                            try:
                                await self._deploy_voice(shell, voice_tarball)
                            except (OSError, asyncssh.Error, PanelOpError):
                                _LOGGER.warning("%s: voice repair failed", self.panel)
                                ir.async_create_issue(
                                    self.hass,
                                    DOMAIN,
                                    self._voice_issue_id,
                                    is_fixable=False,
                                    severity=ir.IssueSeverity.WARNING,
                                    translation_key="voice_missing",
                                    translation_placeholders={"panel": self.panel},
                                    learn_more_url="https://github.com/joyfulhouse/brilliant-mqtt/blob/main/docs/ha-integration.md",
                                )
                            else:
                                ir.async_delete_issue(self.hass, DOMAIN, self._voice_issue_id)
                        # Companion components (watchdogs, hue-ca): re-lay units wiped by an
                        # OTA and converge watchdog code on the bundled release. Failures
                        # are logged and swallowed — they must not block the bridge repair.
                        await self._relay_selected_components(
                            shell, context="repair", version=await self._payload_version()
                        )
                        try:
                            retirement_result = await self._async_retire_legacy_ha_mirror_on_shell(
                                shell
                            )
                        except (OSError, asyncssh.Error, PanelOpError):
                            self.legacy_mirror_problem = (
                                "Legacy HA mirror retirement could not be verified"
                            )
                except (OSError, asyncssh.Error, PanelOpError) as repair_err:
                    # A checked step (mkdir/daemon-reload/systemctl) exited non-zero.
                    # The panel is half-broken; surface it loudly instead of letting
                    # the exception escape (silent + entry shows GREEN) or falling
                    # through to the success path (no recovery timer would ever fire).
                    self._fire(
                        EVENT_REPAIR_FAILED,
                        {"reason": "repair_step_failed"},
                    )
                    self._escalate(
                        _safe_failure_summary(
                            "panel repair step failed",
                            repair_err,
                        )
                    )
                    self._last_repair_mono = time.monotonic()  # gate any retry
                    return
                finally:
                    close_ok = await self._async_close_shell(shell)
                self._complete_ha_mirror_retirement_after_close(retirement_result, close_ok)
            self._last_repair_mono = time.monotonic()
            if self._shutting_down:
                return  # entry torn down mid-repair: do not re-arm a timer
            if self.problem_reason == _RETAINED_LEDGER_PROBLEM:
                return  # preserve the storage diagnosis; another restart cannot repair it
            self._arm_recovery("repair")
        finally:
            self._repairing = False

    async def _async_require_plugin_handback(self) -> None:
        from .plugin_lifecycle import PluginError, PluginJournal

        try:
            if not (await PluginJournal(self.hass, self.panel).load()).blocks_core:
                return
        except PluginError:
            pass
        raise PanelOpError("plugin_handback_required")

    @asynccontextmanager
    async def _async_canary_update(
        self, shell: PanelShell, version: str, *, pilot: UpdatePilot | None = None
    ) -> AsyncIterator[UUID]:
        from .fleet_manager import _get_recovery_provisioner
        from .panel_health import PanelHealthError
        from .panel_provisioner import PanelProvisioningError
        from .provisioning_journal import StoredFleetProfile, StoredPanelRequest

        await self._async_require_plugin_handback()
        key = shell.pinned_host_key()
        if key is None:
            raise PanelOpError("baseline_identity_missing")
        fingerprint = asyncssh.import_public_key(key).get_fingerprint("sha256")
        request = StoredPanelRequest(
            host=str(self.store.data[CONF_HOST]),
            ssh_username="root",
            root_password=str(self.store.data[CONF_ROOT_PASSWORD]),
            public_key=key,
            fingerprint=fingerprint,
            slug=self.panel,
            selected_components=self._identity_components(),
        )
        broker = self.fleet.broker
        profile = StoredFleetProfile(broker.kind, broker.host, broker.port, broker.tls_enabled)
        try:
            async with _get_recovery_provisioner(self.hass).async_managed_update(
                shell,
                request,
                profile,
                version,
                subentry_id=self.store.panel_id,
                validate=shell.verify_update if isinstance(shell, AuthorizedShell) else None,
                pilot=pilot,
            ) as transaction:
                yield transaction
        except (PanelProvisioningError, ProvisioningJournalError) as error:
            raise PanelOpError(error.code) from None
        except PanelHealthError:
            raise PanelOpError("health_failed") from None

    async def async_canary_operation(self, operation: str, name: str) -> None:
        """Bind an explicitly named rollback/finalization to this one panel owner."""
        from .canary_actions import async_run_canary

        try:
            transaction = UUID(name)
            await async_run_canary(self.hass, self.store, operation, transaction)
        except Exception as error:
            code = getattr(error, "code", "canary_operation_failed")
            if not isinstance(code, str) or re.fullmatch(r"[a-z_]{1,64}", code) is None:
                code = "canary_operation_failed"
            raise HomeAssistantError(f"{code}: see docs/canary-rollback.md") from None

    def _require_healthy_soak(self, version: str, deployment: str) -> None:
        # Both topics are republished at resync, so a healthy panel's last report can
        # be that old, as far as the entry knows the interval. A recent retained
        # delivery is useful after HA restart only alongside live process proof.
        resync = self.store.data.get(CONF_RESYNC_SECONDS) or _DEFAULT_RESYNC_SECONDS
        max_age = 60 + min(max(resync, _DEFAULT_RESYNC_SECONDS), _MAX_REPORT_RESYNC_SECONDS)
        if self._broker_available() is not True or self.availability != AVAILABILITY_ONLINE:
            raise _SoakRetained("baseline_offline")
        now = time.monotonic()
        if not (
            not self.problem
            and self._online_seen is not None
            and 0 <= now - self._online_seen <= max_age
            and self._meta_seen is not None
            and 0 <= now - self._meta_seen <= max_age
            and self.meta is not None
            and self.meta.get("agent_version") == version
            and self.meta.get("deployment_id") == deployment
            and "degraded" not in self.meta
        ):
            raise _SoakRetained("baseline_health_unconfirmed")

    async def _async_require_update_slot(self, intent: UpdateIntent | None = None) -> None:
        """Protect recovery evidence before replacing an intent or enrolling a release."""
        journal = ProvisioningJournal(self.hass)
        pin = self.store.data.get(DATA_SSH_HOST_KEY)
        try:
            if await journal.async_load() is not None:
                raise PanelOpError("provisioning_recovery_required")
            matches = [
                row
                for row in await journal.async_retained_records()
                if row.record.panel_request.public_key == pin
                or row.record.panel_request.slug == self.panel
            ]
            if len(matches) == 1 and matches[0].state == "soak":
                request = matches[0].record.panel_request
                if (
                    pin
                    and request.public_key == pin
                    and request.slug == self.panel
                    # A per-panel entry stores only the pinned key checked above.
                    and self.store.data.get(CONF_IDENTITY_FINGERPRINT, request.fingerprint)
                    == request.fingerprint
                ):
                    if intent is not None and intent.allow_rollover:
                        bind_soak(self, matches[0], intent)
                        if intent.data["stage"] != "queued" and intent.soak != matches[0]:
                            raise _SoakRetained("baseline_retained_finalize_first")
                        intent.soak = matches[0]
                        return
                    raise _SoakRetained("baseline_retained_finalize_first")
            if matches or (intent is not None and intent.soak is not None):
                raise PanelOpError("baseline_retained_finalize_first")
        except ProvisioningJournalError:
            raise PanelOpError("baseline_read_failed") from None

    async def _async_retry_layout(self, intent: UpdateIntent, shell: AuthorizedShell) -> RunResult:
        """Repeat only the first read-only layout command, never capture or admission."""
        attempt = int(intent.data["attempt"])
        pin = self.store.data.get(DATA_SSH_HOST_KEY)
        admission = panel_ops._RELEASE_ADMISSION.get()
        failed = RunResult(panel_ops.SNAPSHOT_TIMING_EXIT, "", "")
        if (
            attempt >= _CONNECT_RETRY_MAX_ATTEMPTS
            or not pin
            or shell.pinned_host_key() != pin
            or admission is None
            or not admission.active
            or admission.shell is not shell
            or admission.transaction != intent.data["audit"]
            or intent.probe is None
        ):
            return failed
        delay = _connect_retry_delay(attempt)
        remaining = intent.deadline - _connect_retry_clock()
        if remaining <= delay + panel_ops.SNAPSHOT_SAMPLING.deadline_seconds:
            return failed

        async def verify() -> None:
            await intent.verify_checkpoint()
            await intent.check_candidate(str(_payload_dir()))
            # Keep this update's bound rollover (and its health refusals) on retry.
            await self._async_require_update_slot(intent)
            if (
                not admission.active
                or shell.pinned_host_key() != pin
                or await panel_ops._read_release_identities(shell, probe=True) != intent.probe
                or _connect_retry_clock() >= intent.deadline
            ):
                raise PanelOpError("snapshot_probe_failed")

        async with asyncio.timeout(remaining):
            self.update_status.update(
                next_attempt=attempt + 1, retry_in_seconds=delay, error="snapshot_probe_failed"
            )
            try:
                await _connect_retry_sleep(delay)
            finally:
                self.update_status.pop("next_attempt", None)
                self.update_status.pop("retry_in_seconds", None)
            await verify()
            await intent.checkpoint("baseline", attempt=attempt + 1)
            self.update_status["attempt"] = attempt + 1
            if (
                intent.deadline - _connect_retry_clock()
                <= panel_ops.SNAPSHOT_SAMPLING.deadline_seconds
            ):
                raise PanelOpError("snapshot_probe_failed")
            result = await shell.run(panel_ops.SNAPSHOT_LAYOUT_COMMAND)
            if result.exit_status == 0 and not result.interrupted:
                await verify()
                self.update_status.pop("error", None)
                return result
            # Keep the fresh window's own verdict, e.g. exit 45 restart evidence.
            return result if result.exit_status != 0 else RunResult(-1, "", "", True)

    async def _async_retry_archive(
        self,
        intent: UpdateIntent,
        shell: AuthorizedShell,
        raw: PanelShell,
        error: Exception,
        archive: bytes,
    ) -> None:
        """Repeat only a failed staging upload, within the original update budget."""
        for _ in range(_ARCHIVE_MAX_RETRIES):
            failure = await self._async_resend_archive(intent, shell, raw, error, archive)
            if failure is None:
                self.update_status.pop("error", None)
                return
            error = failure
        raise error

    async def _async_resend_archive(
        self,
        intent: UpdateIntent,
        shell: AuthorizedShell,
        raw: PanelShell,
        error: Exception,
        archive: bytes,
    ) -> Exception | None:
        """Return only an upload failure. A failed reconnect or proof ends the retry."""
        intent.authorize()
        reason = _classify_transient_connect_failure(error)
        if isinstance(error, (asyncssh.SFTPConnectionLost, asyncssh.SFTPNoConnection)):
            reason = "connection_lost"
        attempt = int(intent.data["attempt"])
        pin = self.store.data.get(DATA_SSH_HOST_KEY)
        if (
            reason is None
            or isinstance(error, PanelWriterError)
            or not pin
            or raw.pinned_host_key() != pin
            or attempt >= _CONNECT_RETRY_MAX_ATTEMPTS
        ):
            raise error
        delay = _connect_retry_delay(attempt)
        remaining = intent.deadline - _connect_retry_clock()
        if remaining <= delay:
            raise error

        # Keep both locks and the same adapter (including its MutationFence).
        # A new adapter or the legacy re-pin path could rebase a stale writer.
        async with asyncio.timeout(remaining):
            self.update_status.update(
                next_attempt=attempt + 1, retry_in_seconds=delay, error=reason
            )
            try:
                await _connect_retry_sleep(delay)
            finally:
                self.update_status.pop("next_attempt", None)
                self.update_status.pop("retry_in_seconds", None)
            await intent.check_candidate(str(_payload_dir()))
            if _connect_retry_clock() >= intent.deadline:
                raise TimeoutError
            await intent.checkpoint("transfer", attempt=attempt + 1)
            if _connect_retry_clock() >= intent.deadline:
                raise TimeoutError
            await self._async_close_shell_or_raise(raw)
            await intent.check_candidate(str(_payload_dir()))
            if _connect_retry_clock() >= intent.deadline:
                raise TimeoutError
            self.update_status["attempt"] = attempt + 1
            await shell.reconnect_for_transfer(pin)
            if _connect_retry_clock() >= intent.deadline:
                raise TimeoutError
            return await shell.replay_archive(archive)

    async def async_update_agent(
        self,
        progress: Callable[[int], None] | None = None,
        *,
        release_override: Mapping[str, object] | None = None,
        requested_version: str | None = None,
        pilot: UpdatePilot | None = None,
    ) -> None:
        """Push the bundled agent payload, refresh configs, restart, verify via LWT.

        *progress*, when given, is called with a 0-100 percentage at each deploy stage
        so the update entity can render a real progress bar (the service path passes
        None).

        Takes the SAME _repairing mutex as async_repair (C1): a concurrent repair (or
        a second update) early-returns, and — critically — while this holds it the
        restart-induced `offline` LWT cannot arm a grace timer (facet b), so one panel
        never runs grace + recovery at once. The recovery timer is armed only on
        success and only when not shutting down (no await before the schedule so
        async_shutdown's cancel can't be raced), and any prior _recovery_cancel handle
        is cancelled first so an update inside a repair's recovery window can't orphan
        a timer that would outlive shutdown (facet a).

        Unlike async_repair (timers/button → swallow + escalate), this runs only from
        explicit update actions, so on failure it escalates AND re-raises as
        HomeAssistantError (I4) — otherwise HA reports the install "done" while the
        agent is broken.
        """
        if self._repairing:
            raise HomeAssistantError(
                translation_domain=DOMAIN, translation_key="already_in_progress"
            )
        if pilot is not None:
            key = self.store.data.get(DATA_SSH_HOST_KEY)
            fingerprint = pilot.fingerprint
            if (
                not isinstance(key, str)
                or fingerprint is None
                or pilot.outcome != "not_run"
                or release_override is not None
                or not pilot.is_current()
                or self._shutting_down
                or self.store.data.get(CONF_IDENTITY_FINGERPRINT, fingerprint) != fingerprint
            ):
                raise HomeAssistantError("Pilot requires the current pinned panel owner")
            try:
                HostIdentity(key, fingerprint)
            except PanelIdentityError:
                raise HomeAssistantError("Pilot fingerprint does not match the pin") from None
        self._repairing = True
        # Cancel any pending grace timer (as async_repair does) so an outage that armed
        # it can't fire a spurious needs_attention during this update's recovery window.
        self._cancel("_grace_cancel")

        def _p(pct: int) -> None:
            if progress is not None:
                progress(pct)

        try:
            self.update_status = {"stage": "queued", "attempt": 0}
            _p(10)
            owner = self.store
            components = self._identity_components()
            panel = self.panel
            pin = owner.data.get(DATA_SSH_HOST_KEY)
            host = owner.data[CONF_HOST]
            password = owner.data[CONF_ROOT_PASSWORD]
            override = (
                copy.deepcopy(dict(release_override)) if release_override is not None else None
            )

            def authorize() -> None:
                if pilot is not None:
                    assert fingerprint is not None
                    pilot.require(fingerprint)
                    if owner.data.get(CONF_IDENTITY_FINGERPRINT, fingerprint) != fingerprint:
                        raise PanelOpError("update_owner_changed")
                if (
                    self._shutting_down
                    or self.store is not owner
                    or self.panel != panel
                    or self._identity_components() != components
                    or owner.data.get(DATA_SSH_HOST_KEY) != pin
                    or owner.data.get(CONF_HOST) != host
                    or owner.data.get(CONF_ROOT_PASSWORD) != password
                ):
                    raise PanelOpError("update_owner_changed")
                if isinstance(owner, (LegacyPanelStore, FleetPanelStore)):
                    entry = self.hass.config_entries.async_get_entry(owner.entry.entry_id)
                    if entry is not owner.entry or (
                        isinstance(owner, FleetPanelStore)
                        and entry.subentries.get(owner.subentry_id) is not owner.subentry
                    ):
                        raise PanelOpError("update_owner_changed")

            candidate = await panel_ops.candidate_identities(str(_payload_dir()))
            version = candidate["bridge"].version
            if requested_version is not None and requested_version != version:
                raise PanelOpError("release_candidate_changed")
            audit = override.get("transaction") if override else None
            if override is not None and (
                not isinstance(audit, str) or re.fullmatch("[a-f0-9]{32}", audit) is None
            ):
                raise PanelOpError("release_override_invalid")
            intent = UpdateIntent(
                self.hass,
                self.management_id,
                panel,
                components,
                candidate,
                audit if isinstance(audit, str) else None,
                authorize,
            )
            intent.allow_rollover = (
                requested_version is not None and override is None and pilot is None
            )
            # The stack owns the fleet SSH lock from the successful connect onward; a
            # transient connect failure is retried before anything is mutated, with
            # progress held at the pre-connect stage while waiting.
            async with AsyncExitStack() as connected:
                try:
                    shell = await connected.enter_async_context(
                        self._async_locked_update_connect(intent, pilot=pilot)
                    )
                except _HostKeyChanged:
                    self.update_status["error"] = "host_key_changed"
                    # A rotated host key with auto-re-pin OFF: never offer the password to
                    # the new-key host. Service-call context → escalate AND raise so HA
                    # reports the install as failed (not a false success).
                    self._escalate(self._host_key_changed_guidance())
                    raise HomeAssistantError(
                        translation_domain=DOMAIN, translation_key="host_key_changed"
                    ) from None
                except _PanelConnectFailed as failed:
                    self.update_status.pop("next_attempt", None)
                    self.update_status.pop("retry_in_seconds", None)
                    self.update_status.setdefault("error", "deadline_exceeded")
                    if failed.shutdown:
                        self.update_status["error"] = "unloading"
                        # The entry is unloading/reloading — not a panel fault, so no
                        # Repair issue; the service call still reports the stop.
                        raise self._translated_failure(
                            "update_failed",
                            "agent update stopped before connecting because the "
                            "integration is unloading",
                        ) from None
                    summary = "agent update could not connect to the panel"
                    if failed.attempts > 1:
                        summary = f"{summary} after {failed.attempts} attempts"
                    summary = _safe_failure_summary(summary, failed.error)
                    summary += _errno_suffix(failed.error)
                    self._escalate(summary)
                    raise self._translated_failure("update_failed", summary) from None
                raw_shell = shell
                shell = AuthorizedShell(raw_shell, intent, str(_payload_dir()))
                try:
                    _p(25)
                    self.update_status["stage"] = "admission"
                    await intent.checkpoint("admission")
                    if intent.soak is None:
                        await panel_ops.check_rollback_slot(shell)
                    else:
                        await self._async_require_plugin_handback()
                        shell.rollover = await SoakRollover.prepare(
                            self, intent, shell, intent.soak, shell.verify_update
                        )
                    await intent.check_candidate(str(_payload_dir()))
                    retirement_result: bool | None = None
                    async with panel_ops.release_transaction(
                        shell,
                        str(_payload_dir()),
                        panel=self.panel,
                        components=self._identity_components(),
                        override=override,
                        transaction_id=intent.audit,
                        expected_candidate=intent.candidate,
                        probe=intent.probe,
                        before_audit=shell.before_audit,
                        allow_pre_ordinal_upgrade=True,
                    ) as admission:
                        await intent.check_candidate(str(_payload_dir()))
                        if admission.noop:
                            await intent.checkpoint("noop")
                            self.update_status["stage"] = "noop"
                            return
                        self.update_status["stage"] = "baseline"
                        await intent.checkpoint("baseline")
                        await intent.check_candidate(str(_payload_dir()))
                        shell.retry_layout = partial(self._async_retry_layout, intent, shell)
                        canary = (
                            self._async_canary_update(shell, version)
                            if pilot is None
                            else self._async_canary_update(shell, version, pilot=pilot)
                        )
                        async with canary as transaction:
                            self.update_status["stage"] = "transfer"
                            await intent.checkpoint("transfer", transaction=transaction.hex)
                            await intent.check_candidate(str(_payload_dir()))
                            unit = await self._unit_contents()
                            env = await self._async_stage_broker_ca(shell)
                            env += f"\nBRILLIANT_DEPLOYMENT_ID={transaction.hex}\n"
                            await panel_ops.async_assert_no_mqtt_tls_downgrade(shell, env)
                            _p(40)
                            shell.retry_archive = partial(
                                self._async_retry_archive, intent, shell, raw_shell
                            )

                            def report_bytes(sent: int, total: int) -> None:
                                self.update_status.update(bytes_sent=sent, bytes_total=total)
                                _p(40 + 39 * sent // max(1, total))

                            if isinstance(raw_shell, _ShellOperations):
                                raw_shell.track_upload(panel_ops._STAGING_TARBALL, report_bytes)
                            try:
                                await panel_ops.deploy_payload(shell, str(_payload_dir()), version)
                            finally:
                                if isinstance(raw_shell, _ShellOperations):
                                    raw_shell.track_upload(panel_ops._STAGING_TARBALL, None)
                                self.update_status.pop("bytes_sent", None)
                                self.update_status.pop("bytes_total", None)
                                shell.retry_archive = None
                            self.update_status["stage"] = "activation"
                            _p(80)
                            await panel_ops.ensure_configs(shell, unit, env)
                            # Apply admitted companion changes before restarting the bridge.
                            # Unchanged watchdogs keep their installed identity.
                            await self._relay_selected_components(
                                shell, context="update", version=version
                            )
                            _p(85)
                            _p(90)
                            await intent.check_candidate(str(_payload_dir()))
                            # An uninstalled panel has no enabled unit to inherit.
                            await panel_ops.enable(shell)
                            await panel_ops.restart(shell)
                            try:
                                retirement_result = (
                                    await self._async_retire_legacy_ha_mirror_on_shell(shell)
                                )
                            except (OSError, asyncssh.Error, PanelOpError):
                                self.legacy_mirror_problem = (
                                    "Legacy HA mirror retirement could not be verified"
                                )
                            self.update_status["stage"] = "health"
                            await intent.check_candidate(str(_payload_dir()))
                            _p(95)
                        await intent.checkpoint("complete")
                        self.update_status["stage"] = "complete"
                finally:
                    close_ok = await self._async_close_shell(raw_shell)
                self._complete_ha_mirror_retirement_after_close(retirement_result, close_ok)
            _p(100)
            self._fire(EVENT_AGENT_UPDATED, {"version": version})
            if self._shutting_down:
                return  # entry torn down mid-update: do not re-arm a timer
            if self.problem_reason == _RETAINED_LEDGER_PROBLEM:
                return  # healthy bridge meta, not a generic timeout, must clear this fault
            # _arm_recovery cancels any prior pending recovery handle itself, so a repair's
            # timer (if this update lands in its window) can't be orphaned.
            self._arm_recovery("update")
        except asyncio.CancelledError:
            self.update_status.pop("next_attempt", None)
            self.update_status.pop("retry_in_seconds", None)
            self.update_status["error"] = "cancelled"
            raise
        except (OSError, asyncssh.Error, PanelOpError, PanelIdentityError) as err:
            code = str(err).partition(":")[0] if isinstance(err, PanelOpError) else ""
            self.update_status["error"] = (
                code if code in _SAFE_PANEL_OP_DETAILS else "update_failed"
            )
            self._record_update_errno(err)
            context = "agent update failed during deployment"
            if isinstance(err, _SoakRetained):
                context = "agent update blocked by retained rollback"
            elif self.update_status.get("stage") == "admission":
                context = "agent update stopped during admission before baseline capture"
            summary = _safe_failure_summary(context, err) + _errno_suffix(err)
            if not self._shutting_down and not isinstance(err, _SoakRetained):
                self._escalate(summary)
            raise self._translated_failure("update_failed", summary) from None
        finally:
            if pilot is not None:
                self.update_status.update(pilot.report())
            self._repairing = False

    async def async_uninstall(self) -> None:
        """Remove the agent from the panel (explicit service — never on entry removal).

        Service-call context (like async_update_agent): on failure escalate AND
        re-raise as HomeAssistantError so the operator sees it, rather than letting a
        half-removed panel report success. Schedules no timer, so _shutting_down needs
        no special handling here.
        """
        async with self._ssh_lock:
            try:
                shell = await self._connect_for_repair()
            except _HostKeyChanged:
                # A rotated host key with auto-re-pin OFF: never offer the password to
                # the new-key host. Service-call context → escalate AND raise so HA
                # reports the uninstall as failed (not a false success).
                self._escalate(self._host_key_changed_guidance())
                raise HomeAssistantError(
                    translation_domain=DOMAIN, translation_key="host_key_changed"
                ) from None
            except (OSError, asyncssh.Error) as err:
                _log_connect_failure(self.panel, err)
                summary = _safe_failure_summary(
                    "agent uninstall could not connect to the panel",
                    err,
                )
                self._escalate(summary)
                raise self._translated_failure("uninstall_failed", summary) from None
            try:
                await self._async_require_plugin_handback()
                await panel_ops.uninstall(shell)
            except (OSError, asyncssh.Error, PanelOpError) as err:
                summary = _safe_failure_summary(
                    "agent uninstall failed during removal",
                    err,
                )
                self._escalate(summary)
                raise self._translated_failure("uninstall_failed", summary) from None
            finally:
                close_ok = await self._async_close_shell(shell)
            if not close_ok:
                summary = "agent uninstall completed but the SSH session close was unverified"
                self._escalate(summary)
                raise self._translated_failure("uninstall_failed", summary) from None
        persistent_notification.async_create(
            self.hass,
            f"Agent removed from panel `{self.panel}`. Delete the config entry to stop "
            "managing it; retained MQTT discovery topics are cleaned per "
            "docs/reference/deployment.md (Rollback).",
            title="Brilliant MQTT",
            notification_id=f"{EVENT_TYPE}_{self.panel}",
        )

    async def async_reboot(
        self,
        *,
        collect_diagnostics: bool = True,
        journal_lines: int = DEFAULT_REBOOT_JOURNAL_LINES,
    ) -> None:
        """Capture a secret-safe pre-reboot diagnostics summary, then reboot the panel.

        The panel's journald is volatile (/run tmpfs — only the current boot survives a
        reboot), so typed wedge-category counts and probe metrics MUST be collected over
        SSH BEFORE the reboot that would erase the evidence. Raw journal/stdout/stderr
        text is never persisted. Capture is best-effort — a capture/persist failure is
        logged but never blocks the reboot the operator asked for (the wedge must still
        clear). The reboot is issued LAST and its inevitable mid-command SSH disconnect
        is treated as success (``panel_ops.reboot``).

        Service-call/button context (like ``async_uninstall``): a connect failure raises
        HomeAssistantError so the caller — the operator's scheduled 4 AM automation — sees
        it. A connect failure does NOT escalate: a nightly reboot hitting a briefly-offline
        panel should not raise a persistent repair issue, and the availability state
        machine already owns real outages.
        """
        async with self._ssh_lock:
            try:
                shell = await self._connect_for_repair()
            except _HostKeyChanged:
                raise HomeAssistantError(
                    translation_domain=DOMAIN, translation_key="host_key_changed"
                ) from None
            except (OSError, asyncssh.Error) as err:
                _log_connect_failure(self.panel, err)
                summary = _safe_failure_summary(
                    "panel reboot could not connect to the panel",
                    err,
                )
                raise self._translated_failure("reboot_failed", summary) from None
            diagnostics_path: str | None = None
            try:
                if collect_diagnostics:
                    try:
                        bundle = await panel_ops.collect_diagnostics(shell, journal_lines)
                        diagnostics_path = await self._persist_diagnostics(bundle)
                    except (OSError, asyncssh.Error, PanelOpError):
                        # Best-effort: a diagnostics failure must never block the reboot
                        # (collect_diagnostics is itself per-probe tolerant, so this is
                        # almost always the executor file write, e.g. a full disk).
                        _LOGGER.warning(
                            "%s: pre-reboot diagnostics capture failed",
                            self.panel,
                        )
                # Reboot LAST: the connection drops as the panel goes down; panel_ops.reboot
                # treats that disconnect (or a timeout with no exit status) as success.
                try:
                    await panel_ops.reboot(shell)
                except (OSError, asyncssh.Error, PanelOpError) as err:
                    summary = _safe_failure_summary(
                        "panel reboot command failed",
                        err,
                    )
                    raise self._translated_failure("reboot_failed", summary) from None
            finally:
                await self._async_close_shell(shell)
        _LOGGER.info(
            "%s: reboot issued (diagnostics: %s)",
            self.panel,
            diagnostics_path or ("skipped" if not collect_diagnostics else "capture failed"),
        )

    async def _persist_diagnostics(self, bundle: str) -> str:
        """Write *bundle* under <config>/brilliant_mqtt/diagnostics/<panel>/, return its path.

        The blocking file write + retention prune run in the executor (never on the event
        loop). The panel slug is filesystem-safe (lowercase alnum + hyphens), so it is used
        directly as the per-panel subdirectory.
        """
        directory = self.hass.config.path(DOMAIN, DIAGNOSTICS_SUBDIR, self.panel)
        return await self.hass.async_add_executor_job(_write_diagnostics_bundle, directory, bundle)

    @asynccontextmanager
    async def _voice_ssh_session(self) -> AsyncIterator[PanelShell]:
        """One voice SSH op: fleet lock → connect → yield → always close.

        Maps failures to the SAME HomeAssistantError keys both voice methods used —
        connect host-key rotation → host_key_changed; connect or op (OSError/asyncssh/
        PanelOpError) → voice_failed — so callers just `async with` and run their ops.
        """
        async with self._ssh_lock:
            try:
                shell = await self._connect_for_repair()
            except _HostKeyChanged:
                raise HomeAssistantError(
                    translation_domain=DOMAIN, translation_key="host_key_changed"
                ) from None
            except (OSError, asyncssh.Error) as err:
                _log_connect_failure(self.panel, err)
                summary = _safe_failure_summary(
                    "voice satellite could not connect to the panel",
                    err,
                )
                raise self._translated_failure("voice_failed", summary) from None
            try:
                yield shell
            except (OSError, asyncssh.Error, PanelOpError) as err:
                summary = _safe_failure_summary(
                    "voice satellite operation failed on the panel",
                    err,
                )
                raise self._translated_failure("voice_failed", summary) from None
            finally:
                if not await self._async_close_shell(shell):
                    raise self._translated_failure(
                        "voice_failed",
                        "voice satellite SSH session close was unverified",
                    ) from None

    def _set_component_flag(self, component_id: str, enabled: bool) -> None:
        """Synchronously persist a component's selected state into entry data."""
        components = dict(self.store.data.get(CONF_COMPONENTS, {}))
        components[component_id] = enabled
        self.store.update_data({**self.store.data, CONF_COMPONENTS: components})

    async def _async_install_bridge(self, shell: PanelShell) -> None:
        """Install the bridge using the broker's non-exporting render seam."""
        async with panel_ops.release_transaction(
            shell,
            str(_payload_dir()),
            panel=self.panel,
            components=self._identity_components(),
            code_policy=await async_core_code_policy(self.hass, shell, self.panel),
        ) as admission:
            if admission.noop:
                return
            unit = await self._unit_contents()
            env = await self._async_stage_broker_ca(shell)
            await panel_ops.async_assert_no_mqtt_tls_downgrade(shell, env)
            await panel_ops.deploy_payload(
                shell, str(_payload_dir()), await self._payload_version()
            )
            await panel_ops.ensure_configs(shell, unit, env)
            await panel_ops.enable_now(shell)

    def _component_install_data(self, component_id: str) -> Mapping[str, Any]:
        """Expose only the fields one optional component deliberately consumes."""
        data: dict[str, Any] = {CONF_PANEL: self.panel}
        if component_id == COMPONENT_VOICE:
            data[CONF_VOICE_WAKE_WORD] = self._panel_override(
                CONF_VOICE_WAKE_WORD, DEFAULT_VOICE_WAKE_WORD
            )
            data[CONF_VOICE_HA_HOST] = self._panel_override(CONF_VOICE_HA_HOST, "")
        elif component_id == COMPONENT_HUE_CA:
            ca_pem = self._stored_hue_ca_cert()
            if not ca_pem:
                raise HomeAssistantError(
                    translation_domain=DOMAIN,
                    translation_key="hue_ca_cert_missing",
                    translation_placeholders={"panel": self.panel},
                )
            data[CONF_HUE_CA_CERT] = ca_pem
        return data

    async def _async_component_mutation(
        self, component_id: str, *, enabled: bool, authorized: Callable[[], bool] | None
    ) -> None:
        """Settle remote command, close, flag, and repair state as one unit."""
        from .components import REGISTRY  # lazy: components imports manager

        component = REGISTRY[component_id]
        remote_succeeded = False
        close_ok = False
        failure: BaseException | None = None

        # The fleet-wide SSH lock is also held by the fleet and panel flows that edit
        # the Hue CA, so the prior state, the install inputs, the remote operation and
        # the persisted selection below form one serialized unit.
        async with self._ssh_lock:
            if authorized is not None and (self._shutting_down or not authorized()):
                raise ComponentSelectionChanged
            stored_components = self.store.data.get(CONF_COMPONENTS, {})
            stored_enabled = stored_components.get(component_id)
            previous_enabled = stored_enabled if isinstance(stored_enabled, bool) else not enabled
            # Resolved before any panel contact; a missing Hue CA raises the
            # translated hue_ca_cert_missing error with nothing changed.
            install_data = self._component_install_data(component_id) if enabled else {}
            shell: PanelShell | None = None
            try:
                shell = await self._connect_for_repair()
                try:
                    if (
                        not enabled
                        and component_id in (COMPONENT_WIFI_WATCHDOG, COMPONENT_BUS_WATCHDOG)
                        and await async_core_code_policy(self.hass, shell, self.panel) == "frozen"
                    ):
                        raise panel_ops.ReleaseCodeChangeRefused("baseline_retained_finalize_first")
                    if authorized is not None and (self._shutting_down or not authorized()):
                        raise ComponentSelectionChanged
                    if enabled and component_id == COMPONENT_BRIDGE:
                        await self._async_install_bridge(shell)
                    elif enabled:
                        await component.install(self.hass, shell, install_data)
                    else:
                        await component.remove(shell)
                    remote_succeeded = True
                except asyncio.CancelledError as error:
                    failure = error
                except Exception as error:
                    failure = error
            except asyncio.CancelledError as error:
                failure = error
            except Exception as error:
                failure = error
            finally:
                if shell is not None:
                    try:
                        close_ok = await self._async_close_shell(shell)
                    except asyncio.CancelledError as error:
                        failure = failure or error

            if close_ok and isinstance(
                failure, (ComponentSelectionChanged, panel_ops.ReleaseCodeChangeRefused)
            ):
                # Admission refused the change before mutation. Leave any existing
                # repair and the exact selection untouched.
                raise failure

            # A proven remote success is the strongest available desired-state
            # evidence even if SSH close is ambiguous. If the remote operation did
            # not succeed, retain the actual pre-operation flag. This avoids
            # fabricating the inverse state for idempotent install/remove retries.
            persisted = False
            try:
                self._set_component_flag(
                    component_id,
                    enabled if remote_succeeded else previous_enabled,
                )
                persisted = True
                self._notify()
            except Exception as error:
                failure = failure or error

            if remote_succeeded and close_ok and persisted:
                self._clear_component_state_issue(component_id)
                return
            self._create_component_state_issue(component_id, enabled=enabled)

        if isinstance(failure, asyncio.CancelledError):
            raise asyncio.CancelledError from None
        if isinstance(failure, _HostKeyChanged):
            raise _HostKeyChanged from None
        action = "install" if enabled else "remove"
        raise PanelOpError(
            _safe_failure_summary(
                f"component_{action}_failed",
                failure,
            )
        ) from None

    async def _async_settle_component_mutation(
        self,
        component_id: str,
        *,
        enabled: bool,
        authorized: Callable[[], bool] | None = None,
    ) -> None:
        """Drain one mutation through caller cancellation, then re-raise it."""

        async def settle() -> BaseException | None:
            try:
                await self._async_component_mutation(
                    component_id, enabled=enabled, authorized=authorized
                )
            except BaseException as error:
                # A shield abandoned by caller cancellation logs a later child
                # exception before the caller can retrieve it. Return the outcome
                # as data so every shielded future settles successfully, then
                # restore the exception contract below.
                return error
            return None

        task = asyncio.create_task(
            settle(),
            name=f"{self.panel}-{component_id}-component-mutation",
        )
        owner = asyncio.current_task()
        observed_cancellations = owner.cancelling() if owner is not None else 0
        cancellation: asyncio.CancelledError | None = None
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError as error:
                current_cancellations = owner.cancelling() if owner is not None else 0
                if current_cancellations > observed_cancellations:
                    cancellation = error
                    observed_cancellations = current_cancellations
                if task.done():
                    break
            except BaseException:
                # Inspect the completed task below. In particular, a child failure
                # that races with caller cancellation must not replace the caller's
                # cancellation while we drain the physical operation.
                break

        try:
            failure = task.result()
        except BaseException as error:
            # Defensive: ``settle`` captures every child outcome, but preserve
            # cancellation/error semantics if task machinery itself ever fails.
            failure = error
        if cancellation is not None:
            if failure is not None and not isinstance(failure, asyncio.CancelledError):
                _LOGGER.warning(
                    "%s: component mutation failed while caller cancellation settled",
                    self.panel,
                )
            raise cancellation from None
        if failure is not None:
            raise failure

    async def async_install_component(
        self, component_id: str, *, authorized: Callable[[], bool] | None = None
    ) -> None:
        """SSH-install a component, then record it as selected.

        ``components.py`` imports ``manager`` at module top level, so REGISTRY is
        imported lazily inside this method to avoid a circular import.
        """
        from .components import REGISTRY  # lazy: components imports manager

        component = REGISTRY[component_id]
        if component.deprecated:
            raise PanelOpError("component_deprecated") from None
        await self._async_settle_component_mutation(
            component_id, enabled=True, authorized=authorized
        )

    async def async_remove_component(
        self, component_id: str, *, authorized: Callable[[], bool] | None = None
    ) -> None:
        """SSH-remove a component, then clear its selection.

        ``components.py`` imports ``manager`` at module top level, so REGISTRY is
        imported lazily inside this method to avoid a circular import.
        """
        from .components import REGISTRY  # lazy: components imports manager

        component = REGISTRY[component_id]
        if component.deprecated:
            if not await self.async_retire_legacy_ha_mirror(force_history_audit=True):
                raise PanelOpError("legacy_ha_mirror_retirement_unverified") from None
            self._notify()
            return
        await self._async_settle_component_mutation(
            component_id, enabled=False, authorized=authorized
        )

    async def async_set_voice_enabled(self, enabled: bool) -> None:
        """Enable (deploy+start) or disable (uninstall) the voice satellite on the panel.

        Delegates the SSH operation to the generic component methods (which update
        ``CONF_COMPONENTS`` and fire a notify), then clears the
        ``voice_missing_<entry_id>`` repair issue on success.

        Errors from the SSH layer or the voice-payload fetch are mapped to the same
        ``HomeAssistantError`` keys the voice switch has always expected, so the switch
        still surfaces failures correctly.
        """
        try:
            if enabled:
                await self.async_install_component(COMPONENT_VOICE)
            else:
                await self.async_remove_component(COMPONENT_VOICE)
        except _HostKeyChanged:
            raise HomeAssistantError(
                translation_domain=DOMAIN, translation_key="host_key_changed"
            ) from None
        except (VoicePayloadError, OSError, asyncssh.Error, PanelOpError) as err:
            summary = _safe_failure_summary(
                "voice satellite component mutation failed",
                err,
            )
            raise self._translated_failure("voice_failed", summary) from None
        # Clear any stale "voice enabled but not running" issue: after a disable there is
        # nothing to run, and after a successful enable the satellite IS running — either
        # way the issue must not linger.
        ir.async_delete_issue(self.hass, DOMAIN, self._voice_issue_id)

    async def async_set_voice_wake_word(self, wake_word: str) -> None:
        """Push the wake word + restart the satellite if enabled, THEN persist it.

        Persisting only AFTER a successful push keeps the select and the running panel in
        agreement: a failed push raises before the entry is updated, so the select still
        shows the OLD word the panel is actually using. When voice is disabled there is no
        panel to push to, so just persist.
        """
        if self.store.data.get(CONF_COMPONENTS, {}).get(COMPONENT_VOICE, False):
            async with self._voice_ssh_session() as shell:
                await panel_ops.ensure_voice_config(shell, self._voice_env(wake_word=wake_word))
                await panel_ops.restart_voice(shell)
        if isinstance(self.store, LegacyPanelStore):
            try:
                self.store.update_data({**self.store.data, CONF_VOICE_WAKE_WORD: wake_word})
            except OSError:
                raise self._translated_failure(
                    "voice_failed",
                    "voice satellite settings could not be saved",
                ) from None
        else:
            try:
                self.store.update_options({**self.store.options, CONF_VOICE_WAKE_WORD: wake_word})
            except OSError:
                raise self._translated_failure(
                    "voice_failed",
                    "voice satellite settings could not be saved",
                ) from None
        self._notify()

    def _arm_recovery(self, origin: _RecoveryOrigin) -> None:
        """Start the post-restart window that decides repair_succeeded vs escalation."""
        # Cancel any prior pending recovery handle FIRST, so re-arming from either
        # direction (a repair inside an update's window, or an update inside a repair's)
        # can never orphan the earlier TimerHandle — an orphan survives async_shutdown
        # and fires _recovery_timeout on a torn-down entry.
        self._cancel("_recovery_cancel")
        self._recovery_deferred = False  # a fresh window supersedes any suspended verdict
        self._recovery_generation += 1
        self._recovery_activity = False
        self._recovery_window = _RECOVERY_SECONDS
        self._recovery_origin = origin
        self._recovery_cancel = async_call_later(
            self.hass, _RECOVERY_SECONDS, self._recovery_timeout
        )

    def _defer_recovery_verdict(self) -> None:
        self._cancel("_grace_cancel")
        self._recovery_deferred = True
        _LOGGER.info(
            "%s: recovery window elapsed but HA's MQTT broker is unavailable; "
            "deferring the recovery verdict until the broker reconnects",
            self.panel,
        )

    async def _recovery_timeout(self, _now: datetime) -> None:
        my_generation = self._recovery_generation
        self._recovery_cancel = None
        if self._shutting_down:
            return
        if self.problem_reason == _RETAINED_LEDGER_PROBLEM:
            return
        if self.availability == AVAILABILITY_ONLINE:
            return
        if self._broker_unavailable():
            # HA cannot observe the bridge's availability LWT while its own broker link
            # is down, so "did not come back" is unknowable and an escalation would be
            # misleading (#95). SUSPEND the verdict (do not fall to grace): remember this
            # verdict so async_broker_reconnected re-arms a fresh RECOVERY window with
            # the same origin — an 'online' LWT still fires repair_succeeded, a
            # still-offline panel still gets the correct 'did not come back'
            # repair_failed. Skips the journal SSH.
            self._defer_recovery_verdict()
            return
        if self._recovery_activity and self._recovery_window == _RECOVERY_SECONDS:
            # The bridge is visibly trying (LWT/meta traffic) but not online yet —
            # typically a slow weak-Wi-Fi reconnect. Wait once more, then judge.
            self._recovery_window += _RECOVERY_EXTENSION_SECONDS
            _LOGGER.info(
                "%s: bridge not back after %.0f s but the broker saw activity; waiting %.0f s more",
                self.panel,
                _RECOVERY_SECONDS,
                _RECOVERY_EXTENSION_SECONDS,
            )
            self._recovery_cancel = async_call_later(
                self.hass, _RECOVERY_EXTENSION_SECONDS, self._recovery_timeout
            )
            return
        # Snapshot the window/origin THIS timeout is judging BEFORE the awaits below.
        # A repair/update landing during the SSH block calls _arm_recovery, mutating
        # self._recovery_window/_recovery_origin; building the reason from the live
        # attributes afterwards would misattribute this expiry to the new arm's origin.
        window = self._recovery_window
        origin = self._recovery_origin
        journal = ""
        try:
            async with self._ssh_lock:
                if (
                    self._shutting_down
                    or self.problem_reason == _RETAINED_LEDGER_PROBLEM
                    or self.availability == AVAILABILITY_ONLINE
                    or my_generation != self._recovery_generation
                ):
                    return
                if self._broker_unavailable():
                    self._defer_recovery_verdict()
                    return
                shell = self._shell()
                await shell.connect()
                try:
                    journal = await panel_ops.collect_journal(shell, 50)
                finally:
                    await shell.close()
        except (OSError, asyncssh.Error, PanelOpError):
            _LOGGER.warning("%s: could not collect journal after failed repair", self.panel)
        # MQTT callbacks continue while the SSH/journal awaits above. Re-check
        # the authoritative state so a healthy online marker or a specific
        # retained-ledger diagnosis that arrived in-flight is never overwritten
        # by this now-stale generic timeout.
        if (
            self._shutting_down
            or self.problem_reason == _RETAINED_LEDGER_PROBLEM
            or self.availability == AVAILABILITY_ONLINE
        ):
            return
        # A fresh recovery window armed during the await (an update/repair landed):
        # defer to it rather than escalating this now-superseded window's expiry.
        # Gate on the monotonic generation, NOT on _recovery_cancel: a fresh
        # _recovery_timeout nulls that handle at its own entry before taking the ssh
        # lock, so a nulled handle no longer proves this window is still current.
        if my_generation != self._recovery_generation:
            return
        if self._broker_unavailable():
            self._defer_recovery_verdict()
            return
        self._cancel("_grace_cancel")
        self._fire(EVENT_REPAIR_FAILED, {"reason": "still_offline"})
        reason = f"bridge did not come back within {window:.0f} s after the {origin}"
        if _BUS_LIB_DRIFT_SIGNATURE.search(journal):
            # Only the journal can tell a slow reconnect from a broken agent; the
            # raw journal text itself stays on this side (never exported). Name the
            # real origin — a repair-origin drift must not falsely blame firmware.
            reason += (
                "; the panel journal shows a bus-lib import/attribute failure "
                f"(probable API drift after the {origin}; the agent needs a code fix)"
            )
        self._escalate(reason)

    async def _on_meta(self, msg: ReceiveMessage) -> None:
        if self._shutting_down:
            return  # defense-in-depth: don't spawn a staged-copy task on a dead entry
        self._recovery_activity = True
        self._meta_seen = None
        try:
            meta = json.loads(decode_mqtt_payload(msg.payload))
        except (TypeError, ValueError):
            _LOGGER.warning("%s: discarded invalid bridge meta payload", self.panel)
            return
        if not isinstance(meta, dict):
            _LOGGER.warning("%s: discarded invalid bridge meta payload", self.panel)
            return
        self._meta_seen = time.monotonic()
        self.meta = meta
        if meta.get("degraded") == _RETAINED_LEDGER_DEGRADED:
            # The agent republishes this retained marker on each failed session.
            # Escalate only on the transition so reconnect loops cannot spam HA.
            self._cancel("_grace_cancel")
            self._cancel("_recovery_cancel")
            if self.problem_reason == _RETAINED_LEDGER_PROBLEM:
                self._notify()
            else:
                self._escalate(_RETAINED_LEDGER_PROBLEM)
            return

        clear_retained_ledger_problem = self.problem_reason == _RETAINED_LEDGER_PROBLEM
        firmware = meta.get("panel_firmware")
        previous = self._last_firmware
        if firmware and firmware != previous:
            self._last_firmware = firmware
            if isinstance(self.store, LegacyPanelStore):
                self.store.update_data({**self.store.data, DATA_LAST_FIRMWARE: firmware})
            if previous is not None:
                self._fire(
                    EVENT_PANEL_UPDATED,
                    {"old_firmware": previous, "new_firmware": firmware},
                )
                self.store.async_create_background_task(
                    self.hass,
                    self._refresh_staged_copies(),
                    name=f"{self.panel}-staged",
                )
        if clear_retained_ledger_problem:
            self._set_problem(False, None)
            self._arm_offline_grace()
        else:
            self._notify()

    async def _refresh_staged_copies(self) -> None:
        """Post-OTA hygiene when the bridge survived: re-write /etc + staged copies."""
        try:
            async with self._ssh_lock:
                shell = self._shell()
                await shell.connect()
                try:
                    retirement_result: bool | None = None
                    async with panel_ops.release_transaction(
                        shell,
                        str(_payload_dir()),
                        panel=self.panel,
                        components=self._identity_components(),
                        code_policy=await async_core_code_policy(self.hass, shell, self.panel),
                    ) as admission:
                        if (
                            admission.incumbent["bridge"] is not None
                            and admission.changes["bridge"]
                        ):
                            raise PanelOpError(
                                "release_payload_required: run an admitted redeploy "
                                "before config refresh"
                            )
                        unit = await self._unit_contents()
                        env = await self._async_stage_broker_ca(shell)
                        await panel_ops.ensure_configs(shell, unit, env)
                        # Companion components: re-lay units the OTA wiped (code in /var
                        # survives) while keeping installed watchdog code.
                        await self._relay_selected_components(
                            shell, context="refresh", version=await self._payload_version()
                        )
                        try:
                            retirement_result = await self._async_retire_legacy_ha_mirror_on_shell(
                                shell
                            )
                        except (OSError, asyncssh.Error, PanelOpError):
                            self.legacy_mirror_problem = (
                                "Legacy HA mirror retirement could not be verified"
                            )
                finally:
                    close_ok = await self._async_close_shell(shell)
                self._complete_ha_mirror_retirement_after_close(retirement_result, close_ok)
        except (OSError, asyncssh.Error, PanelOpError) as error:
            if isinstance(error, panel_ops.ReleaseIdentityBlocked):
                self._escalate(str(error))
            _LOGGER.warning("%s: staged-copy refresh failed; will retry next reconcile", self.panel)
