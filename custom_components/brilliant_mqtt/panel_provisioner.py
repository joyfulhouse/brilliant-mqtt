"""Thin orchestration boundary for one durable staged panel installation."""

from __future__ import annotations

import asyncio
import logging
import math
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Protocol
from uuid import RFC_4122, UUID, uuid4

from homeassistant.const import CONF_NAME
from homeassistant.core import HomeAssistant

from . import panel_ops as _panel_ops
from .broker import BrokerProfile
from .broker_host import format_broker_endpoint
from .broker_validation import BrokerValidationResult
from .const import (
    COMPONENT_BRIDGE,
    COMPONENT_BUS_WATCHDOG,
    COMPONENT_WIFI_WATCHDOG,
    CONF_ALLOW_AARCH64,
    CONF_COMPONENTS,
    CONF_FEATURE_OVERRIDES,
    CONF_HOST,
    CONF_HOT_POLL_SECONDS,
    CONF_IDENTITY_FINGERPRINT,
    CONF_MANAGEMENT_ID,
    CONF_MESH_PRIORITY,
    CONF_PANEL,
    CONF_PROVISIONING_TRANSACTION_ID,
    CONF_RESYNC_SECONDS,
    CONF_ROOT_PASSWORD,
    CONF_SSH_HOST_KEY,
    CONF_SSH_USERNAME,
    MESH_PANEL,
    PANEL_RELEASES_DIR,
)
from .entry_data import FleetConfig
from .errors import OperationError, OperationStage
from .incumbent_health import UpdatePilot, async_rehearse
from .panel_health import PanelHealthError, PanelHealthEvidence
from .panel_inspection import (
    I350_BUS_CHECK,
    PANEL_TOOLCHAIN_CAPABILITIES,
    PanelCompatibilityError,
    PanelFacts,
)
from .panel_ops import (
    MAX_MQTT_CA_BYTES,
    MAX_SNAPSHOT_FILE_BYTES,
    FileSnapshot,
    PanelLayout,
    PanelOpError,
    PanelSnapshot,
    ReleaseAdmission,
    ReleaseIdentityBlocked,
    ServiceSnapshot,
    SnapshotProbeDetail,
    SnapshotProbeUnsettled,
    UnsettledService,
    check_rollback_slot,
)
from .panel_ops import (
    StagedRelease as StagedRelease,
)
from .provisioning_journal import (
    PROVISIONING_ERROR_CODES,
    ActiveExpectation,
    ProvisioningJournalError,
    ProvisioningOperation,
    ProvisioningPhase,
    ProvisioningRecord,
    RetainedRollback,
    StoredFileSnapshot,
    StoredFleetProfile,
    StoredJournalError,
    StoredPanelLayout,
    StoredPanelRequest,
    StoredPanelSnapshot,
    StoredServiceSnapshot,
    _redact_text,
    ownerless_journal_recovery_allowed,
)
from .provisioning_journal import (
    normalized_panel_host as normalized_panel_host,
)
from .shell import (
    AsyncsshShell,
    HostIdentity,
    PanelProcess,
    PanelShell,
    RunResult,
    recovery_connect_failure_code,
)
from .soak_rollover import SoakRollover
from .update_intent import AuthorizedShell

_LOGGER = logging.getLogger(__name__)
_PROOF_REASON_LIMIT = 180
_BASELINE_KIND = re.compile(r"baseline_[a-z0-9_]+")


def _proof_reason(text: str) -> str:
    cleaned = "".join(char if char.isprintable() else " " for char in text)
    cleaned = " ".join(cleaned.split())
    return cleaned[:_PROOF_REASON_LIMIT] or "unactivated baseline not proven"


def _proof_secrets(record: ProvisioningRecord) -> tuple[str, ...]:
    request = record.panel_request
    return tuple(
        item
        for item in (
            request.root_password,
            request.host,
            request.public_key,
            request.fingerprint,
            record.fleet_profile.host,
        )
        if item
    )


def _snapshot_differences(
    observed: StoredPanelSnapshot,
    expected: StoredPanelSnapshot,
) -> tuple[str, ...]:
    """Name differing sections without copying file bytes or credentials."""
    names: list[str] = []
    if observed.layout != expected.layout:
        names.append("layout")
    if observed.active_release_target != expected.active_release_target:
        names.append("active_release_target")
    if observed.selected_components != expected.selected_components:
        names.append("selected_components")
    for field_name in ("environment_file", "version_file"):
        left = getattr(observed, field_name)
        right = getattr(expected, field_name)
        if left.content != right.content:
            names.append(f"{field_name}.content")
        if left.mode != right.mode:
            names.append(f"{field_name}.mode")
    for field_name in ("bridge_service", "wifi_watchdog_service", "bus_watchdog_service"):
        left = getattr(observed, field_name)
        right = getattr(expected, field_name)
        if left.unit_file.content != right.unit_file.content:
            names.append(f"{field_name}.unit")
        if left.unit_file.mode != right.unit_file.mode:
            names.append(f"{field_name}.mode")
        if left.enabled != right.enabled or left.active != right.active:
            names.append(f"{field_name}.state")
    if not names:
        names.append("unknown")
    return tuple(names)


def _probe_failure_reason(error: PanelOpError, secrets: tuple[str, ...]) -> str:
    code = str(error).split(":", 1)[0]
    stderr = _redact_text(error.stderr, secrets)
    matched = _BASELINE_KIND.search(stderr)
    kind = matched.group(0) if matched is not None else ""
    if code == "baseline_verify_failed":
        text = "verify_baseline failed" + (f": {kind}" if kind and kind != code else "")
    elif code == "baseline_check_restored_failed":
        text = "check_restored failed: " + (kind or code)
    elif code == "baseline_candidate_present":
        text = "candidate release directory present"
    elif code == "snapshot_probe_failed":
        # #214: name the refusing branch (exit 41/45/46, a traceback, a transport
        # failure, or an unsettled unit) instead of the bare code. Still a refusal.
        if isinstance(error, SnapshotProbeUnsettled):
            service = error.service
            detail = f"{service.component} {service.active_state}/{service.sub_state}"
        elif error.exit_status is None:
            detail = "no exit status"
            if error.transport_error is not None:
                detail += f" ({error.transport_error})"
        else:
            detail = f"exit {error.exit_status}"
            if stderr.strip():
                detail += f": {_proof_reason(stderr)}"
        text = f"panel proof failed: {code}: {detail}"
    elif code == "baseline_read_failed":
        status = "unknown" if error.exit_status is None else str(error.exit_status)
        detail = _proof_reason(stderr) if stderr.strip() else "no stderr"
        text = f"panel command failed: exit {status}: {detail}"
    else:
        text = f"panel proof failed: {code}"
    return _proof_reason(_redact_text(text, secrets))


type JsonScalar = None | bool | int | float | str
type JsonValue = JsonScalar | list["JsonValue"] | Mapping[str, "JsonValue"]
type ProgressReporter = Callable[["ProvisioningProgress"], Awaitable[None]]
type PanelPreflightLauncher = Callable[[str], Awaitable[PanelProcess]]

_CORE_COMPONENTS = (
    COMPONENT_BRIDGE,
    COMPONENT_WIFI_WATCHDOG,
    COMPONENT_BUS_WATCHDOG,
)
_PANEL_SLUG = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_VERSION = re.compile(r"^[0-9A-Za-z][0-9A-Za-z._+-]{0,127}$")
# Snapshot-stage panel-op codes surfaced as-is because each tells the operator
# what to do; any other snapshot-stage failure stays the generic snapshot_failed.
_ACTIONABLE_SNAPSHOT_CODES = frozenset(
    {"snapshot_probe_failed", "service_crash_looping", "baseline_capture_interrupted"}
)
_MAX_JSON_DEPTH = 64
_MAX_JSON_NODES = 4096
_PROGRESS_TIMEOUT_SECONDS = 5.0
RECOVERY_TIMEOUT_SECONDS = 300.0
INSTALL_LOCK_TIMEOUT_SECONDS = 30.0
_BROKER_PREFLIGHT_DISCARD_CODES = frozenset(
    {
        "broker_connect_failed",
        "broker_timeout",
        "broker_unavailable",
        "broker_connection_rejected",
    }
)
_BROKER_REACHABILITY_CAUSES = frozenset({"ok", "dns", "connection_refused", "timeout", "connect"})


@dataclass(frozen=True, slots=True, repr=False)
class ProvisioningFailureDetail:
    """Detached allowlisted MQTT failure metadata for actionable onboarding UI."""

    stage: OperationStage
    code: str
    retryable: bool
    summary_key: str
    documentation_slug: str
    redacted_detail: str
    cleanup_stage: OperationStage | None = None
    cleanup_code: str | None = None
    broker_endpoint: str = ""
    connect_cause: str = ""

    def __post_init__(self) -> None:
        valid = False
        try:
            canonical = OperationError.for_code(self.stage, self.code)
            valid = (
                self.retryable == canonical.retryable
                and self.summary_key == canonical.summary_key
                and self.documentation_slug == canonical.documentation_slug
                and self.redacted_detail == canonical.redacted_detail
            )
            if self.cleanup_stage is None or self.cleanup_code is None:
                valid = valid and self.cleanup_stage is None and self.cleanup_code is None
            else:
                OperationError.for_code(self.cleanup_stage, self.cleanup_code)
            OperationError.for_code(self.stage, self.code).with_connect_context(
                broker_endpoint=self.broker_endpoint,
                connect_cause=self.connect_cause,
            )
        except (TypeError, ValueError):
            valid = False
        if not valid:
            raise ValueError("invalid_provisioning_failure_detail")

    @classmethod
    def from_operation_error(cls, error: OperationError) -> ProvisioningFailureDetail:
        """Copy safe metadata without retaining an exception or its traceback."""
        if not isinstance(error, OperationError):
            raise TypeError("error must be an OperationError")
        cleanup = error.cleanup_error
        return cls(
            stage=error.stage,
            code=error.code,
            retryable=error.retryable,
            summary_key=error.summary_key,
            documentation_slug=error.documentation_slug,
            redacted_detail=error.redacted_detail,
            cleanup_stage=cleanup.stage if cleanup is not None else None,
            cleanup_code=cleanup.code if cleanup is not None else None,
            broker_endpoint=error.broker_endpoint,
            connect_cause=error.connect_cause,
        )

    def redacted_dict(self) -> dict[str, object]:
        """Return the complete stable UI/diagnostic representation."""
        return {
            "stage": self.stage.value,
            "code": self.code,
            "retryable": self.retryable,
            "summary_key": self.summary_key,
            "documentation_slug": self.documentation_slug,
            "redacted_detail": self.redacted_detail,
            "broker_endpoint": self.broker_endpoint,
            "connect_cause": self.connect_cause,
            "cleanup_error": (
                None
                if self.cleanup_stage is None
                else {
                    "stage": self.cleanup_stage.value,
                    "code": self.cleanup_code,
                }
            ),
        }

    def __repr__(self) -> str:
        return (
            "ProvisioningFailureDetail("
            f"stage={self.stage.value!r}, "
            f"code={self.code!r}, "
            f"retryable={self.retryable!r}, "
            f"cleanup_code={self.cleanup_code!r})"
        )


class PanelProvisioningError(RuntimeError):
    """One allowlisted orchestration failure without raw dependency context."""

    __slots__ = (
        "capability",
        "cleanup_code",
        "code",
        "detail",
        "probe_detail",
        "release_override",
        "service_state",
        "storage_reason",
    )

    def __init__(
        self,
        code: str,
        *,
        detail: ProvisioningFailureDetail | None = None,
        cleanup_code: str | None = None,
        capability: str | None = None,
        release_override: Mapping[str, object] | None = None,
        storage_reason: str | None = None,
        service_state: UnsettledService | None = None,
        probe_detail: SnapshotProbeDetail | None = None,
    ) -> None:
        valid_toolchain_capability = (
            isinstance(capability, str) and capability in PANEL_TOOLCHAIN_CAPABILITIES
        )
        if (
            code not in PROVISIONING_ERROR_CODES
            or (
                detail is not None
                and (
                    code != "preflight_failed" or not isinstance(detail, ProvisioningFailureDetail)
                )
            )
            or cleanup_code not in {None, "cleanup_failed"}
            or (code == "unsupported_panel_toolchain" and not valid_toolchain_capability)
            or code != "unsupported_panel_toolchain"
            and capability is not None
            or service_state is not None
            and (code != "snapshot_probe_failed" or not isinstance(service_state, UnsettledService))
            or probe_detail is not None
            and (
                code != "snapshot_probe_failed" or not isinstance(probe_detail, SnapshotProbeDetail)
            )
        ):
            raise ValueError("invalid_panel_provisioning_error_code")
        self.release_override = release_override
        self.code = code
        self.detail = detail
        self.cleanup_code = cleanup_code
        self.capability = capability
        self.storage_reason = storage_reason if isinstance(storage_reason, str) else None
        self.service_state = service_state
        self.probe_detail = probe_detail
        super().__init__(code)
        self.__suppress_context__ = True

    def __repr__(self) -> str:
        fields = [f"code={self.code!r}"]
        if self.capability is not None:
            fields.append(f"capability={self.capability!r}")
        if self.cleanup_code is not None:
            fields.append(f"cleanup_code={self.cleanup_code!r}")
        if self.storage_reason is not None:
            fields.append(f"storage_reason={self.storage_reason!r}")
        if self.service_state is not None:
            fields.append(f"service_state={self.service_state!r}")
        if self.probe_detail is not None:
            fields.append(f"probe_detail={self.probe_detail!r}")
        return f"PanelProvisioningError({', '.join(fields)})"


class _GuardedShell:
    """Admit each transport call; process settlement and closure remain unconditional."""

    def __init__(
        self, shell: PanelShell, check: Callable[[], Awaitable[None]], *, uploads: bool = True
    ) -> None:
        self._shell = shell
        self._check = check
        # Helpers translate errors and attempt cleanup; a refused grant stays revoked.
        self.refusal_code: str | None = None
        if uploads and isinstance(shell, (AsyncsshShell, AuthorizedShell)):
            shell.guard_uploads(self._admit)

    async def _admit(self) -> None:
        if self.refusal_code is not None:
            raise PanelProvisioningError(self.refusal_code)
        try:
            await self._check()
        except ProvisioningJournalError:
            self.refusal_code = "canary_record_changed"
            raise PanelProvisioningError(self.refusal_code) from None
        except PanelProvisioningError as error:
            self.refusal_code = error.code
            raise

    async def connect(self) -> None:
        await self._admit()
        await self._shell.connect()

    async def prepare_rollback(self, pin: str) -> None:
        if isinstance(self._shell, AuthorizedShell):
            await self._shell.prepare_rollback(pin)

    async def close(self) -> None:
        await self._shell.close()

    async def run(self, command: str) -> RunResult:
        await self._admit()
        return await self._shell.run(command)

    async def start(self, command: str) -> PanelProcess:
        await self._admit()
        return await self._shell.start(command)

    async def put_bytes(self, data: bytes, remote_path: str, mode: int) -> None:
        await self._admit()
        await self._shell.put_bytes(data, remote_path, mode)

    async def put_dir(self, local_dir: str, remote_dir: str) -> None:
        await self._admit()
        await self._shell.put_dir(local_dir, remote_dir)

    async def put_file(self, local_path: str, remote_path: str, mode: int) -> None:
        await self._admit()
        await self._shell.put_file(local_path, remote_path, mode)

    def pinned_host_key(self) -> str | None:
        return self._shell.pinned_host_key()

    def connect_reached_auth(self) -> bool:
        return self._shell.connect_reached_auth()


def _invalid_request() -> PanelProvisioningError:
    return PanelProvisioningError("invalid_panel_install_request")


def _copy_json(value: object, *, depth: int, nodes: list[int]) -> JsonValue:
    nodes[0] += 1
    if depth > _MAX_JSON_DEPTH or nodes[0] > _MAX_JSON_NODES:
        raise _invalid_request()
    if value is None or isinstance(value, (str, bool)):
        return value
    if type(value) is int:
        return value
    if type(value) is float:
        if not math.isfinite(value):
            raise _invalid_request()
        return value
    if isinstance(value, list):
        return [_copy_json(item, depth=depth + 1, nodes=nodes) for item in value]
    if isinstance(value, Mapping):
        copied: dict[str, JsonValue] = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise _invalid_request()
            copied[key] = _copy_json(item, depth=depth + 1, nodes=nodes)
        return copied
    raise _invalid_request()


def _copy_json_mapping(value: object) -> MappingProxyType[str, JsonValue]:
    copied = _copy_json(value, depth=0, nodes=[0])
    if not isinstance(copied, dict):
        raise _invalid_request()
    return MappingProxyType(copied)


def _valid_text(value: object, *, maximum_bytes: int) -> bool:
    if not isinstance(value, str) or not value or "\x00" in value:
        return False
    try:
        return len(value.encode("utf-8")) <= maximum_bytes
    except UnicodeEncodeError:
        return False


@dataclass(frozen=True, slots=True, repr=False)
class PanelInstallRequest:
    """Validated panel-owned inputs; repr never reveals onboarding data."""

    host: str
    ssh_username: str
    root_password: str = field(repr=False)
    display_name: str
    slug: str
    mesh_priority: int
    selected_components: tuple[str, ...]
    feature_overrides: Mapping[str, JsonValue] = field(repr=False)
    hot_poll_seconds: int | None = None
    resync_seconds: int | None = None
    allow_aarch64: bool = False

    def __post_init__(self) -> None:
        if (
            not _valid_text(self.host, maximum_bytes=253)
            or not self.host.isascii()
            or any(not character.isprintable() or character.isspace() for character in self.host)
            or any(character in ",*?![]|#@\\" for character in self.host)
            or self.ssh_username != "root"
            or not _valid_text(self.root_password, maximum_bytes=16 * 1024)
            or not _valid_text(self.display_name, maximum_bytes=256)
            or not isinstance(self.slug, str)
            or _PANEL_SLUG.fullmatch(self.slug) is None
            or self.slug == MESH_PANEL
            or type(self.allow_aarch64) is not bool
            or type(self.mesh_priority) is not int
            or self.mesh_priority < 0
            or self.mesh_priority > 99
            or not isinstance(self.selected_components, tuple)
            or COMPONENT_BRIDGE not in self.selected_components
            or len(set(self.selected_components)) != len(self.selected_components)
            or any(component not in _CORE_COMPONENTS for component in self.selected_components)
            or self.hot_poll_seconds is not None
            and (type(self.hot_poll_seconds) is not int or not 0 <= self.hot_poll_seconds <= 60)
            or self.resync_seconds is not None
            and (type(self.resync_seconds) is not int or not 60 <= self.resync_seconds <= 86400)
        ):
            raise _invalid_request()
        normalized_components = tuple(
            component for component in _CORE_COMPONENTS if component in self.selected_components
        )
        object.__setattr__(self, "selected_components", normalized_components)
        object.__setattr__(
            self,
            "feature_overrides",
            _copy_json_mapping(self.feature_overrides),
        )

    def __repr__(self) -> str:
        return "PanelInstallRequest(<redacted>)"


class ProvisioningProgressStage(StrEnum):
    """Fixed, non-sensitive progress states exposed to a config-flow task."""

    RECOVERING = "recovering"
    FETCHING_IDENTITY = "fetching_identity"
    INSPECTING = "inspecting"
    SNAPSHOTTING = "snapshotting"
    STAGING = "staging"
    PREFLIGHT = "preflight"
    ACTIVATING = "activating"
    VERIFYING = "verifying"
    PENDING_CONFIG_COMMIT = "pending_config_commit"
    ROLLING_BACK = "rolling_back"
    COMPLETE = "complete"


@dataclass(frozen=True, slots=True)
class ProvisioningProgress:
    """One bounded progress notification without request or credential data."""

    stage: ProvisioningProgressStage
    transaction_id: UUID | None = None
    setup_id: UUID | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.stage, ProvisioningProgressStage):
            raise ValueError("invalid_provisioning_progress")
        for candidate in (self.transaction_id, self.setup_id):
            if candidate is not None and not _is_uuid4(candidate):
                raise ValueError("invalid_provisioning_progress")


class TransactionLookupState(StrEnum):
    """Authoritative config-flow/subentry state for one transaction."""

    MATCHED = "matched"
    FLOW_PENDING = "flow_pending"
    FLOW_ABORTED_OR_ABSENT = "flow_aborted_or_absent"


@dataclass(frozen=True, slots=True)
class TransactionLookup:
    """Tri-state lookup result; only a match may carry a subentry identifier."""

    state: TransactionLookupState
    subentry_id: str | None = None

    def __post_init__(self) -> None:
        matched = self.state is TransactionLookupState.MATCHED
        if (
            not isinstance(self.state, TransactionLookupState)
            or matched
            and (
                not isinstance(self.subentry_id, str)
                or not self.subentry_id
                or len(self.subentry_id) > 128
                or not self.subentry_id.isascii()
                or not self.subentry_id.isprintable()
            )
            or not matched
            and self.subentry_id is not None
        ):
            raise ValueError("invalid_transaction_lookup")


@dataclass(frozen=True, slots=True, repr=False)
class PanelReleaseBundle:
    """Locally prepared release inputs; environment contents stay redacted."""

    local_payload_dir: str
    version: str
    transaction_id: UUID
    environment: str = field(repr=False)
    mqtt_ca: bytes | None = field(default=None, repr=False)
    mqtt_ca_path: str | None = None

    def __post_init__(self) -> None:
        ca_prefix = "MQTT_TLS_CA_FILE="
        deployment_prefix = "BRILLIANT_DEPLOYMENT_ID="
        ca_lines = (
            tuple(line for line in self.environment.split("\n") if line.startswith(ca_prefix))
            if isinstance(self.environment, str)
            else ()
        )
        deployment_lines = (
            tuple(
                line for line in self.environment.split("\n") if line.startswith(deployment_prefix)
            )
            if isinstance(self.environment, str)
            else ()
        )
        if self.mqtt_ca is None:
            valid_ca = self.mqtt_ca_path is None and not ca_lines
        elif type(self.mqtt_ca) is not bytes:
            valid_ca = False
        else:
            expected_path = (
                f"{PANEL_RELEASES_DIR}/{self.version}--{self.transaction_id.hex}/mqtt-ca.pem"
                if _is_uuid4(self.transaction_id)
                else ""
            )
            valid_ca = (
                type(self.mqtt_ca) is bytes
                and bool(self.mqtt_ca)
                and len(self.mqtt_ca) <= MAX_MQTT_CA_BYTES
                and b"PRIVATE KEY" not in self.mqtt_ca.upper()
                and self.mqtt_ca_path == expected_path
                and ca_lines == (f"{ca_prefix}{expected_path}",)
            )
        if (
            not _valid_text(self.local_payload_dir, maximum_bytes=4096)
            or not isinstance(self.version, str)
            or _VERSION.fullmatch(self.version) is None
            or not _is_uuid4(self.transaction_id)
            or deployment_lines != (f"{deployment_prefix}{self.transaction_id.hex}",)
            or not _valid_text(
                self.environment,
                maximum_bytes=MAX_SNAPSHOT_FILE_BYTES,
            )
            or not valid_ca
        ):
            raise ValueError("invalid_panel_release_bundle")

    def __repr__(self) -> str:
        return "PanelReleaseBundle(<redacted>)"


type PanelReleaseProvider = Callable[
    [PanelInstallRequest, FleetConfig, UUID, UUID],
    Awaitable[PanelReleaseBundle],
]


def panel_release_provider(hass: HomeAssistant) -> PanelReleaseProvider:
    """Build the concrete provider for the integration's bundled panel payload."""
    if not isinstance(hass, HomeAssistant):
        raise ValueError("invalid_panel_release_provider")
    payload_dir = Path(__file__).parent / "agent_payload"

    async def provide(
        request: PanelInstallRequest,
        fleet: FleetConfig,
        transaction_id: UUID,
        setup_id: UUID,
    ) -> PanelReleaseBundle:
        if (
            not isinstance(request, PanelInstallRequest)
            or not isinstance(fleet, FleetConfig)
            or not _is_uuid4(transaction_id)
            or not _is_uuid4(setup_id)
        ):
            raise PanelProvisioningError("release_prepare_failed")
        settings = None
        version = ""
        mqtt_ca_path: str | None = None
        failed = False
        try:
            version = (
                await hass.async_add_executor_job(
                    (payload_dir / "VERSION").read_text,
                    "ascii",
                )
            ).strip()
            if _VERSION.fullmatch(version) is None:
                raise ValueError
            if fleet.broker.has_custom_ca:
                mqtt_ca_path = f"{PANEL_RELEASES_DIR}/{version}--{transaction_id.hex}/mqtt-ca.pem"
            settings = fleet.broker.panel_release_settings(
                panel=request.slug,
                mesh_priority=request.mesh_priority,
                scene_bridge_enabled=fleet.ha_control_enabled,
                mqtt_ca_path=mqtt_ca_path,
                deployment_id=transaction_id.hex,
                hot_poll_seconds=request.hot_poll_seconds,
                resync_seconds=request.resync_seconds,
            )
            bundle = PanelReleaseBundle(
                local_payload_dir=str(payload_dir),
                version=version,
                transaction_id=transaction_id,
                environment=settings.environment,
                mqtt_ca=settings.mqtt_ca,
                mqtt_ca_path=settings.mqtt_ca_path,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            failed = True
            bundle = None
        settings = None
        version = "<redacted>"
        mqtt_ca_path = None
        if failed or bundle is None:
            raise PanelProvisioningError("release_prepare_failed")
        return bundle

    return provide


@dataclass(frozen=True, slots=True, repr=False)
class CanonicalPanelData(Mapping[str, Any]):
    """Immutable config-subentry mapping whose repr never exposes credentials."""

    _data: MappingProxyType[str, Any] = field(repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self._data, MappingProxyType):
            raise ValueError("invalid_canonical_panel_data")
        try:
            detached = _copy_json_mapping(self._data)
        except PanelProvisioningError:
            raise ValueError("invalid_canonical_panel_data") from None
        object.__setattr__(self, "_data", detached)

    def __getitem__(self, key: str) -> Any:
        return _copy_json(self._data[key], depth=0, nodes=[0])

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)

    def as_dict(self) -> dict[str, Any]:
        """Return the detached data only for Home Assistant subentry creation."""
        copied = _copy_json(self._data, depth=0, nodes=[0])
        if not isinstance(copied, dict):
            raise ValueError("invalid_canonical_panel_data")
        return copied

    def __repr__(self) -> str:
        return "CanonicalPanelData(<redacted>)"


@dataclass(frozen=True, slots=True, repr=False)
class ProvisionedPanel:
    """Successful candidate verification plus canonical panel subentry data."""

    identity: HostIdentity
    facts: PanelFacts
    version: str
    health: PanelHealthEvidence
    transaction_id: UUID
    setup_id: UUID
    panel_data: CanonicalPanelData = field(repr=False)

    def __post_init__(self) -> None:
        if (
            not isinstance(self.identity, HostIdentity)
            or not isinstance(self.facts, PanelFacts)
            or not isinstance(self.health, PanelHealthEvidence)
            or not isinstance(self.version, str)
            or _VERSION.fullmatch(self.version) is None
            or not _is_uuid4(self.transaction_id)
            or not _is_uuid4(self.setup_id)
            or not isinstance(self.panel_data, CanonicalPanelData)
        ):
            raise ValueError("invalid_provisioned_panel")

    def __repr__(self) -> str:
        return (
            "ProvisionedPanel("
            f"transaction_id={str(self.transaction_id)!r}, "
            f"version={self.version!r})"
        )


class PanelInspector(Protocol):
    """Inspect a connected panel; aarch64 is accepted only on explicit opt-in."""

    async def __call__(
        self,
        shell: PanelShell,
        identity: HostIdentity,
        *,
        allow_aarch64: bool = False,
    ) -> PanelFacts: ...


class _Journal(Protocol):
    async def async_begin_rollover(
        self,
        expected: RetainedRollback,
        successor: ProvisioningRecord,
        authorize: Callable[[], None],
        before_save: Callable[[], None],
    ) -> None: ...

    async def async_begin_ownerless_finalize(
        self, expected: RetainedRollback
    ) -> RetainedRollback: ...

    async def async_begin_ownerless_unactivated_discard(
        self, expected: RetainedRollback
    ) -> RetainedRollback: ...
    async def async_assert_action(
        self,
        expected: RetainedRollback,
        active: ProvisioningRecord | None,
        authorize: Callable[[], None],
    ) -> None: ...

    async def async_retained_records(self) -> tuple[RetainedRollback, ...]: ...
    async def async_retained(self, transaction_id: UUID) -> RetainedRollback | None: ...
    async def async_retained_state(
        self,
        transaction_id: UUID,
        state: str,
        *,
        evidence: str | None = None,
        manual_finalize: bool = False,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> None: ...
    async def async_begin_restore(
        self,
        transaction_id: UUID,
        root_password: str,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
        manual_action: bool = False,
    ) -> ProvisioningRecord: ...
    async def async_remove_retained(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> None: ...
    async def async_complete_cleanup(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> None: ...
    async def async_complete_absent_rollback(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> None: ...
    async def async_load(self) -> ProvisioningRecord | None: ...

    async def async_create(self, record: ProvisioningRecord) -> ProvisioningRecord: ...

    async def async_transition(
        self,
        transaction_id: UUID,
        phase: ProvisioningPhase,
        *,
        last_error: StoredJournalError | None = None,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord: ...

    async def async_record_error(
        self,
        transaction_id: UUID,
        last_error: StoredJournalError,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord: ...

    async def async_complete_commit(
        self,
        transaction_id: UUID,
        *,
        subentry_id: str,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord: ...

    async def async_clear_committed(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord: ...

    async def async_complete_rollback(
        self,
        transaction_id: UUID,
        *,
        verified: bool,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord: ...


class PanelBrokerValidator(Protocol):
    async def async_validate_panel(
        self,
        profile: BrokerProfile,
        launcher: PanelPreflightLauncher,
        setup_id: UUID | None = None,
    ) -> BrokerValidationResult: ...


class PanelOperations(Protocol):
    def release_transaction(
        self,
        shell: PanelShell,
        local_payload_dir: str,
        *,
        panel: str,
        components: tuple[str, ...] = (),
        override: Mapping[str, object] | None = None,
        transaction_id: UUID | None = None,
        allow_pre_ordinal_upgrade: bool = False,
    ) -> AbstractAsyncContextManager[ReleaseAdmission]: ...

    async def capture_baseline(
        self, shell: PanelShell, snapshot: PanelSnapshot, *, replacement_id: UUID | None = None
    ) -> PanelSnapshot: ...
    async def verify_baseline(self, shell: PanelShell, snapshot: PanelSnapshot) -> None: ...
    async def finalize_baseline(self, shell: PanelShell, snapshot: PanelSnapshot) -> None: ...
    async def prove_unactivated_capture(
        self,
        shell: PanelShell,
        snapshot: PanelSnapshot,
        *,
        version: str,
        transaction_id: UUID,
    ) -> None: ...
    async def restart_restored(
        self,
        shell: PanelShell,
        snapshot: PanelSnapshot,
        deployment_id: str,
        *,
        on_service_stopped: Callable[[], None],
    ) -> None: ...
    async def snapshot_panel(self, shell: PanelShell) -> PanelSnapshot: ...

    async def stage_release(
        self,
        shell: PanelShell,
        local_payload_dir: str,
        version: str,
        environment: str,
        selected_components: tuple[str, ...],
        transaction_id: UUID,
        mqtt_ca: bytes | None = None,
    ) -> StagedRelease: ...

    async def activate_staged(
        self,
        shell: PanelShell,
        staged: StagedRelease,
        *,
        on_services_stopped: Callable[[], None],
    ) -> None: ...

    async def restart_candidate(
        self,
        shell: PanelShell,
        staged: StagedRelease,
        *,
        on_service_stopped: Callable[[], None],
    ) -> None: ...

    async def rollback_snapshot(
        self,
        shell: PanelShell,
        snapshot: PanelSnapshot,
        staged: StagedRelease,
    ) -> None: ...

    async def cleanup_staged(
        self,
        shell: PanelShell,
        staged: StagedRelease,
    ) -> None: ...

    async def probe_broker_reachability(
        self,
        shell: PanelShell,
        host: str,
        port: int,
    ) -> str: ...


class _HealthObserver(Protocol):
    async def async_subscribe(self) -> None: ...
    def mark_activation_started(
        self,
        expected_version: str,
        expected_deployment_id: str,
    ) -> None: ...

    async def async_wait(
        self,
        expected_version: str,
        timeout: float = 90.0,  # noqa: ASYNC109 - mirrors observer API
    ) -> PanelHealthEvidence: ...

    async def async_close(self) -> None: ...


class _RepairReporter(Protocol):
    async def async_report_rollback_failure(
        self,
        transaction_id: UUID,
        *,
        original_code: str,
        rollback_code: str,
    ) -> None: ...

    async def async_clear_rollback_failure(
        self,
        transaction_id: UUID,
    ) -> None: ...


@dataclass(slots=True, repr=False)
class _InstallState:
    shell: PanelShell | None = None
    observer: _HealthObserver | None = None
    snapshot: PanelSnapshot | None = None
    stored_snapshot: StoredPanelSnapshot | None = None
    staged: StagedRelease | None = None
    transaction_id: UUID | None = None
    setup_id: UUID | None = None
    journal_phase: ProvisioningPhase | None = None
    failure_code: str = "invalid_provisioning_dependency"
    failure_stage: str = "provisioning"
    discard_unactivated_baseline: bool = False
    pending_retained_cleanup: bool = False


@dataclass(frozen=True, slots=True, repr=False)
class _Settlement:
    error: BaseException | None
    cancellation: asyncio.CancelledError | None


async def _noop_progress(update: ProvisioningProgress) -> None:
    del update


class _RecoveryDeferred(Exception):
    """Queued work no longer owns the admitted transaction."""


@dataclass(slots=True)
class _RecoveryGuard:
    journal: _Journal
    active: ProvisioningRecord
    retained: RetainedRollback
    authorize: Callable[[], None]

    async def check(self) -> None:
        await self.journal.async_assert_action(self.retained, self.active, self.authorize)


class PanelProvisioner:
    """Serialize and durably orchestrate one panel release transaction."""

    def __init__(
        self,
        *,
        operation_lock: asyncio.Lock,
        journal: _Journal,
        identity_fetcher: Callable[[str], Awaitable[HostIdentity]],
        shell_factory: Callable[[str, str, str], PanelShell],
        inspector: PanelInspector,
        duplicate_fingerprint: Callable[[str], Awaitable[bool]],
        operations: PanelOperations,
        snapshot_to_stored: Callable[[PanelSnapshot], StoredPanelSnapshot],
        snapshot_from_stored: Callable[[StoredPanelSnapshot], PanelSnapshot],
        staged_release_factory: Callable[
            [str, UUID, tuple[str, ...]],
            StagedRelease,
        ],
        release_provider: Callable[
            [PanelInstallRequest, FleetConfig, UUID, UUID],
            Awaitable[PanelReleaseBundle],
        ],
        preflight_launcher_factory: Callable[
            [PanelShell, StagedRelease],
            PanelPreflightLauncher,
        ],
        broker_validator: PanelBrokerValidator,
        health_observer_factory: Callable[[str], _HealthObserver],
        transaction_lookup: Callable[[UUID], Awaitable[TransactionLookup]],
        repair_reporter: _RepairReporter,
        id_factory: Callable[[], UUID] = uuid4,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        health_timeout: float = 90.0,
        credential_resolver: Callable[[StoredPanelRequest], Awaitable[str | None]] | None = None,
        recovery_authorizer: Callable[[ProvisioningRecord], Awaitable[None]] | None = None,
        retained_owner_exists: Callable[[RetainedRollback], Awaitable[bool]] | None = None,
        retained_deferred: Callable[[RetainedRollback], bool] | None = None,
        bind_owner: Callable[[ProvisioningRecord], Callable[[], None]] | None = None,
    ) -> None:
        self._lock = operation_lock
        self._journal = journal
        self._identity_fetcher = identity_fetcher
        self._shell_factory = shell_factory
        self._inspector = inspector
        self._duplicate_fingerprint = duplicate_fingerprint
        self._operations = operations
        self._snapshot_to_stored = snapshot_to_stored
        self._snapshot_from_stored = snapshot_from_stored
        self._staged_release_factory = staged_release_factory
        self._release_provider = release_provider
        self._preflight_launcher_factory = preflight_launcher_factory
        self._broker_validator = broker_validator
        self._health_observer_factory = health_observer_factory
        self._transaction_lookup = transaction_lookup
        self._repair_reporter = repair_reporter
        self._id_factory = id_factory
        self._clock = clock
        self._credential_resolver = credential_resolver
        self._recovery_authorizer = recovery_authorizer
        self._retained_owner_exists = retained_owner_exists
        self._retained_deferred = retained_deferred
        self._bind_owner = bind_owner
        if (
            not isinstance(operation_lock, asyncio.Lock)
            or not isinstance(health_timeout, (int, float))
            or isinstance(health_timeout, bool)
            or not math.isfinite(health_timeout)
            or health_timeout <= 0
        ):
            raise ValueError("invalid_panel_provisioner")
        self._health_timeout = float(health_timeout)

    async def async_install(
        self,
        request: PanelInstallRequest,
        fleet: FleetConfig,
        progress: ProgressReporter,
        *,
        release_override: Mapping[str, object] | None = None,
    ) -> ProvisionedPanel:
        """Install and verify one inactive release, retaining the journal."""
        if not isinstance(request, PanelInstallRequest) or not isinstance(fleet, FleetConfig):
            raise PanelProvisioningError("invalid_panel_install_request")
        async with self._async_install_lock():
            state = _InstallState()
            result: ProvisionedPanel | None = None
            primary: PanelProvisioningError | None = None
            cancellation: asyncio.CancelledError | None = None
            try:
                result = await self._async_install_body(
                    request,
                    fleet,
                    progress,
                    state,
                    release_override,
                )
            except ReleaseIdentityBlocked as error:
                primary = PanelProvisioningError(
                    "release_identity_blocked", release_override=error.override
                )
            except asyncio.CancelledError as error:
                cancellation = error
            except PanelCompatibilityError as error:
                primary = (
                    PanelProvisioningError(
                        "unsupported_panel_toolchain",
                        capability=error.capability,
                    )
                    if error.code == "unsupported_panel_toolchain"
                    else PanelProvisioningError(state.failure_code)
                )
            except PanelProvisioningError as error:
                primary = error
            except PanelOpError as error:
                code = str(error).partition(":")[0]
                actionable = code in _ACTIONABLE_SNAPSHOT_CODES
                if state.failure_code != "snapshot_failed" or not actionable:
                    code = state.failure_code
                service_state = (
                    error.service
                    if isinstance(error, SnapshotProbeUnsettled) and code == "snapshot_probe_failed"
                    else None
                )
                probe_detail = (
                    error.probe_detail
                    if code == "snapshot_probe_failed"
                    and isinstance(error.probe_detail, SnapshotProbeDetail)
                    else None
                )
                if code == "snapshot_probe_failed":
                    _LOGGER.warning(
                        "Panel onboarding refused with snapshot_probe_failed "
                        "(step=%s, exit_status=%s, transport_error=%s, reason=%s, service=%s)",
                        probe_detail.step if probe_detail is not None else None,
                        probe_detail.exit_status if probe_detail is not None else None,
                        probe_detail.transport_error if probe_detail is not None else None,
                        probe_detail.reason if probe_detail is not None else None,
                        (
                            f"{service_state.component}:{service_state.active_state}/"
                            f"{service_state.sub_state}"
                            if service_state is not None
                            else None
                        ),
                    )
                primary = PanelProvisioningError(
                    code,
                    service_state=service_state,
                    probe_detail=probe_detail,
                )
            except OperationError as error:
                if (
                    state.failure_code == "preflight_failed"
                    and state.journal_phase is not None
                    and error.code in _BROKER_PREFLIGHT_DISCARD_CODES
                ):
                    state.discard_unactivated_baseline = True
                detail = (
                    ProvisioningFailureDetail.from_operation_error(error)
                    if state.failure_code == "preflight_failed"
                    else None
                )
                primary = PanelProvisioningError(
                    state.failure_code,
                    detail=detail,
                )
            except Exception:
                primary = PanelProvisioningError(state.failure_code)

            observer_outcome = await _settle_close(
                state.observer.async_close if state.observer is not None else None
            )
            if primary is None and cancellation is None:
                if observer_outcome.cancellation is not None:
                    cancellation = observer_outcome.cancellation
                elif observer_outcome.error is not None:
                    primary = PanelProvisioningError("cleanup_failed")
            if primary is not None or cancellation is not None:
                original_code = (
                    "operation_cancelled"
                    if cancellation is not None
                    else _required_primary_code(primary)
                )
                compensation = await _settle(self._async_compensate(state, original_code, progress))
                await self._async_report_compensation_failure(
                    state,
                    original_code,
                    compensation,
                )
                if (
                    compensation.error is not None
                    and (
                        state.journal_phase is ProvisioningPhase.STAGED
                        or state.pending_retained_cleanup
                    )
                    and cancellation is None
                    and primary is not None
                ):
                    primary = PanelProvisioningError(
                        primary.code,
                        detail=primary.detail,
                        cleanup_code="cleanup_failed",
                        capability=primary.capability,
                        service_state=primary.service_state,
                        probe_detail=primary.probe_detail,
                    )

            shell_outcome = await _settle_close(
                state.shell.close if state.shell is not None else None
            )
            if primary is None and cancellation is None and shell_outcome.cancellation is not None:
                cancellation = shell_outcome.cancellation
                state.failure_stage = "cleanup"
                original_code = "operation_cancelled"
                if result is None:
                    compensation = _Settlement(
                        error=PanelProvisioningError("rollback_failed"),
                        cancellation=None,
                    )
                else:
                    compensation = await _settle(
                        self._async_reopen_compensate_and_close(
                            state,
                            request,
                            result.identity.public_key,
                            original_code,
                            progress,
                        )
                    )
                await self._async_report_compensation_failure(
                    state,
                    original_code,
                    compensation,
                )
            if cancellation is not None:
                raise cancellation from None
            if primary is not None:
                raise primary from None
            if result is None:
                raise PanelProvisioningError("invalid_provisioning_dependency")
            return result

    @asynccontextmanager
    async def _async_install_lock(self, *, fail_fast: bool = False) -> AsyncIterator[None]:
        try:
            async with asyncio.timeout(0 if fail_fast else INSTALL_LOCK_TIMEOUT_SECONDS):
                await self._lock.acquire()
        except TimeoutError:
            raise PanelProvisioningError("transaction_in_progress") from None
        try:
            yield
        finally:
            self._lock.release()

    async def _async_rollover(
        self,
        shell: AuthorizedShell,
        rollover: SoakRollover,
        make_record: Callable[[PanelSnapshot], ProvisioningRecord],
    ) -> ProvisioningRecord:
        """Verify and durably own the replacement before retiring the prior soak."""
        row = rollover.retained
        authorize = self._retained_authorizer(row, rollover.authorize)
        request = row.record.panel_request
        snapshot = self._snapshot_from_stored(row.record.prior_snapshot)

        async def check() -> None:
            await self._journal.async_assert_action(row, None, authorize)

        guarded = _GuardedShell(shell, check, uploads=False)
        current = await self._operations.snapshot_panel(guarded)
        if (
            not current.bridge_service.active
            or current.bridge_service.unit_file.content is None
            or current.environment_file.content is None
            or current.environment_file.content.count(b"BRILLIANT_DEPLOYMENT_ID") != 1
            or current.version_file.content is None
            or current.version_file.content.strip() != row.record.staged_version.encode()
        ):
            raise PanelProvisioningError("baseline_retirement_blocked")
        await self._async_check_retirement(guarded, row, request.host, verify_archive=True)
        await rollover.check(guarded)
        owner = self._retained_authorizer(row, rollover.owner_check)

        async def check_unused() -> None:
            await self._journal.async_assert_action(row, None, owner)

        # Loss of MQTT health must still permit cleanup of this attempt's
        # unused capture. The owner, pin, writer and journal checks still apply.
        unused = _GuardedShell(shell, check_unused, uploads=False)
        replacement_id = uuid4()
        captured = await self._operations.capture_baseline(
            unused, current, replacement_id=replacement_id
        )
        old, new = snapshot.baseline, captured.baseline
        if (
            old is None
            or new is None
            or new.identifier != replacement_id.hex
            or old.identifier == new.identifier
            or old.digest == new.digest
        ):
            raise PanelOpError("baseline_capture_invalid")
        saving = False

        def before_save() -> None:
            nonlocal saving
            saving = True

        try:
            if replace(captured, baseline=None) != current or any(
                new.identities.get(k) != v for k, v in rollover.expected.items()
            ):
                raise PanelOpError("baseline_changed")
            await self._operations.verify_baseline(guarded, captured)
            await check_rollback_slot(guarded, old, replacement=new)
            await rollover.check(guarded)
            successor = make_record(captured)
            await self._journal.async_begin_rollover(row, successor, authorize, before_save)
        except (Exception, asyncio.CancelledError) as error:
            if saving:
                if isinstance(error, asyncio.CancelledError):
                    raise
                raise PanelOpError("provisioning_recovery_required") from None
            # Never clean up after attempting to persist the successor. Bound the
            # cleanup: past the limit the remote child is terminated and the shell
            # fenced, so a stalled channel cannot hold the panel and fleet locks.
            outcome = await _settle(
                asyncio.wait_for(
                    self._operations.finalize_baseline(unused, captured),
                    _panel_ops._BASELINE_FINALIZE_SECONDS,
                )
            )
            if isinstance(error, asyncio.CancelledError):
                raise
            if outcome.cancellation is not None:
                raise outcome.cancellation from None
            if outcome.error is not None:
                raise PanelOpError("baseline_capture_interrupted") from None
            raise
        try:
            row = replace(row, state="finalizing")
            await self._operations.finalize_baseline(guarded, snapshot)
            await self._journal.async_remove_retained(
                row.record.transaction_id,
                expected=row,
                expected_active=None,
                authorize=authorize,
            )
            # A lost reply from this point leaves an armed backup, never an empty slot.
            await check_rollback_slot(shell, new)
            await rollover.check(shell)
            if await self._journal.async_retained(successor.transaction_id) != RetainedRollback(
                successor
            ):
                raise PanelOpError("provisioning_recovery_required")
            if await self._journal.async_load() is not None:
                raise PanelOpError("provisioning_recovery_required")
            rollover.authorize()
        except Exception:
            # The journal may already own both backups, even after a lost reply.
            raise PanelOpError("provisioning_recovery_required") from None
        return successor

    @asynccontextmanager
    async def async_managed_update(
        self,
        shell: PanelShell,
        request: StoredPanelRequest,
        fleet: StoredFleetProfile,
        version: str,
        *,
        subentry_id: str,
        validate: Callable[[], Awaitable[None]] | None = None,
        pilot: UpdatePilot | None = None,
    ) -> AsyncIterator[UUID]:
        """Journal the existing manager's admitted update without reacquiring its lock."""
        if not self._lock.locked():
            raise PanelProvisioningError("transaction_in_progress")
        if await self._journal.async_load() is not None:
            # The shared lock is held, so this journal is not in flight: it awaits
            # recovery, which the operator can see and settle (docs/canary-rollback.md).
            raise PanelProvisioningError("provisioning_recovery_required")

        def make_record(snapshot: PanelSnapshot) -> ProvisioningRecord:
            transaction = uuid4()
            staged_request = replace(
                request,
                selected_components=self._staged_release_factory(
                    version, transaction, request.selected_components
                ).selected_components,
            )
            return ProvisioningRecord(
                transaction,
                ProvisioningOperation.UPDATE,
                ProvisioningPhase.STAGED,
                uuid4(),
                staged_request,
                fleet,
                version,
                self._snapshot_to_stored(snapshot),
                self._clock(),
                None,
            )

        if isinstance(shell, AuthorizedShell) and shell.rollover is not None:
            record = await self._async_rollover(shell, shell.rollover, make_record)
            shell.rollover = None
        else:
            if any(
                item.record.panel_request.fingerprint == request.fingerprint
                for item in await self._journal.async_retained_records()
            ):
                raise PanelProvisioningError("baseline_retained_finalize_first")
            snapshot = await self._operations.snapshot_panel(shell)
            snapshot = await async_rehearse(
                shell,
                snapshot,
                request.fingerprint,
                request.slug,
                self._health_observer_factory,
                self._health_timeout,
                pilot=pilot,
            )
            if pilot is not None and pilot.outcome != "passed":
                raise PanelOpError("health_failed")
            snapshot = await self._operations.capture_baseline(shell, snapshot)
            if snapshot.baseline is None:
                raise PanelProvisioningError("baseline_incomplete")
            await self._operations.verify_baseline(shell, snapshot)
            record = make_record(snapshot)
        transaction = record.transaction_id
        request = record.panel_request
        snapshot = self._snapshot_from_stored(record.prior_snapshot)
        armed = RetainedRollback(record)
        pending: ProvisioningRecord | None = None
        committing = False

        def authorize() -> None:
            if isinstance(shell, AuthorizedShell):
                shell.authorize_owner()

        async def advance(phase: ProvisioningPhase) -> None:
            nonlocal record, pending
            pending = replace(record, phase=phase)
            record = await self._journal.async_transition(
                transaction, phase, expected=armed, expected_active=record, authorize=authorize
            )
            pending = None

        async def compensate() -> None:
            current = await self._journal.async_load()
            if current is None or current.phase is ProvisioningPhase.COMMITTED:
                return
            if current != record and current != pending:
                raise PanelProvisioningError("provisioning_recovery_required")
            retained = await self._journal.async_retained(transaction)
            if retained != armed and not (committing and retained == replace(armed, state="soak")):
                raise PanelProvisioningError("provisioning_recovery_required")
            assert retained is not None
            guard = _RecoveryGuard(self._journal, current, retained, authorize)
            staged = self._staged_release_factory(version, transaction, request.selected_components)
            await self._async_recovery_rollback(
                current,
                _GuardedShell(shell, guard.check),
                snapshot,
                staged,
                original_code="health_failed",
                guard=guard,
            )

        await self._journal.async_create(record)
        await advance(ProvisioningPhase.ACTIVATION_PENDING)
        observer = self._health_observer_factory(request.slug)
        try:
            await observer.async_subscribe()
            observer.mark_activation_started(version, transaction.hex)
            if isinstance(shell, AuthorizedShell):
                await shell.bind_update(record)
            yield transaction
            evidence = await observer.async_wait(version, min(self._health_timeout, 90.0))
            if (
                evidence.deployment_id != transaction.hex
                or evidence.agent_version != version
                or evidence.panel != request.slug
            ):
                raise PanelHealthError("panel_health_version_mismatch")
            if validate is not None:
                await validate()
            for phase in (
                ProvisioningPhase.ACTIVATED,
                ProvisioningPhase.VERIFYING,
                ProvisioningPhase.PENDING_CONFIG_COMMIT,
            ):
                await advance(phase)
            if validate is not None:
                await validate()
            committing = True
            await self._journal.async_complete_commit(
                transaction,
                subentry_id=subentry_id,
                expected=armed,
                expected_active=record,
                authorize=authorize,
            )
        except BaseException as primary:
            outcome = await _settle(compensate())
            if outcome.cancellation is not None:
                raise outcome.cancellation from None
            if isinstance(primary, asyncio.CancelledError):
                raise
            if isinstance(outcome.error, (PanelProvisioningError, PanelOpError)):
                raise outcome.error from None
            if outcome.error is not None:
                raise PanelProvisioningError("rollback_failed") from None
            raise
        finally:
            closed = await _settle_close(observer.async_close)
            if closed.cancellation is not None:
                raise closed.cancellation from None

    async def _async_install_body(
        self,
        request: PanelInstallRequest,
        fleet: FleetConfig,
        progress: ProgressReporter,
        state: _InstallState,
        release_override: Mapping[str, object] | None,
    ) -> ProvisionedPanel:
        state.failure_code = "progress_failed"
        state.failure_stage = "progress"
        await _report(progress, ProvisioningProgressStage.RECOVERING)
        state.failure_code = "journal_failed"
        state.failure_stage = "journal"
        existing = await self._journal.async_load()
        if existing is not None:
            state.failure_code = "recovery_failed"
            state.failure_stage = "recovery"
            recovery = await _settle(self._async_recover_bounded(progress))
            if recovery.cancellation is not None:
                raise recovery.cancellation
            if recovery.error is not None:
                if isinstance(recovery.error, PanelProvisioningError):
                    raise PanelProvisioningError(recovery.error.code)
                raise PanelProvisioningError("recovery_failed")
            state.failure_code = "journal_failed"
            existing = await self._journal.async_load()
            if existing is not None:
                raise PanelProvisioningError("transaction_in_progress")

        state.failure_code = "progress_failed"
        state.failure_stage = "progress"
        await _report(progress, ProvisioningProgressStage.FETCHING_IDENTITY)
        state.failure_code = "identity_failed"
        state.failure_stage = "identity"
        identity = await self._identity_fetcher(request.host)
        if not isinstance(identity, HostIdentity):
            raise PanelProvisioningError("identity_failed")

        state.failure_code = "panel_authentication_failed"
        state.failure_stage = "authentication"
        state.shell = self._shell_factory(
            request.host,
            request.root_password,
            identity.public_key,
        )
        if state.shell.pinned_host_key() != identity.public_key:
            raise PanelProvisioningError("panel_authentication_failed")
        await state.shell.connect()

        state.failure_code = "progress_failed"
        state.failure_stage = "progress"
        await _report(progress, ProvisioningProgressStage.INSPECTING)
        state.failure_code = "inspection_failed"
        state.failure_stage = "inspection"
        facts = await self._inspector(state.shell, identity, allow_aarch64=request.allow_aarch64)
        if not isinstance(facts, PanelFacts) or facts.fingerprint != identity.fingerprint:
            raise PanelProvisioningError("inspection_failed")
        if await self._duplicate_fingerprint(identity.fingerprint):
            raise PanelProvisioningError("duplicate_panel")
        if request.allow_aarch64 != (facts.architecture == "aarch64"):
            raise PanelProvisioningError("inspection_failed")
        if request.allow_aarch64:
            state.failure_code = "i350_bus_check_failed"
            async with asyncio.timeout(25):
                result = await state.shell.run(I350_BUS_CHECK)
            if result != RunResult(0, "ok\n", ""):
                raise PanelProvisioningError("i350_bus_check_failed")
        # A retry must discover the first capture before publishing another one.
        state.failure_code = "journal_failed"
        state.failure_stage = "journal"
        if any(
            item.record.panel_request.fingerprint == identity.fingerprint
            for item in await self._journal.async_retained_records()
        ):
            raise PanelProvisioningError("baseline_retained_finalize_first")

        state.transaction_id = self._next_id()
        state.setup_id = self._next_id()
        if release_override is not None:
            value = release_override.get("transaction")
            if not isinstance(value, str):
                raise PanelProvisioningError("release_identity_blocked")
            try:
                transaction = UUID(hex=value)
            except ValueError:
                raise PanelProvisioningError("release_identity_blocked") from None
            if not _is_uuid4(transaction):
                raise PanelProvisioningError("release_identity_blocked")
            state.transaction_id = transaction
        state.failure_code = "release_prepare_failed"
        state.failure_stage = "release"
        bundle = await self._release_provider(
            request,
            fleet,
            state.transaction_id,
            state.setup_id,
        )
        if (
            not isinstance(bundle, PanelReleaseBundle)
            or bundle.transaction_id != state.transaction_id
            or fleet.broker.has_custom_ca != (bundle.mqtt_ca is not None)
        ):
            raise PanelProvisioningError("release_prepare_failed")

        async with self._operations.release_transaction(
            state.shell,
            bundle.local_payload_dir,
            panel=request.slug,
            components=request.selected_components,
            override=release_override,
            transaction_id=state.transaction_id,
            allow_pre_ordinal_upgrade=True,
        ) as admission:
            if admission.noop:
                raise PanelProvisioningError("release_unchanged")
            if not all(admission.changes.values()):
                raise PanelProvisioningError("release_selection_conflict")
            return await self._async_install_admitted(
                request, fleet, progress, state, identity, facts, bundle
            )

    async def _async_install_admitted(
        self,
        request: PanelInstallRequest,
        fleet: FleetConfig,
        progress: ProgressReporter,
        state: _InstallState,
        identity: HostIdentity,
        facts: PanelFacts,
        bundle: PanelReleaseBundle,
    ) -> ProvisionedPanel:
        assert state.shell is not None
        assert state.transaction_id is not None
        assert state.setup_id is not None
        await self._async_require_panel_broker_reachability(state, fleet)
        state.failure_code = "progress_failed"
        state.failure_stage = "progress"
        await _report(progress, ProvisioningProgressStage.SNAPSHOTTING)
        state.failure_code = "snapshot_failed"
        state.failure_stage = "snapshot"
        state.snapshot = await self._operations.snapshot_panel(state.shell)
        state.snapshot = await async_rehearse(
            state.shell,
            state.snapshot,
            identity.fingerprint,
            request.slug,
            self._health_observer_factory,
            self._health_timeout,
        )
        state.snapshot = await self._operations.capture_baseline(state.shell, state.snapshot)
        if state.snapshot.baseline is None:
            raise PanelProvisioningError("snapshot_failed")
        await self._operations.verify_baseline(state.shell, state.snapshot)
        state.stored_snapshot = self._snapshot_to_stored(state.snapshot)
        if not isinstance(state.stored_snapshot, StoredPanelSnapshot):
            raise PanelProvisioningError("snapshot_failed")

        state.staged = self._staged_release_factory(
            bundle.version,
            state.transaction_id,
            request.selected_components,
        )
        if not _matching_staged(
            state.staged,
            bundle.version,
            state.transaction_id,
            request.selected_components,
        ):
            raise PanelProvisioningError("invalid_provisioning_dependency")

        state.failure_code = "journal_failed"
        state.failure_stage = "journal"
        record = ProvisioningRecord(
            transaction_id=state.transaction_id,
            operation=(
                ProvisioningOperation.INSTALL
                if state.stored_snapshot.layout is StoredPanelLayout.ABSENT
                else ProvisioningOperation.UPGRADE
            ),
            phase=ProvisioningPhase.STAGED,
            setup_id=state.setup_id,
            panel_request=StoredPanelRequest(
                host=request.host,
                ssh_username=request.ssh_username,
                root_password=request.root_password,
                public_key=identity.public_key,
                fingerprint=identity.fingerprint,
                slug=request.slug,
                selected_components=request.selected_components,
            ),
            fleet_profile=StoredFleetProfile(
                kind=fleet.broker.kind,
                host=fleet.broker.host,
                port=fleet.broker.port,
                tls_enabled=fleet.broker.tls_enabled,
            ),
            staged_version=bundle.version,
            prior_snapshot=state.stored_snapshot,
            started_at=self._clock(),
            last_error=None,
        )
        create_outcome = await _settle(self._journal.async_create(record))
        if create_outcome.error is not None:
            if create_outcome.cancellation is not None:
                raise create_outcome.cancellation from None
            reason = (
                create_outcome.error.reason
                if isinstance(create_outcome.error, ProvisioningJournalError)
                else None
            )
            cause = (
                create_outcome.error.__cause__
                if isinstance(create_outcome.error, ProvisioningJournalError)
                else None
            )
            failure = PanelProvisioningError("journal_failed", storage_reason=reason)
            if isinstance(cause, BaseException):
                raise failure from cause
            raise failure
        state.journal_phase = ProvisioningPhase.STAGED
        if create_outcome.cancellation is not None:
            raise create_outcome.cancellation from None

        state.failure_code = "progress_failed"
        state.failure_stage = "progress"
        await _report(
            progress,
            ProvisioningProgressStage.STAGING,
            state.transaction_id,
            state.setup_id,
        )
        state.failure_code = "stage_failed"
        state.failure_stage = "stage"
        staged_result = await self._operations.stage_release(
            state.shell,
            bundle.local_payload_dir,
            bundle.version,
            bundle.environment,
            request.selected_components,
            state.transaction_id,
            mqtt_ca=bundle.mqtt_ca,
        )
        if not _matching_staged(
            staged_result,
            bundle.version,
            state.transaction_id,
            request.selected_components,
        ):
            raise PanelProvisioningError("stage_failed")

        state.failure_code = "progress_failed"
        state.failure_stage = "progress"
        await _report(
            progress,
            ProvisioningProgressStage.PREFLIGHT,
            state.transaction_id,
            state.setup_id,
        )
        state.failure_code = "preflight_failed"
        state.failure_stage = "preflight"
        launcher = self._preflight_launcher_factory(state.shell, state.staged)
        if not callable(launcher):
            raise PanelProvisioningError("preflight_failed")
        validation = await self._broker_validator.async_validate_panel(
            fleet.broker,
            launcher,
            setup_id=state.setup_id,
        )
        if (
            not isinstance(validation, BrokerValidationResult)
            or validation.setup_id != state.setup_id
        ):
            raise PanelProvisioningError("preflight_failed")

        state.failure_code = "journal_failed"
        state.failure_stage = "journal"
        await self._journal.async_transition(
            state.transaction_id,
            ProvisioningPhase.ACTIVATION_PENDING,
        )
        state.journal_phase = ProvisioningPhase.ACTIVATION_PENDING

        state.failure_code = "health_subscribe_failed"
        state.failure_stage = "health"
        state.observer = self._health_observer_factory(request.slug)
        await state.observer.async_subscribe()
        state.failure_code = "progress_failed"
        state.failure_stage = "progress"
        await _report(
            progress,
            ProvisioningProgressStage.ACTIVATING,
            state.transaction_id,
            state.setup_id,
        )
        state.failure_code = "activation_failed"
        state.failure_stage = "activation"

        def mark_candidate_boundary() -> None:
            assert state.observer is not None
            assert state.transaction_id is not None
            state.observer.mark_activation_started(
                bundle.version,
                state.transaction_id.hex,
            )

        await self._operations.activate_staged(
            state.shell,
            state.staged,
            on_services_stopped=mark_candidate_boundary,
        )
        state.failure_code = "journal_failed"
        state.failure_stage = "journal"
        await self._journal.async_transition(
            state.transaction_id,
            ProvisioningPhase.ACTIVATED,
        )
        state.journal_phase = ProvisioningPhase.ACTIVATED

        state.failure_code = "progress_failed"
        state.failure_stage = "progress"
        await _report(
            progress,
            ProvisioningProgressStage.VERIFYING,
            state.transaction_id,
            state.setup_id,
        )
        state.failure_code = "health_failed"
        state.failure_stage = "health"
        health = await state.observer.async_wait(
            bundle.version,
            self._health_timeout,
        )
        state.failure_code = "journal_failed"
        state.failure_stage = "journal"
        await self._journal.async_transition(
            state.transaction_id,
            ProvisioningPhase.VERIFYING,
        )
        state.journal_phase = ProvisioningPhase.VERIFYING
        state.failure_code = "progress_failed"
        state.failure_stage = "progress"
        await _report(
            progress,
            ProvisioningProgressStage.COMPLETE,
            state.transaction_id,
            state.setup_id,
        )
        return ProvisionedPanel(
            identity=identity,
            facts=facts,
            version=bundle.version,
            health=health,
            transaction_id=state.transaction_id,
            setup_id=state.setup_id,
            panel_data=_panel_data(request, identity, state.transaction_id),
        )

    async def _async_compensate(
        self,
        state: _InstallState,
        original_code: str,
        progress: ProgressReporter,
    ) -> None:
        if (
            state.shell is None
            or state.staged is None
            or state.transaction_id is None
            or state.journal_phase is None
        ):
            return
        if state.journal_phase in {
            ProvisioningPhase.ACTIVATION_PENDING,
            ProvisioningPhase.ACTIVATED,
            ProvisioningPhase.VERIFYING,
            ProvisioningPhase.ROLLBACK_PENDING,
        }:
            if state.journal_phase is not ProvisioningPhase.ROLLBACK_PENDING:
                await self._journal.async_transition(
                    state.transaction_id,
                    ProvisioningPhase.ROLLBACK_PENDING,
                    last_error=StoredJournalError(
                        stage=state.failure_stage,
                        code=original_code,
                    ),
                )
                state.journal_phase = ProvisioningPhase.ROLLBACK_PENDING
            try:
                await _report(
                    progress,
                    ProvisioningProgressStage.ROLLING_BACK,
                    state.transaction_id,
                    state.setup_id,
                )
            except (asyncio.CancelledError, Exception):
                pass
            if state.snapshot is None:
                raise PanelProvisioningError("rollback_failed")
            record = await self._journal.async_load()
            if record is None:
                raise PanelProvisioningError("rollback_failed")
            await self._async_recovery_rollback(
                record, state.shell, state.snapshot, state.staged, original_code=original_code
            )
            state.journal_phase = None
            return

        if state.journal_phase is ProvisioningPhase.STAGED:
            await _settle(
                self._journal.async_record_error(
                    state.transaction_id,
                    StoredJournalError(
                        stage=state.failure_stage,
                        code=original_code,
                    ),
                )
            )
        await self._operations.cleanup_staged(state.shell, state.staged)
        if (
            state.journal_phase is ProvisioningPhase.STAGED
            and state.discard_unactivated_baseline
            and await self._async_try_discard_unactivated_baseline(state)
        ):
            return
        if state.journal_phase is ProvisioningPhase.STAGED:
            await self._journal.async_complete_cleanup(state.transaction_id)
            state.journal_phase = None

    async def _async_require_panel_broker_reachability(
        self,
        state: _InstallState,
        fleet: FleetConfig,
    ) -> None:
        """Fail before a baseline exists when the panel cannot open the broker.

        The full MQTT preflight has to run the staged candidate, and that candidate
        is journaled first so a crash can be recovered. A read-only DNS/TCP probe
        does not mutate the panel, so it runs before the baseline is captured.
        """
        assert state.shell is not None
        state.failure_code = "preflight_failed"
        state.failure_stage = "preflight"
        cause = "connect"
        try:
            cause = await self._operations.probe_broker_reachability(
                state.shell,
                fleet.broker.host,
                fleet.broker.port,
            )
        except PanelOpError:
            cause = "connect"
        if cause == "ok":
            return
        if cause not in _BROKER_REACHABILITY_CAUSES:
            cause = "connect"
        code = "broker_timeout" if cause == "timeout" else "broker_connect_failed"
        raise OperationError.for_code(OperationStage.FLEET_AUTH, code).with_connect_context(
            broker_endpoint=format_broker_endpoint(fleet.broker.host, fleet.broker.port),
            connect_cause=cause,
        )

    async def _async_try_discard_unactivated_baseline(self, state: _InstallState) -> bool:
        """Drop an armed pre-activation baseline after a broker preflight failure.

        Proof matches the ownerless unactivated discard, including a fresh live
        snapshot. Drift leaves the armed baseline in place. A later retained
        finalize or removal failure stays pending so the original broker error
        still reports cleanup and a fresh-auth retry can finish it.
        """
        if (
            state.shell is None
            or state.snapshot is None
            or state.staged is None
            or state.transaction_id is None
        ):
            return False
        retained = await self._journal.async_retained(state.transaction_id)
        if retained is None or not retained.ownerless_unactivated_discard_allowed:
            return False
        record = await self._journal.async_load()
        password = ""
        if isinstance(record, ProvisioningRecord) and record.transaction_id == state.transaction_id:
            password = record.panel_request.root_password
        try:
            await self._async_prove_unactivated_panel(
                state.shell,
                retained,
                password=password,
            )
        except (PanelOpError, PanelProvisioningError, ValueError, TypeError):
            return False
        state.pending_retained_cleanup = True
        await self._journal.async_complete_cleanup(state.transaction_id)
        state.journal_phase = None
        retained = await self._journal.async_retained(state.transaction_id)
        if retained is None or not retained.ownerless_unactivated_discard_allowed:
            state.pending_retained_cleanup = False
            return True
        current = await self._journal.async_begin_ownerless_unactivated_discard(retained)
        await self._operations.finalize_baseline(
            state.shell,
            self._snapshot_from_stored(current.record.prior_snapshot),
        )
        await self._journal.async_remove_retained(current.record.transaction_id)
        await self._repair_reporter.async_clear_rollback_failure(current.record.transaction_id)
        state.pending_retained_cleanup = False
        return True

    async def _async_reopen_compensate_and_close(
        self,
        state: _InstallState,
        request: PanelInstallRequest,
        public_key: str,
        original_code: str,
        progress: ProgressReporter,
    ) -> None:
        """Use a fresh pinned session when cancellation interrupts final close."""
        replacement: PanelShell | None = None
        failed = False
        try:
            replacement = self._shell_factory(
                request.host,
                request.root_password,
                public_key,
            )
            state.shell = replacement
            if replacement.pinned_host_key() != public_key:
                raise PanelProvisioningError("rollback_failed")
            await replacement.connect()
            await self._async_compensate(state, original_code, progress)
        except BaseException:
            failed = True
        close_outcome = await _settle_close(replacement.close if replacement is not None else None)
        if failed or close_outcome.error is not None or close_outcome.cancellation is not None:
            raise PanelProvisioningError("rollback_failed")

    async def _async_report_compensation_failure(
        self,
        state: _InstallState,
        original_code: str,
        compensation: _Settlement,
    ) -> None:
        retained_cleanup_pending = state.pending_retained_cleanup
        if (
            compensation.error is None
            or state.transaction_id is None
            or (
                state.journal_phase
                not in {
                    ProvisioningPhase.STAGED,
                    ProvisioningPhase.ACTIVATION_PENDING,
                    ProvisioningPhase.ACTIVATED,
                    ProvisioningPhase.VERIFYING,
                    ProvisioningPhase.ROLLBACK_PENDING,
                }
                and not retained_cleanup_pending
            )
        ):
            return
        compensation_code = (
            "cleanup_failed"
            if retained_cleanup_pending or state.journal_phase is ProvisioningPhase.STAGED
            else "rollback_failed"
        )
        await _settle(
            self._repair_reporter.async_report_rollback_failure(
                state.transaction_id,
                original_code=original_code,
                rollback_code=compensation_code,
            )
        )

    async def async_mark_pending_config_commit(
        self,
        transaction_id: UUID,
    ) -> None:
        """Persist the config-flow handoff boundary without clearing recovery."""
        if not _is_uuid4(transaction_id):
            raise PanelProvisioningError("commit_failed")
        async with self._lock:

            async def mark_pending() -> None:
                record = await self._journal.async_load()
                if (
                    isinstance(record, ProvisioningRecord)
                    and record.transaction_id == transaction_id
                    and record.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT
                ):
                    return
                if (
                    not isinstance(record, ProvisioningRecord)
                    or record.transaction_id != transaction_id
                    or record.phase is not ProvisioningPhase.VERIFYING
                ):
                    raise PanelProvisioningError("commit_failed")
                await self._journal.async_transition(
                    transaction_id,
                    ProvisioningPhase.PENDING_CONFIG_COMMIT,
                )

            outcome = await _settle(mark_pending())
            if outcome.cancellation is not None:
                raise outcome.cancellation from None
            if outcome.error is not None:
                raise PanelProvisioningError("commit_failed")

    async def async_complete_config_commit(
        self,
        transaction_id: UUID,
        *,
        subentry_id: str,
    ) -> None:
        """Clear the journal only after exact subentry creation is proven."""
        if not _is_uuid4(transaction_id):
            raise PanelProvisioningError("commit_failed")
        async with self._lock:

            async def complete_commit() -> None:
                await self._journal.async_complete_commit(
                    transaction_id,
                    subentry_id=subentry_id,
                )
                await self._repair_reporter.async_clear_rollback_failure(transaction_id)

            outcome = await _settle(complete_commit())
            if outcome.cancellation is not None:
                raise outcome.cancellation from None
            if outcome.error is not None:
                raise PanelProvisioningError("commit_failed")

    async def async_recover(
        self,
        progress: ProgressReporter = _noop_progress,
        *,
        expected_record: ProvisioningRecord | None = None,
        finalization: RetainedRollback | None = None,
        owner_check: Callable[[], None] | None = None,
        authorize: Callable[[ProvisioningRecord], Awaitable[None]] | None = None,
    ) -> bool:
        """Settle the one durable transaction before accepting new work."""
        async with self._lock:
            outcome = await _settle(
                self._async_recover_bounded(
                    progress,
                    expected_record=expected_record,
                    authorize=authorize,
                    finalization=finalization,
                    owner_check=owner_check,
                )
            )
            if outcome.cancellation is not None:
                raise outcome.cancellation from None
            if isinstance(outcome.error, _RecoveryDeferred):
                return False
            if outcome.error is not None:
                if isinstance(outcome.error, PanelProvisioningError):
                    raise PanelProvisioningError(outcome.error.code)
                if (
                    isinstance(outcome.error, ProvisioningJournalError)
                    and outcome.error.code == "journal_transaction_mismatch"
                ):
                    raise PanelProvisioningError("canary_record_changed")
                raise PanelProvisioningError("recovery_failed")
            return True

    async def _async_recover_bounded(
        self,
        progress: ProgressReporter,
        *,
        expected_record: ProvisioningRecord | None = None,
        finalization: RetainedRollback | None = None,
        owner_check: Callable[[], None] | None = None,
        authorize: Callable[[ProvisioningRecord], Awaitable[None]] | None = None,
    ) -> None:
        try:
            async with asyncio.timeout(RECOVERY_TIMEOUT_SECONDS):
                if expected_record is None:
                    await self._async_recover_current(progress)
                else:
                    await self._async_recover_expected(
                        expected_record, progress, authorize, finalization, owner_check
                    )
        except TimeoutError:
            raise PanelProvisioningError("rollback_deadline_exceeded") from None

    async def _async_recover_expected(
        self,
        expected: ProvisioningRecord,
        progress: ProgressReporter,
        authorize: Callable[[ProvisioningRecord], Awaitable[None]] | None,
        finalization: RetainedRollback | None,
        owner_check: Callable[[], None] | None,
    ) -> None:
        """Revalidate a queued worker's exact transaction under the operation lock."""
        if owner_check is None and self._bind_owner:
            owner_check = self._bind_owner(expected)
        current = await self._journal.async_load()
        if current is not None:
            if current != expected or finalization is not None:
                raise _RecoveryDeferred
            if authorize is not None:
                await authorize(current)
            await self._async_recover_record(current, progress, owner_check=owner_check)
            return
        retained = await self._journal.async_retained(expected.transaction_id)
        if (
            retained is None
            or retained.record != expected
            or retained.state != "finalizing"
            or (finalization is not None and retained != finalization)
        ):
            raise _RecoveryDeferred
        if retained.finalization_origin == "manual_address":
            raise PanelProvisioningError("canary_manual_action_required")
        if retained.finalization_origin is not None:
            raise PanelProvisioningError("ownerless_finalize_reauthentication_required")
        # Retained rows omit the password; finalization resolves fresh credentials
        # from their current pinned owner instead of using active-journal authority.
        await self._async_finalize(retained, owner_check=owner_check)

    async def _async_recover_current(
        self,
        progress: ProgressReporter,
    ) -> None:
        await _report(progress, ProvisioningProgressStage.RECOVERING)
        current = await self._journal.async_load()
        if (
            current is not None
            and current.last_error is not None
            and current.last_error.code == "canary_manual_action_required"
        ):
            raise PanelProvisioningError("canary_manual_action_required")
        ownerless_pending = False
        deferred: set[UUID] = set()
        for retained in await self._journal.async_retained_records():
            if retained.finalization_origin == "manual_address":
                deferred.add(retained.record.transaction_id)
                continue
            if self._retained_deferred is not None and self._retained_deferred(retained):
                if retained.state in {"finalizing", "restore_requested"}:
                    raise PanelProvisioningError(
                        "rollback_credentials_unavailable"
                        if retained.state == "restore_requested"
                        else "provisioning_recovery_required"
                    )
                deferred.add(retained.record.transaction_id)
                continue
            if retained.state == "finalizing":
                if retained.finalization_origin in {"ownerless_restored", "ownerless_unactivated"}:
                    # These markers need fresh flow authority. They must not
                    # consume credentials or obstruct another panel's journal.
                    ownerless_pending = True
                    continue
                await self._async_finalize(retained)
            elif retained.state == "restore_requested":
                check = self._retained_authorizer(retained)
                password = retained.compensation_password(current)
                if password is None:
                    password = await self._resolve_credential(retained.record.panel_request)
                current = await self._journal.async_begin_restore(
                    retained.record.transaction_id,
                    password,
                    expected=retained,
                    expected_active=current,
                    authorize=check,
                )
        record = await self._journal.async_load()
        if record != current:
            raise PanelProvisioningError("provisioning_recovery_required")
        if record is not None:
            if record.transaction_id in deferred:
                raise PanelProvisioningError(
                    "rollback_credentials_unavailable"
                    if record.operation
                    in {ProvisioningOperation.ROLLBACK, ProvisioningOperation.ONBOARDING_ROLLBACK}
                    else "provisioning_recovery_required"
                )
            await self._async_recover_record(record, progress)
        elif ownerless_pending:
            raise PanelProvisioningError("ownerless_finalize_reauthentication_required")

    def _retained_authorizer(
        self,
        retained: RetainedRollback,
        owner_check: Callable[[], None] | None = None,
    ) -> Callable[[], None]:
        if owner_check is None and self._bind_owner is not None:
            owner_check = self._bind_owner(retained.record)

        def authorize() -> None:
            self._assert_retained_not_deferred(retained.record, retained)
            if owner_check is not None:
                owner_check()

        return authorize

    def _assert_retained_not_deferred(
        self, record: ProvisioningRecord, retained: RetainedRollback
    ) -> None:
        if self._retained_deferred is not None and self._retained_deferred(retained):
            raise PanelProvisioningError(
                "rollback_credentials_unavailable"
                if record.operation
                in {ProvisioningOperation.ROLLBACK, ProvisioningOperation.ONBOARDING_ROLLBACK}
                or retained.state == "restore_requested"
                else "provisioning_recovery_required"
            )

    async def _async_assert_retained_not_deferred(
        self, record: ProvisioningRecord
    ) -> RetainedRollback | None:
        if self._retained_deferred is None:
            return None
        retained = await self._journal.async_retained(record.transaction_id)
        if retained is not None:
            self._assert_retained_not_deferred(record, retained)
            original = replace(
                record,
                operation=retained.record.operation,
                phase=retained.record.phase,
                last_error=retained.record.last_error,
                panel_request=replace(
                    record.panel_request, root_password=retained.record.panel_request.root_password
                ),
            )
            if original != retained.record:
                raise PanelProvisioningError("provisioning_recovery_required")
        return retained

    async def _async_recover_record(
        self,
        record: ProvisioningRecord,
        progress: ProgressReporter,
        *,
        host: str | None = None,
        password: str | None = None,
        owner_check: Callable[[], None] | None = None,
        expected: RetainedRollback | None = None,
    ) -> None:
        if not isinstance(record, ProvisioningRecord):
            raise PanelProvisioningError("recovery_failed")
        if (
            record.last_error is not None
            and record.last_error.code == "canary_manual_action_required"
        ):
            raise PanelProvisioningError("canary_manual_action_required")
        retirement: RetainedRollback | None = None
        guard: _RecoveryGuard | None = None
        if host is None and password is None:
            if self._recovery_authorizer is None:
                raise PanelProvisioningError("provisioning_recovery_required")
            if owner_check is None and self._bind_owner is not None:
                owner_check = self._bind_owner(record)
            await self._recovery_authorizer(record)
            retirement = await self._async_assert_retained_not_deferred(record)
            if expected is not None:
                if retirement is not None and retirement != expected:
                    raise PanelProvisioningError("canary_record_changed")
                retirement = expected

        def authorize_retirement() -> None:
            if retirement is not None:
                self._assert_retained_not_deferred(record, retirement)
            if owner_check is not None:
                owner_check()

        if retirement is not None:
            guard = _RecoveryGuard(self._journal, record, retirement, authorize_retirement)
            await guard.check()

        if record.phase is ProvisioningPhase.ROLLED_BACK:
            retained = (
                retirement
                if retirement is not None
                else await self._journal.async_retained(record.transaction_id)
            )
            verified = (
                retained is not None
                and retained.state == "restored"
                and retained.recovery_deployment_id is not None
            )
            await self._async_assert_retained_not_deferred(record)
            await self._journal.async_complete_rollback(
                record.transaction_id,
                verified=verified,
                expected=retirement,
                expected_active=record,
                authorize=authorize_retirement,
            )
            await self._repair_reporter.async_clear_rollback_failure(record.transaction_id)
            return
        if record.phase is ProvisioningPhase.COMMITTED:
            await self._journal.async_clear_committed(
                record.transaction_id,
                expected=retirement,
                expected_active=record,
                authorize=authorize_retirement,
            )
            await self._repair_reporter.async_clear_rollback_failure(record.transaction_id)
            return
        if record.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT:
            lookup = await self._transaction_lookup(record.transaction_id)
            if lookup.state is TransactionLookupState.FLOW_PENDING:
                return
            if lookup.state is TransactionLookupState.MATCHED and lookup.subentry_id is not None:
                await self._async_assert_retained_not_deferred(record)
                await self._journal.async_complete_commit(
                    record.transaction_id,
                    subentry_id=lookup.subentry_id,
                    expected=retirement,
                    expected_active=record,
                    authorize=authorize_retirement,
                )
                await self._repair_reporter.async_clear_rollback_failure(record.transaction_id)
                return

        request = record.panel_request
        # Failures caused by flow-supplied access are shown in that flow; they must
        # not replace the background runner's diagnosis of the recorded access.
        record_failures = host is None and password is None
        staged, snapshot = await self._async_recovery_artifacts(record, record_failures, guard)
        shell = await self._async_recovery_shell(record, host, password, record_failures, guard)
        observer: _HealthObserver | None = None
        primary: PanelProvisioningError | None = None
        cancellation: asyncio.CancelledError | None = None
        restore_started = False

        async def rollback(original_code: str) -> None:
            nonlocal restore_started
            restore_started = True
            await self._async_recovery_rollback(
                record,
                shell,
                snapshot,
                staged,
                original_code=original_code,
                password=password,
                guard=guard,
            )

        try:
            if shell.pinned_host_key() != request.public_key:
                raise PanelProvisioningError("panel_identity_mismatch")
            try:
                await shell.connect()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                raise PanelProvisioningError(recovery_connect_failure_code(error)) from None
            if record_failures:
                await self._async_assert_retained_not_deferred(record)
            if record.phase is ProvisioningPhase.STAGED:
                await self._operations.cleanup_staged(shell, staged)
                if record_failures:
                    await self._async_assert_retained_not_deferred(record)
                await self._journal.async_complete_cleanup(
                    record.transaction_id,
                    expected=retirement,
                    expected_active=record,
                    authorize=authorize_retirement,
                )
                await self._repair_reporter.async_clear_rollback_failure(record.transaction_id)
            elif (
                record.phase
                in {
                    ProvisioningPhase.ACTIVATION_PENDING,
                    ProvisioningPhase.ROLLBACK_PENDING,
                    ProvisioningPhase.PENDING_CONFIG_COMMIT,
                }
                or record.operation is ProvisioningOperation.UPDATE
            ):
                await rollback("recovery_interrupted")
            elif record.phase in {
                ProvisioningPhase.ACTIVATED,
                ProvisioningPhase.VERIFYING,
            }:
                lookup = await self._transaction_lookup(record.transaction_id)
                if lookup.state is TransactionLookupState.FLOW_ABORTED_OR_ABSENT:
                    await rollback("flow_aborted")
                else:
                    observer = self._health_observer_factory(record.panel_request.slug)
                    health_failed = False
                    try:
                        await observer.async_subscribe()

                        def mark_candidate_boundary() -> None:
                            observer.mark_activation_started(
                                record.staged_version,
                                record.transaction_id.hex,
                            )

                        await self._operations.restart_candidate(
                            shell,
                            staged,
                            on_service_stopped=mark_candidate_boundary,
                        )
                        await observer.async_wait(
                            record.staged_version,
                            self._health_timeout,
                        )
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        health_failed = True
                    if health_failed:
                        await rollback("health_failed")
                    else:
                        if record.phase is ProvisioningPhase.ACTIVATED:
                            record = await self._journal.async_transition(
                                record.transaction_id,
                                ProvisioningPhase.VERIFYING,
                            )
                            if guard:
                                guard.active = record
                        lookup = await self._transaction_lookup(record.transaction_id)
                        if lookup.state is TransactionLookupState.FLOW_ABORTED_OR_ABSENT:
                            await rollback("flow_aborted")
                        else:
                            record = await self._journal.async_transition(
                                record.transaction_id,
                                ProvisioningPhase.PENDING_CONFIG_COMMIT,
                            )
                            if (
                                lookup.state is TransactionLookupState.MATCHED
                                and lookup.subentry_id is not None
                            ):
                                await self._journal.async_complete_commit(
                                    record.transaction_id,
                                    subentry_id=lookup.subentry_id,
                                    expected=retirement,
                                    expected_active=record,
                                    authorize=authorize_retirement,
                                )
                                await self._repair_reporter.async_clear_rollback_failure(
                                    record.transaction_id
                                )
        except asyncio.CancelledError as error:
            cancellation = error
        except PanelProvisioningError as error:
            primary = (
                PanelProvisioningError(shell.refusal_code)
                if isinstance(shell, _GuardedShell) and shell.refusal_code
                else error
            )
        except Exception:
            primary = PanelProvisioningError(
                shell.refusal_code
                if isinstance(shell, _GuardedShell) and shell.refusal_code
                else "recovery_failed"
            )

        observer_outcome = await _settle_close(
            observer.async_close if observer is not None else None
        )
        shell_outcome = await _settle_close(shell.close)
        if cancellation is not None:
            raise cancellation from None
        if primary is not None:
            if (
                not restore_started
                and record_failures
                and not (isinstance(shell, _GuardedShell) and shell.refusal_code)
                and primary.code
                not in {
                    "provisioning_recovery_required",
                    "rollback_credentials_unavailable",
                    "canary_manual_action_required",
                }
            ):
                # Restore intent never became durable: record why, typed, so the
                # operator sees an actionable code instead of last_error: null.
                await self._async_record_recovery_failure(record, primary.code, guard)
            raise primary from None
        if observer_outcome.cancellation is not None:
            raise observer_outcome.cancellation from None
        if shell_outcome.cancellation is not None:
            raise shell_outcome.cancellation from None
        if observer_outcome.error is not None or shell_outcome.error is not None:
            raise PanelProvisioningError("recovery_failed")

    async def _async_recovery_artifacts(
        self, record: ProvisioningRecord, record_failures: bool, guard: _RecoveryGuard | None = None
    ) -> tuple[StagedRelease, PanelSnapshot]:
        """Rebuild the candidate and snapshot only from what the journal recorded.

        Never from the currently bundled payload, which may be a newer release.
        """
        request = record.panel_request
        try:
            staged = self._staged_release_factory(
                record.staged_version,
                record.transaction_id,
                request.selected_components,
            )
            if not _matching_staged(
                staged,
                record.staged_version,
                record.transaction_id,
                _canonical_components(request.selected_components),
            ):
                raise PanelProvisioningError("recovery_artifact_invalid")
            snapshot = self._snapshot_from_stored(record.prior_snapshot)
        except (PanelProvisioningError, PanelOpError, ValueError, TypeError):
            if record_failures:
                await self._async_record_recovery_failure(
                    record, "recovery_artifact_invalid", guard
                )
            raise PanelProvisioningError("recovery_artifact_invalid") from None
        return staged, snapshot

    async def _async_recovery_shell(
        self,
        record: ProvisioningRecord,
        host: str | None,
        password: str | None,
        record_failures: bool,
        guard: _RecoveryGuard | None = None,
    ) -> PanelShell:
        request = record.panel_request
        if record_failures:
            await self._async_assert_retained_not_deferred(record)
            if guard:
                await guard.check()
        try:
            connected = self._shell_factory(
                host if host is not None else request.host,
                password if password is not None else request.root_password,
                request.public_key,
            )
        except Exception as error:
            code = recovery_connect_failure_code(error)
            if record_failures:
                await self._async_record_recovery_failure(record, code, guard)
            raise PanelProvisioningError(code) from None
        if guard is not None:
            return _GuardedShell(connected, guard.check)
        if record_failures and self._retained_deferred is not None:

            async def check_recovery() -> None:
                await self._async_assert_retained_not_deferred(record)

            return _GuardedShell(connected, check_recovery)
        return connected

    async def _async_finish_verified_restore(
        self, record: ProvisioningRecord, host: str, password: str
    ) -> None:
        """Complete a rollback that crashed after durable verified-restore evidence.

        The panel already passed fresh restore verification, so it is not restored
        again: only the transaction-owned candidate is pruned before the journal is
        cleared, exactly as the interrupted rollback would have done.
        """
        staged, _snapshot = await self._async_recovery_artifacts(record, False)
        shell = await self._async_recovery_shell(record, host, password, False)
        primary: PanelProvisioningError | None = None
        try:
            if shell.pinned_host_key() != record.panel_request.public_key:
                raise PanelProvisioningError("panel_identity_mismatch")
            try:
                await shell.connect()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                raise PanelProvisioningError(recovery_connect_failure_code(error)) from None
            await self._operations.cleanup_staged(shell, staged)
            if record.prior_snapshot.layout is StoredPanelLayout.ABSENT:
                await self._journal.async_complete_absent_rollback(record.transaction_id)
            else:
                await self._journal.async_complete_rollback(record.transaction_id, verified=True)
            await self._repair_reporter.async_clear_rollback_failure(record.transaction_id)
        except PanelProvisioningError as error:
            primary = error
        except Exception:
            primary = PanelProvisioningError("cleanup_failed")
        closed = await _settle_close(shell.close)
        if closed.cancellation is not None:
            raise closed.cancellation from None
        if primary is not None:
            raise primary from None

    async def _async_record_recovery_failure(
        self, record: ProvisioningRecord, code: str, guard: _RecoveryGuard | None = None
    ) -> None:
        """Best-effort durable typed error; never changes phase, baseline or journal."""
        if code not in PROVISIONING_ERROR_CODES:
            code = "recovery_failed"
        await _settle(
            self._journal.async_record_error(
                record.transaction_id,
                StoredJournalError(stage="recovery", code=code),
                expected=guard.retained if guard else None,
                expected_active=record,
                authorize=guard.authorize if guard else None,
            )
        )

    async def _async_assert_ownerless_journal(
        self, expected: ProvisioningRecord
    ) -> RetainedRollback:
        current = await self._journal.async_load()
        retained = (
            await self._journal.async_retained(expected.transaction_id)
            if isinstance(expected, ProvisioningRecord)
            else None
        )
        if (
            current is None
            or not _same_journal_transaction(current, expected)
            or not ownerless_journal_recovery_allowed(current, retained)
            or retained is None
            or self._retained_owner_exists is None
            or await self._retained_owner_exists(retained)
            or (await self._transaction_lookup(current.transaction_id)).state
            is not TransactionLookupState.FLOW_ABORTED_OR_ABSENT
        ):
            raise PanelProvisioningError("ownerless_recovery_unavailable")
        return retained

    async def async_recover_ownerless_journal(
        self,
        expected: ProvisioningRecord,
        host: str,
        password: str,
        identity: HostIdentity,
    ) -> None:
        """Roll back one interrupted, ownerless onboarding journal with fresh authority.

        The operator's freshly entered address and password are used only after the
        panel proves the journal's pinned SSH identity. The outcome is the existing
        compensating rollback: a verified restore (or verified prior absence) or a
        durable typed failure. Nothing is finalized, skipped or erased here.
        """
        async with self._async_install_lock():
            await self._async_assert_ownerless_journal(expected)
            request = expected.panel_request
            proven = await self._identity_fetcher(host)
            if (
                identity.public_key != request.public_key
                or identity.fingerprint != request.fingerprint
                or proven != identity
            ):
                raise PanelProvisioningError("panel_identity_mismatch")
            retained = await self._async_assert_ownerless_journal(expected)
            current = await self._journal.async_load()
            if current is None:
                raise PanelProvisioningError("ownerless_recovery_unavailable")

            async def recover() -> None:
                async with asyncio.timeout(RECOVERY_TIMEOUT_SECONDS):
                    if (
                        retained.state == "restored"
                        and current.phase is ProvisioningPhase.ROLLBACK_PENDING
                    ):
                        await self._async_finish_verified_restore(current, host, password)
                    else:
                        await self._async_recover_record(
                            current, _noop_progress, host=host, password=password
                        )

            outcome = await _settle(recover())
            if outcome.cancellation is not None:
                raise outcome.cancellation from None
            if isinstance(outcome.error, TimeoutError):
                raise PanelProvisioningError("rollback_deadline_exceeded") from None
            if isinstance(outcome.error, PanelProvisioningError):
                raise PanelProvisioningError(outcome.error.code) from None
            if outcome.error is not None:
                raise PanelProvisioningError("recovery_failed") from None
            if await self._journal.async_load() is not None:
                raise PanelProvisioningError("recovery_failed")

    async def _async_recovery_rollback(
        self,
        record: ProvisioningRecord,
        shell: PanelShell,
        snapshot: PanelSnapshot,
        staged: StagedRelease,
        *,
        original_code: str,
        password: str | None = None,
        guard: _RecoveryGuard | None = None,
    ) -> None:
        current = record
        if current.prior_snapshot.baseline is not None:
            access = password if password is not None else current.panel_request.root_password
            error = StoredJournalError(stage="recovery", code=original_code)
            if guard is None:
                await self._journal.async_retained_state(
                    current.transaction_id, "restore_requested"
                )
                await self._journal.async_begin_restore(current.transaction_id, access)
                current = await self._journal.async_record_error(current.transaction_id, error)
            else:
                await self._journal.async_retained_state(
                    current.transaction_id,
                    "restore_requested",
                    expected=guard.retained,
                    expected_active=current,
                    authorize=guard.authorize,
                )
                guard.retained = replace(guard.retained, state="restore_requested")
                current = await self._journal.async_begin_restore(
                    current.transaction_id,
                    access,
                    expected=guard.retained,
                    expected_active=current,
                    authorize=guard.authorize,
                )
                current = await self._journal.async_record_error(
                    current.transaction_id,
                    error,
                    expected=guard.retained,
                    expected_active=current,
                    authorize=guard.authorize,
                )
                guard.active = current
        elif current.phase is not ProvisioningPhase.ROLLBACK_PENDING:
            current = await self._journal.async_transition(
                current.transaction_id,
                ProvisioningPhase.ROLLBACK_PENDING,
                last_error=StoredJournalError(
                    stage="recovery",
                    code=original_code,
                ),
            )
        failure_code: str | None = None
        try:
            async with asyncio.timeout(RECOVERY_TIMEOUT_SECONDS):
                if isinstance(shell, _GuardedShell):
                    await shell.prepare_rollback(current.panel_request.public_key)
                await self._async_restore_verified(current, shell, snapshot, staged, guard=guard)
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            failure_code = "rollback_deadline_exceeded"
        except PanelHealthError:
            failure_code = "rollback_health_failed"
        except PanelProvisioningError as error:
            if error.code in {"provisioning_recovery_required", "rollback_credentials_unavailable"}:
                raise
            failure_code = "rollback_failed"
        except Exception:
            if isinstance(shell, _GuardedShell) and shell.refusal_code is not None:
                raise PanelProvisioningError(shell.refusal_code) from None
            failure_code = "rollback_failed"
        if failure_code is not None:
            expected = guard.retained if guard else None
            authorize = guard.authorize if guard else None
            if expected is not None and expected.state == "restored":
                raise PanelProvisioningError(failure_code)
            await self._journal.async_retained_state(
                current.transaction_id,
                "rollback_failed",
                expected=expected,
                expected_active=current,
                authorize=authorize,
            )
            await self._journal.async_record_error(
                current.transaction_id,
                StoredJournalError(stage="rollback", code=failure_code),
                expected=replace(expected, state="rollback_failed") if expected else None,
                expected_active=current,
                authorize=authorize,
            )
            await _settle(
                self._repair_reporter.async_report_rollback_failure(
                    current.transaction_id,
                    original_code=original_code,
                    rollback_code=failure_code,
                )
            )
            raise PanelProvisioningError(failure_code)
        await self._repair_reporter.async_clear_rollback_failure(current.transaction_id)

    async def _async_restore_verified(
        self,
        record: ProvisioningRecord,
        shell: PanelShell,
        snapshot: PanelSnapshot,
        staged: StagedRelease,
        *,
        guard: _RecoveryGuard | None = None,
        before_step: Callable[[], Awaitable[None]] | None = None,
        mark_restored: Callable[[str | None], Awaitable[None]] | None = None,
        complete_restore: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        retirement = guard.retained if guard else None
        authorize_retirement = guard.authorize if guard else None

        if before_step is not None:
            await _settle_action_step(
                lambda: self._operations.rollback_snapshot(shell, snapshot, staged), before_step
            )
        else:
            await self._operations.rollback_snapshot(shell, snapshot, staged)
        if snapshot.layout is PanelLayout.ABSENT:
            if before_step is not None:
                await _settle_action_step(
                    lambda: self._operations.cleanup_staged(shell, staged), before_step
                )
            else:
                await self._operations.cleanup_staged(shell, staged)
            if mark_restored is not None and complete_restore is not None:
                await mark_restored(None)
                await complete_restore()
            else:
                if isinstance(shell, _GuardedShell):
                    await shell._admit()
                if retirement is None:
                    await self._journal.async_complete_absent_rollback(record.transaction_id)
                else:
                    await self._journal.async_complete_absent_rollback(
                        record.transaction_id,
                        expected=retirement,
                        expected_active=record,
                        authorize=authorize_retirement,
                    )
            return
        if snapshot.baseline is None or "bridge" not in snapshot.baseline.identities:
            raise PanelProvisioningError("baseline_incomplete")
        identity = snapshot.baseline.identities["bridge"]
        deployment_id = uuid4().hex
        observer = self._health_observer_factory(record.panel_request.slug)
        try:
            await observer.async_subscribe()

            def restart() -> Awaitable[None]:
                return self._operations.restart_restored(
                    shell,
                    snapshot,
                    deployment_id,
                    on_service_stopped=lambda: observer.mark_activation_started(
                        identity.version, deployment_id
                    ),
                )

            if before_step is not None:
                await _settle_action_step(restart, before_step)
            else:
                await restart()
            evidence = await observer.async_wait(identity.version, min(self._health_timeout, 90.0))
            verified = (
                evidence.agent_version == identity.version
                and evidence.deployment_id == deployment_id
                and evidence.panel == record.panel_request.slug
            )
            if not verified:
                raise PanelHealthError("panel_health_version_mismatch")
            # Durable evidence precedes candidate cleanup and journal removal.
            if mark_restored is not None:
                await mark_restored(deployment_id)
            else:
                if isinstance(shell, _GuardedShell):
                    await shell._admit()
                await self._journal.async_retained_state(
                    record.transaction_id,
                    "restored",
                    evidence=deployment_id,
                    expected=retirement,
                    expected_active=record,
                    authorize=authorize_retirement,
                )
                if guard is not None and retirement is not None:
                    guard.retained = retirement = replace(
                        retirement, state="restored", recovery_deployment_id=deployment_id
                    )
            if before_step is not None:
                await _settle_action_step(
                    lambda: self._operations.cleanup_staged(shell, staged), before_step
                )
            else:
                await self._operations.cleanup_staged(shell, staged)
            if complete_restore is not None:
                await complete_restore()
            else:
                if isinstance(shell, _GuardedShell):
                    await shell._admit()
                await self._journal.async_complete_rollback(
                    record.transaction_id,
                    verified=verified,
                    expected=retirement,
                    expected_active=record,
                    authorize=authorize_retirement,
                )
        finally:
            await _settle_close(observer.async_close)

    async def _resolve_credential(self, request: StoredPanelRequest) -> str:
        password = await self._credential_resolver(request) if self._credential_resolver else None
        if password is None:
            raise PanelProvisioningError("rollback_credentials_unavailable")
        return password

    async def async_rollback(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        authorize: Callable[[], None] | None = None,
    ) -> None:
        """Persist operator intent before asking the existing runner to execute it."""
        async with self._lock:
            current = await self._journal.async_load()
            if (
                current is not None
                and current.last_error is not None
                and current.last_error.code == "canary_manual_action_required"
            ):
                raise PanelProvisioningError("canary_manual_action_required")
            if current is not None and current.transaction_id != transaction_id:
                raise PanelProvisioningError("provisioning_recovery_required")
            retained = await self._journal.async_retained(transaction_id)
            if retained is None:
                raise PanelProvisioningError("baseline_incomplete")
            if expected is not None and retained != expected:
                raise PanelProvisioningError("canary_record_changed")
            check = self._retained_authorizer(retained, authorize)
            check()
            password = await self._resolve_credential(retained.record.panel_request)
            await self._journal.async_retained_state(
                transaction_id,
                "restore_requested",
                expected=retained,
                expected_active=current,
                authorize=check,
            )
            requested = replace(retained, state="restore_requested")
            active = await self._journal.async_begin_restore(
                transaction_id,
                password,
                expected=requested,
                expected_active=current,
                authorize=check,
            )

            # Keep the slot and execute only the named transaction. Other repairs are independent.
            async def recover_named() -> None:
                async with asyncio.timeout(RECOVERY_TIMEOUT_SECONDS):
                    await self._async_recover_record(
                        active, _noop_progress, owner_check=check, expected=requested
                    )

            outcome = await _settle(recover_named())
            if outcome.cancellation is not None:
                raise outcome.cancellation from None
            if isinstance(outcome.error, PanelProvisioningError):
                raise outcome.error
            if isinstance(outcome.error, TimeoutError):
                raise PanelProvisioningError("rollback_deadline_exceeded")
            if outcome.error is not None:
                raise PanelProvisioningError("recovery_failed")

    async def async_canary_at_address(
        self,
        operation: str,
        retained: RetainedRollback,
        host: str,
        password: str,
        authorize: Callable[[], None],
    ) -> None:
        """Run one explicit action at a fresh address without retargeting its record."""
        expected = retained
        active: ProvisioningRecord | None = None
        transaction = retained.record.transaction_id
        caller = asyncio.current_task()
        cancellation_count = caller.cancelling() if caller is not None else 0
        guarded: _GuardedShell | None = None

        def action_authorize() -> None:
            if caller is not None and caller.cancelling() > cancellation_count:
                raise asyncio.CancelledError
            authorize()

        async def check() -> None:
            row = await self._journal.async_retained(transaction)
            if row != expected:
                raise PanelProvisioningError("canary_record_changed")
            await self._journal.async_assert_action(expected, active, action_authorize)

        async def mark(state: str, evidence: str | None = None) -> None:
            nonlocal expected
            await check()
            await self._journal.async_retained_state(
                transaction,
                state,
                evidence=evidence,
                manual_finalize=state == "finalizing",
                expected=expected,
                expected_active=active,
                authorize=action_authorize,
            )
            expected = replace(
                expected,
                state=state,
                recovery_deployment_id=evidence or expected.recovery_deployment_id,
                finalization_origin="manual_address" if state == "finalizing" else None,
            )

        async def mark_restored(evidence: str | None) -> None:
            await mark("restored", evidence)

        async def complete_restore() -> None:
            nonlocal active
            await check()
            if expected.record.prior_snapshot.layout is StoredPanelLayout.ABSENT:
                await self._journal.async_complete_absent_rollback(
                    transaction,
                    expected=expected,
                    expected_active=active,
                    authorize=action_authorize,
                )
            else:
                await self._journal.async_complete_rollback(
                    transaction,
                    verified=True,
                    expected=expected,
                    expected_active=active,
                    authorize=action_authorize,
                )
            active = None

        async def run() -> None:
            nonlocal active, expected, guarded
            async with asyncio.timeout(RECOVERY_TIMEOUT_SECONDS):
                # A cached journal read may complete without yielding to an expired deadline.
                await asyncio.sleep(0)
                if operation == "rollback":
                    active = await self._journal.async_load()
                    if active is not None and not retained.matches_manual_restore(active):
                        raise PanelProvisioningError("canary_record_changed")
                await check()
                snapshot = retained.record.prior_snapshot
                if not _allows_address_action(retained, operation, resuming=active is not None):
                    raise PanelProvisioningError("canary_action_unavailable")
                try:
                    proven = await self._identity_fetcher(host)
                except Exception as error:
                    raise PanelProvisioningError(recovery_connect_failure_code(error)) from None
                if proven != HostIdentity(
                    retained.record.panel_request.public_key,
                    retained.record.panel_request.fingerprint,
                ):
                    raise PanelProvisioningError("panel_identity_mismatch")
                await check()
                guarded = _GuardedShell(
                    self._shell_factory(host, password, proven.public_key), check
                )
                shell = guarded
                try:
                    if shell.pinned_host_key() != proven.public_key:
                        raise PanelProvisioningError("panel_identity_mismatch")
                    await check()
                    try:
                        await shell.connect()
                    except Exception as error:
                        raise PanelProvisioningError(recovery_connect_failure_code(error)) from None
                    await check()
                    if operation == "finalize":
                        if retained.state != "finalizing":
                            await self._async_check_retirement(shell, retained, host)
                        if retained.finalization_origin is None:
                            await mark("finalizing")
                        await _settle_action_step(
                            lambda: self._operations.finalize_baseline(
                                shell, self._snapshot_from_stored(snapshot)
                            ),
                            check,
                        )
                        await check()
                        await self._journal.async_remove_retained(
                            transaction,
                            expected=expected,
                            expected_active=active,
                            authorize=action_authorize,
                        )
                    else:
                        staged, restored_snapshot = await self._async_recovery_artifacts(
                            retained.record, False
                        )
                        await _settle_action_step(
                            lambda: self._operations.verify_baseline(shell, restored_snapshot),
                            check,
                        )
                        await check()
                        if active is None:
                            active = await self._journal.async_begin_restore(
                                transaction,
                                password,
                                expected=expected,
                                authorize=action_authorize,
                                manual_action=True,
                            )
                            expected = replace(expected, state="restore_requested")
                        elif expected.state in {"soak", "armed"}:
                            # Interrupted between the manual marker and retained intent.
                            await mark("restore_requested")
                        elif expected.state == "restored":
                            # Never restart a verified predecessor. Absent restores and
                            # rolled_back records already completed candidate cleanup.
                            if (
                                snapshot.layout is not StoredPanelLayout.ABSENT
                                and active.phase is ProvisioningPhase.ROLLBACK_PENDING
                            ):
                                await _settle_action_step(
                                    lambda: self._operations.cleanup_staged(shell, staged),
                                    check,
                                )
                            await complete_restore()
                            return
                        await self._async_restore_verified(
                            active,
                            shell,
                            restored_snapshot,
                            staged,
                            before_step=check,
                            mark_restored=mark_restored,
                            complete_restore=complete_restore,
                        )
                finally:
                    closed = await _settle_close(shell.close)
                    if closed.error is not None:
                        raise PanelProvisioningError("cleanup_failed") from None
                    if closed.cancellation is not None:
                        raise closed.cancellation from None

        async with self._async_install_lock(fail_fast=True):
            try:
                await run()
            except Exception as error:
                if guarded is not None and guarded.refusal_code is not None:
                    raise PanelProvisioningError(guarded.refusal_code) from None
                if isinstance(error, TimeoutError):
                    raise PanelProvisioningError("rollback_deadline_exceeded") from None
                if isinstance(error, ProvisioningJournalError):
                    raise PanelProvisioningError("canary_record_changed") from None
                if isinstance(error, PanelProvisioningError):
                    raise
                raise PanelProvisioningError("recovery_failed") from None

    async def async_finalize(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        authorize: Callable[[], None] | None = None,
    ) -> None:
        """Explicit intentional loss of the rollback guarantee, with durable intent."""
        async with self._lock:
            if await self._journal.async_load() is not None:
                raise PanelProvisioningError("provisioning_recovery_required")
            retained = await self._journal.async_retained(transaction_id)
            if expected is not None and retained != expected:
                raise PanelProvisioningError("canary_record_changed")
            if retained is None:
                return
            if retained.finalization_origin == "manual_address":
                raise PanelProvisioningError("canary_manual_action_required")
            if retained.finalization_origin is not None:
                raise PanelProvisioningError("ownerless_finalize_reauthentication_required")
            if retained.state not in {"soak", "restored", "finalizing"}:
                raise PanelProvisioningError("canary_action_unavailable")
            await self._async_finalize(retained, owner_check=authorize)

    async def _async_check_retirement(
        self,
        shell: _GuardedShell,
        retained: RetainedRollback,
        host: str,
        *,
        verify_archive: bool = False,
    ) -> None:
        """Check before issuing any durable or remote deletion intent, never on replay."""
        baseline = retained.record.prior_snapshot.baseline
        if baseline is None:
            raise PanelProvisioningError("baseline_incomplete")
        try:
            await check_rollback_slot(shell, baseline)
            if verify_archive or any(
                identity.layout == "release_link" for identity in baseline.identities.values()
            ):
                await self._operations.verify_baseline(
                    shell, self._snapshot_from_stored(retained.record.prior_snapshot)
                )
        except PanelOpError:
            raise PanelProvisioningError("baseline_retirement_blocked") from None
        await self._async_check_other_captures(retained, host)
        await shell._admit()

    async def _async_check_other_captures(self, retained: RetainedRollback, host: str) -> None:
        request = retained.record.panel_request
        baseline = retained.record.prior_snapshot.baseline
        if baseline is None:
            raise PanelProvisioningError("baseline_incomplete")
        for other in await self._journal.async_retained_records():
            if other.record.transaction_id == retained.record.transaction_id:
                continue
            panel = other.record.panel_request
            capture = other.record.prior_snapshot.baseline
            if (
                panel.slug == request.slug
                or panel.public_key == request.public_key
                or panel.fingerprint == request.fingerprint
                or normalized_panel_host(panel.host)
                in {normalized_panel_host(host), normalized_panel_host(request.host)}
                or capture is None
                or capture.identifier == baseline.identifier
                or capture.digest == baseline.digest
            ):
                raise PanelProvisioningError("baseline_retirement_blocked")

    async def _async_assert_ownerless(self, expected: RetainedRollback) -> None:
        current = await self._journal.async_retained(expected.record.transaction_id)
        if (
            await self._journal.async_load() is not None
            or current != expected
            or not expected.ownerless_finalization_allowed
            or self._retained_owner_exists is None
            or await self._retained_owner_exists(expected)
        ):
            raise PanelProvisioningError("ownerless_recovery_unavailable")

    async def _async_assert_unactivated_ownerless(self, expected: RetainedRollback) -> None:
        current = await self._journal.async_retained(expected.record.transaction_id)
        if (
            await self._journal.async_load() is not None
            or current != expected
            or not expected.ownerless_unactivated_discard_allowed
            or self._retained_owner_exists is None
            or await self._retained_owner_exists(expected)
        ):
            raise PanelProvisioningError("ownerless_recovery_unavailable")

    async def _async_prove_unactivated_panel(
        self,
        shell: PanelShell,
        retained: RetainedRollback,
        *,
        password: str,
    ) -> None:
        record = retained.record
        secrets = _proof_secrets(record) + (password,)
        try:
            live = await self._operations.snapshot_panel(shell)
            observed = replace(self._snapshot_to_stored(live), baseline=None)
            expected = replace(record.prior_snapshot, baseline=None)
            if observed != expected:
                reason = _proof_reason(
                    "snapshot mismatch: " + (", ".join(_snapshot_differences(observed, expected)))
                )
                _LOGGER.warning("Unactivated baseline proof failed: %s", reason)
                raise PanelProvisioningError(
                    "unactivated_baseline_not_proven", storage_reason=reason
                )
            await self._operations.prove_unactivated_capture(
                shell,
                self._snapshot_from_stored(record.prior_snapshot),
                version=record.staged_version,
                transaction_id=record.transaction_id,
            )
        except PanelProvisioningError:
            raise
        except PanelOpError as error:
            reason = _probe_failure_reason(error, secrets)
            _LOGGER.warning("Unactivated baseline proof failed: %s", reason)
            raise PanelProvisioningError(
                "unactivated_baseline_not_proven", storage_reason=reason
            ) from None
        except (ValueError, TypeError) as error:
            reason = _proof_reason(f"snapshot unreadable: {type(error).__name__}")
            _LOGGER.warning("Unactivated baseline proof failed: %s", reason)
            raise PanelProvisioningError(
                "unactivated_baseline_not_proven", storage_reason=reason
            ) from None

    async def async_discard_unactivated_ownerless_baseline(
        self,
        expected: RetainedRollback,
        host: str,
        password: str,
        identity: HostIdentity,
    ) -> None:
        """Remove one armed pre-activation baseline after the panel proves it is unchanged.

        The journal was never saved or staged cleanup cleared it before
        activation. Cleanup is allowed only when a fresh
        read still matches that capture and the transaction's release directory is
        absent. A retry after the discard marker is durable skips the proof: the
        archive removal is idempotent.
        """
        async with self._async_install_lock():
            await self._async_assert_unactivated_ownerless(expected)
            request = expected.record.panel_request
            proven = await self._identity_fetcher(host)
            if (
                identity.public_key != request.public_key
                or identity.fingerprint != request.fingerprint
                or proven != identity
            ):
                raise PanelProvisioningError("panel_identity_mismatch")
            shell = self._shell_factory(host, password, request.public_key)
            try:
                if shell.pinned_host_key() != request.public_key:
                    raise PanelProvisioningError("panel_identity_mismatch")
                await shell.connect()
                await self._async_assert_unactivated_ownerless(expected)
                current = expected
                if current.state == "armed":
                    await self._async_prove_unactivated_panel(shell, current, password=password)
                    await self._async_assert_unactivated_ownerless(expected)
                    current = await self._journal.async_begin_ownerless_unactivated_discard(
                        expected
                    )
                    await self._async_assert_unactivated_ownerless(current)
                await self._operations.finalize_baseline(
                    shell, self._snapshot_from_stored(current.record.prior_snapshot)
                )
                await self._journal.async_remove_retained(
                    current.record.transaction_id, expected=current, expected_active=None
                )
                await self._repair_reporter.async_clear_rollback_failure(
                    current.record.transaction_id
                )
            finally:
                closed = await _settle_close(shell.close)
                if closed.cancellation is not None:
                    raise closed.cancellation from None

    async def async_finalize_ownerless_restored(
        self,
        expected: RetainedRollback,
        host: str,
        password: str,
        identity: HostIdentity,
    ) -> None:
        """Finalize one verified restore using only freshly authenticated flow authority."""
        async with self._async_install_lock():
            await self._async_assert_ownerless(expected)
            request = expected.record.panel_request
            proven = await self._identity_fetcher(host)
            if (
                identity.public_key != request.public_key
                or identity.fingerprint != request.fingerprint
                or proven != identity
            ):
                raise PanelProvisioningError("panel_identity_mismatch")
            shell = self._shell_factory(host, password, request.public_key)
            try:
                if shell.pinned_host_key() != request.public_key:
                    raise PanelProvisioningError("panel_identity_mismatch")
                await shell.connect()
                await self._async_assert_ownerless(expected)
                marked = await self._journal.async_begin_ownerless_finalize(expected)
                outcome = await _settle(self._async_finish_ownerless_finalize(shell, marked))
                if outcome.cancellation is not None:
                    raise outcome.cancellation from None
                if outcome.error is not None:
                    raise PanelProvisioningError("cleanup_failed") from None
            finally:
                closed = await _settle_close(shell.close)
                if closed.cancellation is not None:
                    raise closed.cancellation from None

    async def _async_finish_ownerless_finalize(
        self, shell: PanelShell, marked: RetainedRollback
    ) -> None:
        # A new owner or active journal must not inherit this flow's ephemeral password.
        await self._async_assert_ownerless(marked)
        await self._operations.finalize_baseline(
            shell, self._snapshot_from_stored(marked.record.prior_snapshot)
        )
        await self._journal.async_remove_retained(
            marked.record.transaction_id, expected=marked, expected_active=None
        )
        await self._repair_reporter.async_clear_rollback_failure(marked.record.transaction_id)

    async def _async_finalize(
        self, retained: RetainedRollback, *, owner_check: Callable[[], None] | None = None
    ) -> None:
        authorize = self._retained_authorizer(retained, owner_check)
        authorize()
        request = retained.record.panel_request
        password = await self._resolve_credential(request)

        async def check_finalization() -> None:
            await self._journal.async_assert_action(retained, None, authorize)

        await check_finalization()
        shell = _GuardedShell(
            self._shell_factory(request.host, password, request.public_key),
            check_finalization,
        )
        try:
            if shell.pinned_host_key() != request.public_key:
                raise PanelProvisioningError("panel_authentication_failed")
            await shell.connect()
            if retained.state != "finalizing":
                await self._async_check_retirement(shell, retained, request.host)
                await self._journal.async_retained_state(
                    retained.record.transaction_id,
                    "finalizing",
                    expected=retained,
                    expected_active=None,
                    authorize=authorize,
                )
                retained = replace(retained, state="finalizing")
                authorize = self._retained_authorizer(retained, authorize)
            await self._operations.finalize_baseline(
                shell, self._snapshot_from_stored(retained.record.prior_snapshot)
            )
            await shell._admit()
            await self._journal.async_remove_retained(
                retained.record.transaction_id,
                expected=retained,
                expected_active=None,
                authorize=authorize,
            )
        except Exception:
            if shell.refusal_code is not None:
                raise PanelProvisioningError(shell.refusal_code) from None
            raise
        finally:
            await _settle_close(shell.close)

    def _next_id(self) -> UUID:
        candidate = self._id_factory()
        if not _is_uuid4(candidate):
            raise PanelProvisioningError("invalid_provisioning_dependency")
        return candidate


def _allows_address_action(retained: RetainedRollback, operation: str, *, resuming: bool) -> bool:
    """Validate the retained state and evidence before probing a changed address."""
    record = retained.record
    snapshot = record.prior_snapshot
    baseline = snapshot.baseline
    if (
        record.phase is not ProvisioningPhase.STAGED
        or record.operation
        not in {
            ProvisioningOperation.INSTALL,
            ProvisioningOperation.UPGRADE,
            ProvisioningOperation.UPDATE,
        }
        or retained.finalization_origin not in {None, "manual_address"}
        or baseline is None
    ):
        return False

    evidence = retained.recovery_deployment_id
    if snapshot.layout is StoredPanelLayout.ABSENT:
        if baseline.identities or evidence is not None:
            return False
    else:
        bridge = baseline.identities.get("bridge")
        if bridge is None or (evidence is not None and evidence == bridge.deployment_id):
            return False
        if retained.state == "restored" and evidence is None:
            return False
    if retained.state in {"armed", "soak", "restore_requested"} and evidence is not None:
        return False

    if operation == "finalize":
        return (
            not resuming
            and retained.state in {"soak", "restored", "finalizing"}
            and not retained.ownerless_finalization_allowed
        )
    if operation == "rollback":
        return (
            retained.state == "soak"
            or retained.armed_update_address_restore_allowed
            or (resuming and retained.state in {"restore_requested", "restored"})
        )
    return False


async def _settle_action_step(
    operation: Callable[[], Awaitable[None]], before_step: Callable[[], Awaitable[None]]
) -> None:
    """Settle a dispatched action, then stop before any later cleanup on cancellation."""

    async def invoke() -> None:
        await before_step()
        await operation()

    task = asyncio.create_task(invoke())
    try:
        await asyncio.wait({task})
        task.result()
    except asyncio.CancelledError:
        # Initiate termination once, then let the helper fence its process before unlock.
        task.cancel()
        await _settle(task)
        raise


async def _settle(operation: Awaitable[Any]) -> _Settlement:
    """Settle cleanup despite caller cancellation and retain no raw detail."""
    task = asyncio.ensure_future(operation)
    cancellation: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError as error:
            cancellation = error
    failure: BaseException | None = None
    try:
        task.result()
    except BaseException as error:
        failure = error
    return _Settlement(error=failure, cancellation=cancellation)


async def _settle_close(
    operation: Callable[[], Awaitable[Any]] | None,
) -> _Settlement:
    if operation is None:
        return _Settlement(error=None, cancellation=None)
    try:
        return await _settle(operation())
    except asyncio.CancelledError as error:
        return _Settlement(error=None, cancellation=error)
    except BaseException as error:
        return _Settlement(error=error, cancellation=None)


def _required_primary_code(
    primary: PanelProvisioningError | None,
) -> str:
    if primary is None:
        raise RuntimeError("missing_primary_provisioning_error")
    return primary.code


def _is_uuid4(value: object) -> bool:
    return isinstance(value, UUID) and value.version == 4 and value.variant == RFC_4122


def _same_journal_transaction(current: ProvisioningRecord, expected: ProvisioningRecord) -> bool:
    """Compare the fields that define what the operator confirmed, not volatile ones.

    A newly recorded ``last_error`` (or the recorded credential) changing between
    selection and confirmation must not invalidate an otherwise identical journal.
    """
    if not isinstance(expected, ProvisioningRecord):
        return False
    mine, theirs = current.panel_request, expected.panel_request
    return (
        current.transaction_id == expected.transaction_id
        and current.operation is expected.operation
        and current.phase is expected.phase
        and current.setup_id == expected.setup_id
        and current.staged_version == expected.staged_version
        and current.prior_snapshot == expected.prior_snapshot
        and current.fleet_profile == expected.fleet_profile
        and mine.host == theirs.host
        and mine.public_key == theirs.public_key
        and mine.fingerprint == theirs.fingerprint
        and mine.slug == theirs.slug
        and mine.selected_components == theirs.selected_components
    )


def _canonical_components(selected_components: tuple[str, ...]) -> tuple[str, ...]:
    """Order journal-recorded components exactly as the staged DTO normalizes them."""
    chosen = set(selected_components)
    if len(chosen) != len(selected_components) or not chosen <= set(_CORE_COMPONENTS):
        return selected_components
    return tuple(component for component in _CORE_COMPONENTS if component in chosen)


def _matching_staged(
    staged: object,
    version: str,
    transaction_id: UUID,
    selected_components: tuple[str, ...],
) -> bool:
    return (
        isinstance(staged, StagedRelease)
        and staged.version == version
        and staged.transaction_id == transaction_id
        and staged.selected_components == selected_components
        and staged.release_target == f"/var/brilliant-mqtt/releases/{version}--{transaction_id.hex}"
    )


def stored_snapshot_from_panel(snapshot: PanelSnapshot) -> StoredPanelSnapshot:
    """Convert the concrete operational DTO into its durable journal twin."""
    if not isinstance(snapshot, PanelSnapshot):
        raise ValueError("invalid_panel_snapshot_adapter")

    def file(value: FileSnapshot) -> StoredFileSnapshot:
        return StoredFileSnapshot(content=value.content, mode=value.mode)

    def service(value: ServiceSnapshot) -> StoredServiceSnapshot:
        return StoredServiceSnapshot(
            unit_file=file(value.unit_file),
            enabled=value.enabled,
            active=value.active,
        )

    return StoredPanelSnapshot(
        layout=StoredPanelLayout(snapshot.layout.value),
        active_release_target=snapshot.active_release_target,
        environment_file=file(snapshot.environment_file),
        version_file=file(snapshot.version_file),
        bridge_service=service(snapshot.bridge_service),
        wifi_watchdog_service=service(snapshot.wifi_watchdog_service),
        bus_watchdog_service=service(snapshot.bus_watchdog_service),
        selected_components=snapshot.selected_components,
        baseline=snapshot.baseline,
    )


def panel_snapshot_from_stored(snapshot: StoredPanelSnapshot) -> PanelSnapshot:
    """Rebuild the exact operational DTO required by concrete rollback."""
    if not isinstance(snapshot, StoredPanelSnapshot):
        raise ValueError("invalid_panel_snapshot_adapter")

    def file(value: StoredFileSnapshot) -> FileSnapshot:
        return FileSnapshot(content=value.content, mode=value.mode)

    def service(value: StoredServiceSnapshot) -> ServiceSnapshot:
        return ServiceSnapshot(
            unit_file=file(value.unit_file),
            enabled=value.enabled,
            active=value.active,
        )

    return PanelSnapshot(
        layout=PanelLayout(snapshot.layout.value),
        active_release_target=snapshot.active_release_target,
        environment_file=file(snapshot.environment_file),
        version_file=file(snapshot.version_file),
        bridge_service=service(snapshot.bridge_service),
        wifi_watchdog_service=service(snapshot.wifi_watchdog_service),
        bus_watchdog_service=service(snapshot.bus_watchdog_service),
        selected_components=snapshot.selected_components,
        baseline=snapshot.baseline,
    )


def staged_release_from_journal(
    version: str,
    transaction_id: UUID,
    selected_components: tuple[str, ...],
) -> StagedRelease:
    """Reconstruct panel_ops' deterministic staged DTO after an HA restart."""
    return StagedRelease(
        version=version,
        transaction_id=transaction_id,
        release_target=(f"/var/brilliant-mqtt/releases/{version}--{transaction_id.hex}"),
        selected_components=selected_components,
    )


def _panel_data(
    request: PanelInstallRequest,
    identity: HostIdentity,
    transaction_id: UUID,
) -> CanonicalPanelData:
    components = {
        component: component in request.selected_components for component in _CORE_COMPONENTS
    }
    feature_overrides = _copy_json_mapping(request.feature_overrides)
    return CanonicalPanelData(
        MappingProxyType(
            {
                CONF_IDENTITY_FINGERPRINT: identity.fingerprint,
                CONF_SSH_HOST_KEY: identity.public_key,
                CONF_HOST: request.host,
                CONF_SSH_USERNAME: request.ssh_username,
                CONF_ROOT_PASSWORD: request.root_password,
                CONF_NAME: request.display_name,
                CONF_PANEL: request.slug,
                CONF_MANAGEMENT_ID: identity.fingerprint,
                CONF_COMPONENTS: components,
                CONF_FEATURE_OVERRIDES: dict(feature_overrides),
                CONF_MESH_PRIORITY: request.mesh_priority,
                **(
                    {CONF_HOT_POLL_SECONDS: request.hot_poll_seconds}
                    if request.hot_poll_seconds is not None
                    else {}
                ),
                **(
                    {CONF_RESYNC_SECONDS: request.resync_seconds}
                    if request.resync_seconds is not None
                    else {}
                ),
                CONF_PROVISIONING_TRANSACTION_ID: str(transaction_id),
                **({CONF_ALLOW_AARCH64: True} if request.allow_aarch64 else {}),
            }
        )
    )


async def _report(
    progress: ProgressReporter,
    stage: ProvisioningProgressStage,
    transaction_id: UUID | None = None,
    setup_id: UUID | None = None,
) -> None:
    async with asyncio.timeout(_PROGRESS_TIMEOUT_SECONDS):
        await progress(
            ProvisioningProgress(
                stage=stage,
                transaction_id=transaction_id,
                setup_id=setup_id,
            )
        )
