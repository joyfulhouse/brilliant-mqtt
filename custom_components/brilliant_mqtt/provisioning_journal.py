"""Durable, redaction-safe state for one in-flight panel provisioning operation."""

from __future__ import annotations

import asyncio
import base64
import binascii
import logging
import re
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Self
from uuid import RFC_4122, UUID

from homeassistant.core import HomeAssistant
from homeassistant.helpers.json import json_bytes
from homeassistant.helpers.storage import Store as HomeAssistantStore
from homeassistant.util import json as json_util
from homeassistant.util.json import json_loads

from .broker import BrokerKind
from .connection_state import ConnectionIntent, PanelOwner
from .release_identity import RollbackBaseline
from .shell import HostIdentity, PanelIdentityError, known_hosts_line

JOURNAL_STORAGE_VERSION = 1
JOURNAL_STORAGE_KEY = "brilliant_mqtt.provisioning"
_JOURNAL_COORDINATOR_KEY = "brilliant_mqtt.provisioning_journal.coordinator"
_STORE_LOAD_TIMEOUT_SECONDS = 30.0
_MISSING = object()
_LOGGER = logging.getLogger(__name__)

_MAX_SECRET_BYTES = 16 * 1024
_MAX_FILE_BYTES = 1024 * 1024
_MAX_PUBLIC_KEY_BYTES = 16 * 1024
_MAX_VERSION_BYTES = 128
_COMPONENT_ID = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_ERROR_TOKEN = re.compile(r"^[a-z][a-z0-9_]{0,127}$")
_PANEL_SLUG = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
_SSH_USERNAME = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_VERSION_PATTERN = r"[0-9A-Za-z][0-9A-Za-z._+-]{0,127}"
_VERSION = re.compile(rf"^{_VERSION_PATTERN}$")
_RELEASE_TARGET = re.compile(rf"^/var/brilliant-mqtt/releases/{_VERSION_PATTERN}--[0-9a-f]{{32}}$")


def _load_json_or_missing(path: str) -> object:
    return json_util.load_json(path, _MISSING)  # type: ignore[arg-type]


class Store(HomeAssistantStore[dict[str, Any]]):
    """Strict Store variant for safety-critical provisioning state."""

    async def async_load(self) -> dict[str, Any] | None:
        """Read exact on-disk state and fail closed on malformed storage."""
        raw: object = await self.hass.async_add_executor_job(
            _load_json_or_missing,
            self.path,
        )
        if raw is _MISSING:
            return None
        if (
            not isinstance(raw, dict)
            or frozenset(raw) != frozenset({"version", "minor_version", "key", "data"})
            or raw["version"] != self.version
            or raw["minor_version"] != self.minor_version
            or raw["key"] != self.key
            or not isinstance(raw["data"], dict)
        ):
            raise ValueError("invalid_provisioning_store_envelope")
        return raw["data"]

    async def async_save(self, data: dict[str, Any]) -> None:
        """Atomically write once and propagate serialization or I/O failures."""
        envelope = {
            "version": self.version,
            "minor_version": self.minor_version,
            "key": self.key,
            "data": data,
        }
        # Store.async_save logs and swallows WriteError. This protected primitive
        # retains Store's atomic/private encoding while preserving failure.
        await self._async_write_data(envelope)


_RECORD_KEYS = frozenset(
    {
        "transaction_id",
        "operation",
        "phase",
        "setup_id",
        "panel_request",
        "fleet_profile",
        "staged_version",
        "prior_snapshot",
        "started_at",
        "last_error",
    }
)
_PANEL_REQUEST_KEYS = frozenset(
    {
        "host",
        "ssh_username",
        "root_password",
        "public_key",
        "fingerprint",
        "slug",
        "selected_components",
    }
)
_FLEET_PROFILE_KEYS = frozenset(
    {
        "kind",
        "host",
        "port",
        "tls_enabled",
    }
)
_FILE_KEYS = frozenset({"content", "mode"})
_SERVICE_KEYS = frozenset({"unit_file", "enabled", "active"})
_SNAPSHOT_KEYS = frozenset(
    {
        "baseline",
        "layout",
        "active_release_target",
        "environment_file",
        "version_file",
        "bridge_service",
        "wifi_watchdog_service",
        "bus_watchdog_service",
        "selected_components",
    }
)
PROVISIONING_ERROR_CODES = frozenset(
    {
        "address_change_incomplete",
        "baseline_owner_mismatch",
        "duplicate_panel",
        "activation_failed",
        "cleanup_failed",
        "commit_failed",
        "health_failed",
        "health_subscribe_failed",
        "identity_failed",
        "panel_identity_mismatch",
        "ownerless_recovery_unavailable",
        "unactivated_baseline_not_proven",
        "ownerless_finalize_reauthentication_required",
        "inspection_failed",
        "invalid_panel_install_request",
        "invalid_provisioning_dependency",
        "journal_failed",
        "panel_authentication_failed",
        "preflight_failed",
        "progress_failed",
        "recovery_failed",
        "recovery_artifact_invalid",
        "recovery_connection_failed",
        "provisioning_recovery_required",
        "release_prepare_failed",
        "release_identity_blocked",
        "release_unchanged",
        "release_selection_conflict",
        "rollback_failed",
        "rollback_health_failed",
        "rollback_deadline_exceeded",
        "baseline_incomplete",
        "baseline_retained_finalize_first",
        "rollback_credentials_unavailable",
        "snapshot_failed",
        "snapshot_probe_failed",
        "service_crash_looping",
        "baseline_capture_interrupted",
        "stage_failed",
        "transaction_in_progress",
        "unsupported_panel_toolchain",
    }
)

_DIAGNOSTIC_ERROR_STAGES = frozenset(
    {
        "cleanup",
        "progress",
        "journal",
        "recovery",
        "identity",
        "authentication",
        "inspection",
        "release",
        "snapshot",
        "stage",
        "preflight",
        "health",
        "activation",
        "rollback",
    }
)
_DIAGNOSTIC_RECOVERY_CODES = frozenset({"recovery_interrupted", "flow_aborted"})

_ERROR_KEYS = frozenset({"stage", "code"})
_JOURNAL_ERROR_CODES = frozenset(
    {
        "address_change_incomplete",
        "baseline_owner_mismatch",
        "invalid_provisioning_journal",
        "invalid_journal_transition",
        "journal_load_failed",
        "journal_remove_failed",
        "journal_save_failed",
        "journal_transaction_in_progress",
        "journal_transaction_mismatch",
        "journal_transaction_missing",
        "rollback_verification_required",
        "subentry_creation_not_proven",
    }
)


class ProvisioningJournalError(ValueError):
    """One stable error code. A storage failure may chain a redacted cause."""

    __slots__ = ("code", "reason")

    def __init__(self, code: str, *, reason: str | None = None) -> None:
        if code not in _JOURNAL_ERROR_CODES:
            raise ValueError("invalid_provisioning_journal_error_code")
        self.code = code
        self.reason = _bounded_storage_reason(reason)
        super().__init__(code)

    def __repr__(self) -> str:
        if self.reason is None:
            return f"ProvisioningJournalError({self.code!r})"
        return f"ProvisioningJournalError({self.code!r}, reason={self.reason!r})"


class StorageFailure(Exception):
    """Redacted storage failure that is safe to chain and to log."""


_FINGERPRINT_TEXT = re.compile(r"SHA256:[A-Za-z0-9+/]{8,}={0,2}")
_SSH_KEY_TEXT = re.compile(r"ssh-(?:ed25519|rsa|dss|ecdsa)\s+\S+")
_IPV4_TEXT = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")


def _bounded_storage_reason(reason: str | None) -> str | None:
    if reason is None:
        return None
    if not isinstance(reason, str):
        return None
    cleaned = "".join(char if char.isprintable() else " " for char in reason)
    cleaned = " ".join(cleaned.split())
    if not cleaned:
        return None
    return cleaned[:180]


def _exception_text(err: BaseException) -> str:
    try:
        text = str(err)
    except Exception:
        text = ""
    if not text:
        return type(err).__name__
    return text


def _redact_text(text: str, secrets: tuple[str, ...]) -> str:
    redacted = text
    for secret in sorted((item for item in secrets if item), key=len, reverse=True):
        redacted = redacted.replace(secret, "[redacted]")
    redacted = _FINGERPRINT_TEXT.sub("[redacted]", redacted)
    redacted = _SSH_KEY_TEXT.sub("[redacted]", redacted)
    redacted = _IPV4_TEXT.sub("[redacted]", redacted)
    return redacted


def _storage_secrets(record: ProvisioningRecord) -> tuple[str, ...]:
    found = [
        record.panel_request.root_password,
        record.panel_request.host,
        record.panel_request.public_key,
        record.panel_request.fingerprint,
        record.fleet_profile.host,
    ]
    snapshot = record.prior_snapshot
    for blob in (
        snapshot.environment_file.content,
        snapshot.version_file.content,
        snapshot.bridge_service.unit_file.content,
        snapshot.wifi_watchdog_service.unit_file.content,
        snapshot.bus_watchdog_service.unit_file.content,
    ):
        if isinstance(blob, bytes) and blob:
            found.append(blob.decode("utf-8", "replace"))
    return tuple(item for item in found if isinstance(item, str) and item)


def _redacted_exception(err: BaseException, secrets: tuple[str, ...]) -> BaseException:
    message = _redact_text(_exception_text(err), secrets)
    prefix = f"{type(err).__name__}:"
    if type(err) is StorageFailure or message.startswith(prefix):
        summary = message
    else:
        summary = f"{prefix} {message}"
    summary = _bounded_storage_reason(summary) or type(err).__name__
    try:
        redacted: BaseException = type(err)(summary)
    except Exception:
        redacted = StorageFailure(summary)
    else:
        if any(secret and secret in f"{redacted}" for secret in secrets):
            redacted = StorageFailure(_redact_text(summary, secrets))
    redacted.__traceback__ = err.__traceback__
    return redacted


def _raise_storage_failure(
    coordinator: _JournalCoordinator,
    err: BaseException,
    secrets: tuple[str, ...],
    *,
    store: str,
) -> None:
    """Log one redacted storage failure and raise it as journal_save_failed."""
    redacted = _redacted_exception(err, secrets)
    rendered = _bounded_storage_reason(_redact_text(f"{redacted}", secrets)) or type(err).__name__
    _LOGGER.error(
        "Provisioning %s storage failed (%s): %s",
        store,
        type(err).__name__,
        rendered,
        exc_info=(type(redacted), redacted, redacted.__traceback__),
    )
    coordinator.last_storage_error = rendered
    error = ProvisioningJournalError("journal_save_failed", reason=rendered)
    error.__cause__ = redacted
    error.__suppress_context__ = True
    raise error


class ProvisioningOperation(StrEnum):
    """Provisioning mutations whose recovery shape is journaled."""

    INSTALL = "install"
    UPGRADE = "upgrade"
    UPDATE = "update"
    ROLLBACK = "rollback"
    ONBOARDING_ROLLBACK = "onboarding_rollback"


class ProvisioningPhase(StrEnum):
    """Exact durable provisioning phases."""

    STAGED = "staged"
    ACTIVATION_PENDING = "activation_pending"
    ACTIVATED = "activated"
    VERIFYING = "verifying"
    PENDING_CONFIG_COMMIT = "pending_config_commit"
    COMMITTED = "committed"
    ROLLBACK_PENDING = "rollback_pending"
    ROLLED_BACK = "rolled_back"


_TRANSITIONS: Mapping[ProvisioningPhase, frozenset[ProvisioningPhase]] = {
    ProvisioningPhase.STAGED: frozenset(
        {
            ProvisioningPhase.ACTIVATION_PENDING,
            ProvisioningPhase.ROLLBACK_PENDING,
        }
    ),
    ProvisioningPhase.ACTIVATION_PENDING: frozenset(
        {
            ProvisioningPhase.ACTIVATED,
            ProvisioningPhase.ROLLBACK_PENDING,
        }
    ),
    ProvisioningPhase.ACTIVATED: frozenset(
        {
            ProvisioningPhase.VERIFYING,
            ProvisioningPhase.ROLLBACK_PENDING,
        }
    ),
    ProvisioningPhase.VERIFYING: frozenset(
        {
            ProvisioningPhase.PENDING_CONFIG_COMMIT,
            ProvisioningPhase.ROLLBACK_PENDING,
        }
    ),
    ProvisioningPhase.PENDING_CONFIG_COMMIT: frozenset({ProvisioningPhase.ROLLBACK_PENDING}),
    ProvisioningPhase.COMMITTED: frozenset(),
    ProvisioningPhase.ROLLBACK_PENDING: frozenset(),
    ProvisioningPhase.ROLLED_BACK: frozenset(),
}


def _invalid() -> ProvisioningJournalError:
    return ProvisioningJournalError("invalid_provisioning_journal")


def _exact_keys(value: object, expected: frozenset[str]) -> Mapping[str, object]:
    if not isinstance(value, Mapping) or frozenset(value) != expected:
        raise _invalid()
    if any(not isinstance(key, str) for key in value):
        raise _invalid()
    return value


def _uuid4(value: object) -> UUID:
    parse_failed = False
    parsed: UUID | None = None
    try:
        parsed = value if isinstance(value, UUID) else UUID(str(value))
    except (AttributeError, TypeError, ValueError):
        parse_failed = True
    if parse_failed or parsed is None or parsed.version != 4 or parsed.variant != RFC_4122:
        raise _invalid()
    return parsed


def _utf8_text(value: object, *, maximum_bytes: int, allow_empty: bool = False) -> str:
    if not isinstance(value, str) or (not allow_empty and not value) or "\x00" in value:
        raise _invalid()
    encode_failed = False
    encoded = b""
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        encode_failed = True
    if encode_failed or len(encoded) > maximum_bytes:
        raise _invalid()
    return value


def _safe_ascii_text(value: object, *, maximum_bytes: int) -> str:
    text = _utf8_text(value, maximum_bytes=maximum_bytes)
    if not text.isascii() or not text.isprintable():
        raise _invalid()
    return text


def _secret_text(value: object) -> str:
    text = _utf8_text(value, maximum_bytes=_MAX_SECRET_BYTES)
    # Storage equality is against JSON's exact str. A str subclass can survive
    # validation and then fail, or disagree with, the HA JSON encoder.
    if type(text) is str:
        return text
    return str(text)


def _require_storage_round_trip(
    payload: Mapping[str, object],
    coordinator: _JournalCoordinator,
    secrets: tuple[str, ...],
    *,
    store: str,
) -> None:
    """Refuse a payload Home Assistant cannot write and read back unchanged.

    The disk check compares the loaded object with the original dict. A tuple,
    mapping proxy, or other encoder conversion would arm a baseline and then
    fail that check, so reject it before any write.
    """
    caught: BaseException | None = None
    decoded: object = _MISSING
    try:
        decoded = json_loads(json_bytes(payload))
    except (TypeError, ValueError) as err:
        caught = err
    if caught is not None or decoded is _MISSING or decoded != payload:
        if caught is None:
            caught = StorageFailure("json round-trip mismatch")
        _raise_storage_failure(coordinator, caught, secrets, store=store)


def _string(value: object) -> str:
    if not isinstance(value, str):
        raise _invalid()
    return value


def _optional_string(value: object) -> str | None:
    if value is None:
        return None
    return _string(value)


def _integer(value: object) -> int:
    if type(value) is not int:
        raise _invalid()
    return value


def _boolean(value: object) -> bool:
    if type(value) is not bool:
        raise _invalid()
    return value


def _components(value: object, *, allow_empty: bool = False) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)) or (not allow_empty and not value) or len(value) > 64:
        raise _invalid()
    normalized: list[str] = []
    for component_id in value:
        if not isinstance(component_id, str) or _COMPONENT_ID.fullmatch(component_id) is None:
            raise _invalid()
        normalized.append(component_id)
    result = tuple(normalized)
    if len(set(result)) != len(result):
        raise _invalid()
    return result


def _optional_bytes(value: object) -> bytes | None:
    if value is None:
        return None
    if type(value) is not bytes or len(value) > _MAX_FILE_BYTES:
        raise _invalid()
    return bytes(value)


def _encode_bytes(value: bytes | None) -> str | None:
    if value is None:
        return None
    return base64.b64encode(value).decode("ascii")


def _decode_bytes(value: object) -> bytes | None:
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > ((_MAX_FILE_BYTES + 2) // 3) * 4:
        raise _invalid()
    decode_failed = False
    decoded = b""
    try:
        decoded = base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError):
        decode_failed = True
    if decode_failed or len(decoded) > _MAX_FILE_BYTES or _encode_bytes(decoded) != value:
        raise _invalid()
    return decoded


@dataclass(frozen=True, slots=True)
class StoredJournalError:
    """Redacted error identity safe to retain across restart."""

    stage: str
    code: str

    def __post_init__(self) -> None:
        if (
            not isinstance(self.stage, str)
            or _ERROR_TOKEN.fullmatch(self.stage) is None
            or not isinstance(self.code, str)
            or _ERROR_TOKEN.fullmatch(self.code) is None
        ):
            raise _invalid()

    def _to_storage(self) -> dict[str, object]:
        return {"stage": self.stage, "code": self.code}

    @classmethod
    def _from_storage(cls, raw: object) -> Self:
        value = _exact_keys(raw, _ERROR_KEYS)
        return cls(stage=_string(value["stage"]), code=_string(value["code"]))


@dataclass(frozen=True, slots=True, repr=False)
class StoredPanelRequest:
    """Panel recovery inputs, including the temporary root credential."""

    host: str
    ssh_username: str
    root_password: str = field(repr=False)
    public_key: str = field(repr=False)
    fingerprint: str
    slug: str
    selected_components: tuple[str, ...]
    bound_owner: PanelOwner | None = None

    def __post_init__(self) -> None:
        public_key = _safe_ascii_text(
            self.public_key,
            maximum_bytes=_MAX_PUBLIC_KEY_BYTES,
        )
        fingerprint = _safe_ascii_text(self.fingerprint, maximum_bytes=128)
        identity_failed = False
        identity: HostIdentity | None = None
        try:
            identity = HostIdentity(public_key, fingerprint)
            known_hosts_line(self.host, identity.public_key)
        except (PanelIdentityError, TypeError, ValueError):
            identity_failed = True
        if identity_failed or identity is None:
            raise _invalid()
        if (
            not isinstance(self.ssh_username, str)
            or _SSH_USERNAME.fullmatch(self.ssh_username) is None
            or self.ssh_username != "root"
        ):
            raise _invalid()
        root_password = _secret_text(self.root_password)
        if not isinstance(self.slug, str) or _PANEL_SLUG.fullmatch(self.slug) is None:
            raise _invalid()
        if self.bound_owner is not None and (
            not isinstance(self.bound_owner, PanelOwner)
            or self.bound_owner.slug != self.slug
            or self.bound_owner.public_key != public_key
        ):
            raise _invalid()
        object.__setattr__(self, "root_password", root_password)
        object.__setattr__(self, "public_key", identity.public_key)
        object.__setattr__(self, "fingerprint", identity.fingerprint)
        object.__setattr__(self, "selected_components", _components(self.selected_components))

    def __repr__(self) -> str:
        return "StoredPanelRequest(<redacted>)"

    def _to_storage(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "host": self.host,
            "ssh_username": self.ssh_username,
            "root_password": self.root_password,
            "public_key": self.public_key,
            "fingerprint": self.fingerprint,
            "slug": self.slug,
            "selected_components": list(self.selected_components),
        }
        if self.bound_owner is not None:
            payload["bound_owner"] = self.bound_owner.to_storage()
        return payload

    @classmethod
    def _from_storage(cls, raw: object) -> Self:
        keys = _PANEL_REQUEST_KEYS
        if isinstance(raw, Mapping) and "bound_owner" in raw:
            keys |= {"bound_owner"}
        value = _exact_keys(raw, keys)
        return cls(
            host=_string(value["host"]),
            ssh_username=_string(value["ssh_username"]),
            root_password=_string(value["root_password"]),
            public_key=_string(value["public_key"]),
            fingerprint=_string(value["fingerprint"]),
            slug=_string(value["slug"]),
            selected_components=_components(value["selected_components"]),
            bound_owner=(
                None
                if "bound_owner" not in value
                else PanelOwner.from_storage(value["bound_owner"])
            ),
        )


@dataclass(frozen=True, slots=True, repr=False)
class StoredFleetProfile:
    """Non-secret broker identity needed to bind recovery to the fleet."""

    kind: BrokerKind
    host: str
    port: int
    tls_enabled: bool

    def __post_init__(self) -> None:
        if not isinstance(self.kind, BrokerKind):
            raise _invalid()
        raw_host = _string(self.host)
        host = _safe_ascii_text(raw_host.strip().lower(), maximum_bytes=253)
        if any(char.isspace() for char in host):
            raise _invalid()
        if type(self.port) is not int or not 1 <= self.port <= 65535:
            raise _invalid()
        if type(self.tls_enabled) is not bool:
            raise _invalid()
        object.__setattr__(self, "host", host)

    def __repr__(self) -> str:
        return "StoredFleetProfile(<redacted>)"

    def _to_storage(self) -> dict[str, object]:
        return {
            "kind": self.kind.value,
            "host": self.host,
            "port": self.port,
            "tls_enabled": self.tls_enabled,
        }

    @classmethod
    def _from_storage(cls, raw: object) -> Self:
        value = _exact_keys(raw, _FLEET_PROFILE_KEYS)
        raw_kind = _string(value["kind"])
        kind_failed = False
        kind: BrokerKind | None = None
        try:
            kind = BrokerKind(raw_kind)
        except ValueError:
            kind_failed = True
        if kind_failed or kind is None:
            raise _invalid()
        return cls(
            kind=kind,
            host=_string(value["host"]),
            port=_integer(value["port"]),
            tls_enabled=_boolean(value["tls_enabled"]),
        )


class StoredPanelLayout(StrEnum):
    """Panel installation layout captured before activation."""

    ABSENT = "absent"
    LEGACY_FIXED = "legacy_fixed"
    RELEASE_LINK = "release_link"


@dataclass(frozen=True, slots=True, repr=False)
class StoredFileSnapshot:
    """Exact optional owned-file bytes and permission mode."""

    content: bytes | None = field(repr=False)
    mode: int | None

    def __post_init__(self) -> None:
        content = _optional_bytes(self.content)
        if content is None:
            if self.mode is not None:
                raise _invalid()
        elif type(self.mode) is not int or not 0 <= self.mode <= 0o777:
            raise _invalid()
        object.__setattr__(self, "content", content)

    def __repr__(self) -> str:
        return "StoredFileSnapshot(<redacted>)"

    def _to_storage(self) -> dict[str, object]:
        return {
            "content": _encode_bytes(self.content),
            "mode": self.mode,
        }

    @classmethod
    def _from_storage(cls, raw: object) -> Self:
        value = _exact_keys(raw, _FILE_KEYS)
        raw_mode = value["mode"]
        if raw_mode is None:
            mode = None
        else:
            mode = _integer(raw_mode)
        return cls(
            content=_decode_bytes(value["content"]),
            mode=mode,
        )


@dataclass(frozen=True, slots=True, repr=False)
class StoredServiceSnapshot:
    """Exact owned unit file and its systemd state."""

    unit_file: StoredFileSnapshot = field(repr=False)
    enabled: bool
    active: bool

    def __post_init__(self) -> None:
        if not isinstance(self.unit_file, StoredFileSnapshot):
            raise _invalid()
        if type(self.enabled) is not bool or type(self.active) is not bool:
            raise _invalid()
        if self.unit_file.content is None and (self.enabled or self.active):
            raise _invalid()

    def __repr__(self) -> str:
        return "StoredServiceSnapshot(<redacted>)"

    def _to_storage(self) -> dict[str, object]:
        return {
            "unit_file": self.unit_file._to_storage(),
            "enabled": self.enabled,
            "active": self.active,
        }

    @classmethod
    def _from_storage(cls, raw: object) -> Self:
        value = _exact_keys(raw, _SERVICE_KEYS)
        return cls(
            unit_file=StoredFileSnapshot._from_storage(value["unit_file"]),
            enabled=_boolean(value["enabled"]),
            active=_boolean(value["active"]),
        )


@dataclass(frozen=True, slots=True, repr=False)
class StoredPanelSnapshot:
    """Exact core-owned panel state restored by a first-install or upgrade rollback."""

    layout: StoredPanelLayout
    active_release_target: str | None
    environment_file: StoredFileSnapshot = field(repr=False)
    version_file: StoredFileSnapshot = field(repr=False)
    bridge_service: StoredServiceSnapshot = field(repr=False)
    wifi_watchdog_service: StoredServiceSnapshot = field(repr=False)
    bus_watchdog_service: StoredServiceSnapshot = field(repr=False)
    selected_components: tuple[str, ...]
    baseline: RollbackBaseline | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.layout, StoredPanelLayout):
            raise _invalid()
        if not all(
            isinstance(snapshot, expected)
            for snapshot, expected in (
                (self.environment_file, StoredFileSnapshot),
                (self.version_file, StoredFileSnapshot),
                (self.bridge_service, StoredServiceSnapshot),
                (self.wifi_watchdog_service, StoredServiceSnapshot),
                (self.bus_watchdog_service, StoredServiceSnapshot),
            )
        ):
            raise _invalid()
        selected_components = _components(
            self.selected_components,
            allow_empty=True,
        )
        if self.layout is StoredPanelLayout.RELEASE_LINK:
            if (
                not isinstance(self.active_release_target, str)
                or _RELEASE_TARGET.fullmatch(self.active_release_target) is None
                or self.version_file.content is None
            ):
                raise _invalid()
        elif self.active_release_target is not None:
            raise _invalid()

        selected_from_units = tuple(
            component_id
            for component_id, service in (
                ("bridge", self.bridge_service),
                ("wifi_watchdog", self.wifi_watchdog_service),
                ("bus_watchdog", self.bus_watchdog_service),
            )
            if service.unit_file.content is not None
        )
        files_absent = (
            self.environment_file.content is None
            and self.version_file.content is None
            and not selected_from_units
        )
        if self.layout is StoredPanelLayout.ABSENT:
            if not files_absent or selected_components:
                raise _invalid()
        elif set(selected_components) != set(selected_from_units):
            raise _invalid()
        elif self.layout is StoredPanelLayout.RELEASE_LINK and (
            self.environment_file.content is None
            or self.bridge_service.unit_file.content is None
            or not selected_components
            or "bridge" not in selected_components
        ):
            raise _invalid()
        object.__setattr__(self, "selected_components", selected_components)

    def __repr__(self) -> str:
        return "StoredPanelSnapshot(<redacted>)"

    def _to_storage(self) -> dict[str, object]:
        return {
            "layout": self.layout.value,
            "active_release_target": self.active_release_target,
            "environment_file": self.environment_file._to_storage(),
            "version_file": self.version_file._to_storage(),
            "bridge_service": self.bridge_service._to_storage(),
            "wifi_watchdog_service": self.wifi_watchdog_service._to_storage(),
            "bus_watchdog_service": self.bus_watchdog_service._to_storage(),
            "selected_components": list(self.selected_components),
            "baseline": self.baseline.as_dict() if self.baseline is not None else None,
        }

    @classmethod
    def _from_storage(cls, raw: object) -> Self:
        if isinstance(raw, dict) and "baseline" not in raw:
            raw = {**raw, "baseline": None}
        value = _exact_keys(raw, _SNAPSHOT_KEYS)
        raw_layout = _string(value["layout"])
        layout_failed = False
        layout: StoredPanelLayout | None = None
        try:
            layout = StoredPanelLayout(raw_layout)
        except ValueError:
            layout_failed = True
        if layout_failed or layout is None:
            raise _invalid()
        return cls(
            layout=layout,
            active_release_target=_optional_string(value["active_release_target"]),
            environment_file=StoredFileSnapshot._from_storage(value["environment_file"]),
            version_file=StoredFileSnapshot._from_storage(value["version_file"]),
            bridge_service=StoredServiceSnapshot._from_storage(value["bridge_service"]),
            wifi_watchdog_service=StoredServiceSnapshot._from_storage(
                value["wifi_watchdog_service"]
            ),
            bus_watchdog_service=StoredServiceSnapshot._from_storage(value["bus_watchdog_service"]),
            selected_components=_components(
                value["selected_components"],
                allow_empty=True,
            ),
            baseline=(
                RollbackBaseline.from_dict(value["baseline"])
                if value["baseline"] is not None
                else None
            ),
        )


@dataclass(frozen=True, slots=True)
class ProvisioningRecord:
    """One immutable provisioning transaction and everything recovery requires."""

    transaction_id: UUID
    operation: ProvisioningOperation
    phase: ProvisioningPhase
    setup_id: UUID
    panel_request: StoredPanelRequest = field(repr=False)
    fleet_profile: StoredFleetProfile = field(repr=False)
    staged_version: str
    prior_snapshot: StoredPanelSnapshot = field(repr=False)
    started_at: datetime
    last_error: StoredJournalError | None

    def __post_init__(self) -> None:
        object.__setattr__(self, "transaction_id", _uuid4(self.transaction_id))
        object.__setattr__(self, "setup_id", _uuid4(self.setup_id))
        if not isinstance(self.operation, ProvisioningOperation):
            raise _invalid()
        if not isinstance(self.phase, ProvisioningPhase):
            raise _invalid()
        if not isinstance(self.panel_request, StoredPanelRequest):
            raise _invalid()
        if not isinstance(self.fleet_profile, StoredFleetProfile):
            raise _invalid()
        if (
            not isinstance(self.staged_version, str)
            or _VERSION.fullmatch(self.staged_version) is None
            or len(self.staged_version.encode("ascii")) > _MAX_VERSION_BYTES
        ):
            raise _invalid()
        if not isinstance(self.prior_snapshot, StoredPanelSnapshot):
            raise _invalid()
        if (
            not isinstance(self.started_at, datetime)
            or self.started_at.tzinfo is None
            or self.started_at.utcoffset() is None
        ):
            raise _invalid()
        datetime_failed = False
        normalized_started_at: datetime | None = None
        try:
            normalized_started_at = self.started_at.astimezone(UTC)
        except (OverflowError, ValueError):
            datetime_failed = True
        if datetime_failed or normalized_started_at is None:
            raise _invalid()
        if self.last_error is not None and not isinstance(self.last_error, StoredJournalError):
            raise _invalid()
        object.__setattr__(self, "started_at", normalized_started_at)

    def __repr__(self) -> str:
        return (
            "ProvisioningRecord("
            f"transaction_id={self.transaction_id!r}, "
            f"operation={self.operation.value!r}, "
            f"phase={self.phase.value!r})"
        )

    def _to_storage(self) -> dict[str, object]:
        return {
            "transaction_id": str(self.transaction_id),
            "operation": self.operation.value,
            "phase": self.phase.value,
            "setup_id": str(self.setup_id),
            "panel_request": self.panel_request._to_storage(),
            "fleet_profile": self.fleet_profile._to_storage(),
            "staged_version": self.staged_version,
            "prior_snapshot": self.prior_snapshot._to_storage(),
            "started_at": self.started_at.isoformat(),
            "last_error": (self.last_error._to_storage() if self.last_error is not None else None),
        }

    @classmethod
    def _from_storage(cls, raw: object) -> Self:
        value = _exact_keys(raw, _RECORD_KEYS)
        raw_operation = _string(value["operation"])
        raw_phase = _string(value["phase"])
        raw_started_at = _string(value["started_at"])
        parse_failed = False
        operation: ProvisioningOperation | None = None
        phase: ProvisioningPhase | None = None
        started_at: datetime | None = None
        try:
            operation = ProvisioningOperation(raw_operation)
            phase = ProvisioningPhase(raw_phase)
            started_at = datetime.fromisoformat(raw_started_at)
            if (
                started_at.tzinfo is None
                or started_at.utcoffset() is None
                or started_at.astimezone(UTC).isoformat() != raw_started_at
            ):
                raise ValueError
        except (OverflowError, TypeError, ValueError):
            parse_failed = True
        if parse_failed or operation is None or phase is None or started_at is None:
            raise _invalid()
        raw_last_error = value["last_error"]
        return cls(
            transaction_id=_uuid4(value["transaction_id"]),
            operation=operation,
            phase=phase,
            setup_id=_uuid4(value["setup_id"]),
            panel_request=StoredPanelRequest._from_storage(value["panel_request"]),
            fleet_profile=StoredFleetProfile._from_storage(value["fleet_profile"]),
            staged_version=_string(value["staged_version"]),
            prior_snapshot=StoredPanelSnapshot._from_storage(value["prior_snapshot"]),
            started_at=started_at,
            last_error=(
                None if raw_last_error is None else StoredJournalError._from_storage(raw_last_error)
            ),
        )


@dataclass(slots=True)
class _JournalCoordinator:
    """One in-process transaction view shared by every flow for this HA instance."""

    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    loaded: bool = False
    record: ProvisioningRecord | None = None
    intents: dict[str, ConnectionIntent] = field(default_factory=dict)
    last_storage_error: str | None = None


@dataclass(frozen=True, slots=True)
class _StorageSettlement:
    """One storage operation settled without losing caller cancellation."""

    result: object
    error: BaseException | None
    cancellation: asyncio.CancelledError | None


async def _async_settle_storage(
    hass: HomeAssistant,
    operation: Coroutine[Any, Any, object],
) -> _StorageSettlement:
    """Keep the journal lock until an executor-backed side effect has settled."""
    task = hass.async_create_task(
        operation,
        "brilliant_mqtt provisioning storage",
        eager_start=False,
    )
    cancellation: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            if cancellation is None:
                cancellation = error
            if task.done():
                break
        except BaseException:
            break
    result: object = None
    failure: BaseException | None = None
    try:
        result = task.result()
    except BaseException as error:
        failure = error
    return _StorageSettlement(
        result=result,
        error=failure,
        cancellation=cancellation,
    )


_RETAINED_STATES = frozenset(
    {
        "armed",
        "soak",
        "restore_requested",
        "restored",
        "finalizing",
        "rollback_failed",
    }
)
_CREDENTIAL_PLACEHOLDER = "resolve_from_panel_configuration"


@dataclass(frozen=True, slots=True, repr=False)
class RetainedRollback:
    """Passive recovery provenance; never persists the panel login credential."""

    record: ProvisioningRecord = field(repr=False)
    state: str = "armed"
    recovery_deployment_id: str | None = None
    finalization_origin: str | None = None
    recovery_record: ProvisioningRecord | None = field(default=None, repr=False)

    @property
    def resumable_scope(self) -> bool:
        """Only resume combinations the scoped rollback writer can produce."""
        recovery = self.recovery_record
        if recovery is None or recovery != replace(
            self.record,
            operation=ProvisioningOperation.ROLLBACK,
            phase=recovery.phase,
            last_error=recovery.last_error,
        ):
            return False
        pending = recovery.phase is ProvisioningPhase.ROLLBACK_PENDING
        if self.state in {"restore_requested", "rollback_failed"}:
            return pending and self.recovery_deployment_id is None
        if self.state != "restored":
            return False
        if recovery.prior_snapshot.layout is StoredPanelLayout.ABSENT:
            return pending and self.recovery_deployment_id is None
        return (
            pending or recovery.phase is ProvisioningPhase.ROLLED_BACK
        ) and self.recovery_deployment_id is not None

    def __post_init__(self) -> None:
        if self.state not in _RETAINED_STATES or self.record.prior_snapshot.baseline is None:
            raise _invalid()
        if self.finalization_origin is not None and (
            self.state != "finalizing"
            or self.finalization_origin not in {"ownerless_restored", "ownerless_unactivated"}
            or (
                self.finalization_origin == "ownerless_restored"
                and not self.ownerless_finalization_allowed
            )
            or (
                self.finalization_origin == "ownerless_unactivated"
                and not self.unactivated_discard_shape
            )
        ):
            raise _invalid()
        if (
            self.recovery_deployment_id is not None
            and re.fullmatch(
                r"[0-9a-f]{32}",
                self.recovery_deployment_id,
            )
            is None
        ):
            raise _invalid()
        object.__setattr__(
            self,
            "record",
            replace(
                self.record,
                panel_request=replace(
                    self.record.panel_request,
                    root_password=_CREDENTIAL_PLACEHOLDER,
                ),
            ),
        )
        if self.recovery_record is not None:
            recovery = self.recovery_record
            if (
                recovery.transaction_id != self.record.transaction_id
                or recovery.panel_request.public_key != self.record.panel_request.public_key
                or recovery.panel_request.slug != self.record.panel_request.slug
                or recovery.operation is not ProvisioningOperation.ROLLBACK
            ):
                raise _invalid()
            object.__setattr__(
                self,
                "recovery_record",
                replace(
                    recovery,
                    panel_request=replace(
                        recovery.panel_request, root_password=_CREDENTIAL_PLACEHOLDER
                    ),
                ),
            )

    def __repr__(self) -> str:
        return "RetainedRollback(<redacted>)"

    @property
    def unactivated_discard_shape(self) -> bool:
        """Onboarding captured a baseline and never left the pre-activation phase."""
        return (
            self.record.operation in {ProvisioningOperation.INSTALL, ProvisioningOperation.UPGRADE}
            and self.record.phase is ProvisioningPhase.STAGED
            and self.record.prior_snapshot.baseline is not None
            and self.recovery_deployment_id is None
        )

    @property
    def ownerless_unactivated_discard_allowed(self) -> bool:
        """An armed pre-activation baseline, or cleanup already marked for it."""
        if not self.unactivated_discard_shape:
            return False
        if self.state == "armed" and self.finalization_origin is None:
            return True
        return self.state == "finalizing" and self.finalization_origin == "ownerless_unactivated"

    @property
    def ownerless_finalization_allowed(self) -> bool:
        return (
            self.record.operation in {ProvisioningOperation.INSTALL, ProvisioningOperation.UPGRADE}
            and (
                self.state == "restored"
                or self.state == "finalizing"
                and self.finalization_origin == "ownerless_restored"
            )
            and (
                self.record.prior_snapshot.layout is StoredPanelLayout.ABSENT
                or self.recovery_deployment_id is not None
            )
        )

    def compensation_password(self, current: ProvisioningRecord | None) -> str | None:
        """Use only the matching active onboarding journal's temporary authority."""
        if current is None or self.record.operation not in {
            ProvisioningOperation.INSTALL,
            ProvisioningOperation.UPGRADE,
        }:
            return None
        if current.operation is ProvisioningOperation.ONBOARDING_ROLLBACK:
            if self.state not in {
                "restore_requested",
                "restored",
                "rollback_failed",
            } or current.phase not in {
                ProvisioningPhase.ROLLBACK_PENDING,
                ProvisioningPhase.ROLLED_BACK,
            }:
                return None
        elif (
            current.operation is not self.record.operation
            or self.state != "restore_requested"
            or current.phase in {ProvisioningPhase.COMMITTED, ProvisioningPhase.ROLLED_BACK}
        ):
            return None
        provenance = replace(
            current,
            operation=self.record.operation,
            phase=self.record.phase,
            last_error=self.record.last_error,
            panel_request=replace(current.panel_request, root_password=_CREDENTIAL_PLACEHOLDER),
        )
        if provenance != self.record:
            return None
        return current.panel_request.root_password

    def matches_active_rollback(self, current: ProvisioningRecord | None) -> bool:
        """Recognize already published named work by its complete passive provenance."""
        if (
            current is None
            or current.operation is not ProvisioningOperation.ROLLBACK
            or current.phase
            not in {ProvisioningPhase.ROLLBACK_PENDING, ProvisioningPhase.ROLLED_BACK}
            or self.state != "restore_requested"
            or self.recovery_record is not None
            or self.record.panel_request.bound_owner is None
        ):
            return False
        return (
            replace(
                current,
                operation=self.record.operation,
                phase=self.record.phase,
                last_error=self.record.last_error,
                panel_request=replace(
                    current.panel_request, root_password=self.record.panel_request.root_password
                ),
            )
            == self.record
        )

    def _to_storage(self) -> dict[str, object]:
        record = self.record._to_storage()
        request = self.record.panel_request._to_storage()
        del request["root_password"]
        record["panel_request"] = request
        payload: dict[str, object] = {
            "record": record,
            "state": self.state,
            "recovery_deployment_id": self.recovery_deployment_id,
        }
        if self.finalization_origin is not None:
            payload["finalization_origin"] = self.finalization_origin
        if self.recovery_record is not None:
            recovery = self.recovery_record._to_storage()
            request = self.recovery_record.panel_request._to_storage()
            del request["root_password"]
            recovery["panel_request"] = request
            payload["recovery_record"] = recovery
        return payload

    @classmethod
    def _from_storage(cls, raw: object) -> RetainedRollback:
        keys = frozenset({"record", "state", "recovery_deployment_id"})
        if isinstance(raw, Mapping) and "finalization_origin" in raw:
            keys |= {"finalization_origin"}
        if isinstance(raw, Mapping) and "recovery_record" in raw:
            keys |= {"recovery_record"}
        value = _exact_keys(raw, keys)
        record = dict(_exact_keys(value["record"], _RECORD_KEYS))
        request_keys = _PANEL_REQUEST_KEYS - {"root_password"}
        if (
            isinstance(record["panel_request"], Mapping)
            and "bound_owner" in record["panel_request"]
        ):
            request_keys |= {"bound_owner"}
        request = dict(_exact_keys(record["panel_request"], request_keys))
        request["root_password"] = _CREDENTIAL_PLACEHOLDER
        record["panel_request"] = request
        recovery = None
        if "recovery_record" in value:
            recovery_raw = dict(_exact_keys(value["recovery_record"], _RECORD_KEYS))
            recovery_request = dict(_exact_keys(recovery_raw["panel_request"], request_keys))
            recovery_request["root_password"] = _CREDENTIAL_PLACEHOLDER
            recovery_raw["panel_request"] = recovery_request
            recovery = ProvisioningRecord._from_storage(recovery_raw)
        return cls(
            ProvisioningRecord._from_storage(record),
            _string(value["state"]),
            _optional_string(value["recovery_deployment_id"]),
            _optional_string(value.get("finalization_origin")),
            recovery,
        )


_OWNERLESS_JOURNAL_OPERATIONS = frozenset(
    {
        ProvisioningOperation.INSTALL,
        ProvisioningOperation.UPGRADE,
        ProvisioningOperation.ONBOARDING_ROLLBACK,
    }
)
_OWNERLESS_JOURNAL_PHASES = frozenset(
    {
        ProvisioningPhase.STAGED,
        ProvisioningPhase.ACTIVATION_PENDING,
        ProvisioningPhase.ACTIVATED,
        ProvisioningPhase.VERIFYING,
        ProvisioningPhase.PENDING_CONFIG_COMMIT,
        ProvisioningPhase.ROLLBACK_PENDING,
        ProvisioningPhase.ROLLED_BACK,
    }
)
_OWNERLESS_JOURNAL_RETAINED_STATES = frozenset({"armed", "restore_requested", "rollback_failed"})


def ownerless_journal_recovery_allowed(
    record: ProvisioningRecord | None, retained: RetainedRollback | None
) -> bool:
    """Whether fresh flow authority may drive compensating rollback of this journal.

    Only an interrupted onboarding (install/upgrade, or its own compensation) whose
    rollback guarantee is still armed or unsettled qualifies. Commit, soak, explicit
    owner rollback, and managed updates never do; ownership is checked separately.
    A rollback that crashed after durably recording a *verified* restore (and before
    clearing its journal) also qualifies, so it can be completed without restoring
    again.
    """
    if record is None or retained is None:
        return False
    settled_state = (
        retained.state in _OWNERLESS_JOURNAL_RETAINED_STATES
        and record.phase is not ProvisioningPhase.ROLLED_BACK
    ) or (
        retained.state == "restored"
        and record.phase in {ProvisioningPhase.ROLLBACK_PENDING, ProvisioningPhase.ROLLED_BACK}
        and (
            record.prior_snapshot.layout is StoredPanelLayout.ABSENT
            or retained.recovery_deployment_id is not None
        )
    )
    return (
        settled_state
        and record.operation in _OWNERLESS_JOURNAL_OPERATIONS
        and record.phase in _OWNERLESS_JOURNAL_PHASES
        and retained.record.transaction_id == record.transaction_id
        and retained.record.operation
        in {ProvisioningOperation.INSTALL, ProvisioningOperation.UPGRADE}
        and retained.record.panel_request.public_key == record.panel_request.public_key
        and retained.record.panel_request.fingerprint == record.panel_request.fingerprint
        and retained.finalization_origin is None
    )


class ProvisioningJournal:
    """Serialize one provisioning transaction before every observable phase change."""

    __slots__ = ("_coordinator", "_hass", "_store", "_retained_store")

    def __init__(self, hass: HomeAssistant) -> None:
        self._hass = hass
        self._store: Store = Store(
            hass,
            JOURNAL_STORAGE_VERSION,
            JOURNAL_STORAGE_KEY,
            atomic_writes=True,
            private=True,
        )
        self._retained_store: Store | None = None
        coordinator = hass.data.setdefault(
            _JOURNAL_COORDINATOR_KEY,
            _JournalCoordinator(),
        )
        if not isinstance(coordinator, _JournalCoordinator):
            raise RuntimeError("invalid_provisioning_journal_coordinator")
        self._coordinator = coordinator

    async def async_load(self) -> ProvisioningRecord | None:
        """Load and strictly validate the single durable transaction."""
        async with self._coordinator.lock:
            await self._async_reload()
            return self._coordinator.record

    async def async_create(self, record: ProvisioningRecord) -> ProvisioningRecord:
        """Persist a new staged transaction, refusing concurrent provisioning."""
        if (
            not isinstance(record, ProvisioningRecord)
            or record.phase is not ProvisioningPhase.STAGED
        ):
            raise ProvisioningJournalError("invalid_journal_transition")
        async with self._coordinator.lock:
            await self._async_reload()
            if self._coordinator.record is not None:
                raise ProvisioningJournalError("journal_transaction_in_progress")
            # Prove the active journal can round-trip before any retained arm.
            _require_storage_round_trip(
                {"record": record._to_storage()},
                self._coordinator,
                _storage_secrets(record),
                store="journal",
            )
            if record.prior_snapshot.baseline is not None:
                await self._async_arm(record)
            # A panel capture already exists. Keep its durable owner even if
            # the journal save fails; only verified panel retirement may drop it.
            await self._async_save(record)
            return record

    async def async_connection_intents(self) -> tuple[ConnectionIntent, ...]:
        """Read pending evidence without applying or retiring it."""
        async with self._coordinator.lock:
            await self._async_reload()
            return tuple(self._coordinator.intents.values())

    async def async_assert_connection_available(
        self, *, owner: PanelOwner | None = None, request: StoredPanelRequest | None = None
    ) -> None:
        for intent in await self.async_connection_intents():
            if (
                owner is not None
                and (
                    (owner.entry_id, owner.subentry_id)
                    == (intent.owner.entry_id, intent.owner.subentry_id)
                    or (
                        owner.slug == intent.owner.slug
                        and owner.public_key == intent.owner.public_key
                    )
                )
                or request is not None
                and (
                    request.slug == intent.owner.slug
                    or request.public_key == intent.owner.public_key
                )
            ):
                raise ProvisioningJournalError("address_change_incomplete")

    async def _async_save_envelope(
        self, record: ProvisioningRecord | None, intents: dict[str, ConnectionIntent]
    ) -> None:
        payload: dict[str, Any] = {
            "record": None if record is None else record._to_storage(),
            "connection_intents": {key: item.to_storage() for key, item in intents.items()},
        }
        outcome = await _async_settle_storage(self._hass, self._store.async_save(payload))
        verified = await _async_settle_storage(self._hass, self._store.async_load())
        cancellation = outcome.cancellation or verified.cancellation
        if outcome.error is not None or verified.error is not None or verified.result != payload:
            if cancellation is not None:
                raise cancellation
            raise ProvisioningJournalError("journal_save_failed")
        self._coordinator.record = record
        self._coordinator.intents = intents
        self._coordinator.loaded = True
        if cancellation is not None:
            raise cancellation

    async def async_begin_connection_change(self, intent: ConnectionIntent) -> None:
        async with self._coordinator.lock:
            await self._async_reload()
            intents = dict(self._coordinator.intents)
            for key, current in tuple(intents.items()):
                if current.owner == intent.owner:
                    del intents[key]
                elif (
                    current.owner.slug == intent.owner.slug
                    or current.owner.public_key == intent.owner.public_key
                ):
                    raise ProvisioningJournalError("baseline_owner_mismatch")
            intents[intent.commit_id] = intent
            await self._async_save_envelope(self._coordinator.record, intents)

    async def async_retarget_connection(self, intent: ConnectionIntent) -> None:
        """Retarget only matching records, retaining all phase and snapshot evidence."""
        async with self._coordinator.lock:
            await self._async_reload()
            if self._coordinator.intents.get(intent.commit_id) != intent:
                raise ProvisioningJournalError("address_change_incomplete")
            target = intent.proposed

            def retarget(record: ProvisioningRecord) -> ProvisioningRecord:
                request = record.panel_request
                if (
                    request.slug != intent.owner.slug
                    or request.public_key != intent.owner.public_key
                ):
                    return record
                if request.bound_owner is not None and request.bound_owner != intent.owner:
                    raise ProvisioningJournalError("baseline_owner_mismatch")
                return replace(
                    record,
                    panel_request=replace(
                        request,
                        host=target.host,
                        ssh_username=target.username,
                        root_password=target.password,
                    ),
                )

            active = self._coordinator.record
            if active is not None and (updated := retarget(active)) != active:
                await self._async_save(updated)
            retained = await self._async_retained_load()
            changed = {
                key: replace(
                    row,
                    record=retarget(row.record),
                    recovery_record=None
                    if row.recovery_record is None
                    else retarget(row.recovery_record),
                )
                for key, row in retained.items()
            }
            if changed != retained:
                await self._async_retained_save(changed)

    async def async_finish_connection_change(
        self,
        intent: ConnectionIntent,
        *,
        validate_owner: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        async with self._coordinator.lock:
            await self._async_reload()
            if self._coordinator.intents.get(intent.commit_id) != intent:
                raise ProvisioningJournalError("address_change_incomplete")
            records = await self._async_retained_load()
            active = self._coordinator.record
            candidates = [row.record for row in records.values()]
            candidates.extend(
                row.recovery_record for row in records.values() if row.recovery_record is not None
            )
            if active is not None:
                candidates.append(active)
            matching_active = (
                str(active.transaction_id)
                if active is not None and active.panel_request.public_key == intent.owner.public_key
                else None
            )
            matching_retained = tuple(
                sorted(
                    str(row.record.transaction_id)
                    for row in records.values()
                    if row.record.panel_request.public_key == intent.owner.public_key
                )
            )
            if (
                matching_active != intent.active_transaction
                or matching_retained != intent.retained_transactions
                or set(intent.transactions)
                != {
                    str(record.transaction_id)
                    for record in candidates
                    if record.panel_request.public_key == intent.owner.public_key
                }
            ):
                raise ProvisioningJournalError("address_change_incomplete")
            for record in candidates:
                request = record.panel_request
                if (
                    request.slug == intent.owner.slug
                    and request.public_key == intent.owner.public_key
                ):
                    if (
                        request.host != intent.proposed.host
                        or request.ssh_username != intent.proposed.username
                    ):
                        raise ProvisioningJournalError("address_change_incomplete")
                    if record is active and request.root_password != intent.proposed.password:
                        raise ProvisioningJournalError("address_change_incomplete")
            intents = dict(self._coordinator.intents)
            del intents[intent.commit_id]
            if validate_owner is not None:
                await validate_owner()
            original_intents = dict(self._coordinator.intents)
            try:
                if active is None and not intents:
                    self._coordinator.intents = intents
                    await self._async_remove()
                else:
                    await self._async_save_envelope(active, intents)
            except asyncio.CancelledError:
                verified = await _async_settle_storage(self._hass, self._store.async_load())
                expected: dict[str, Any] | None = None
                if active is not None or intents:
                    expected = {
                        "record": None if active is None else active._to_storage(),
                        "connection_intents": {
                            key: item.to_storage() for key, item in intents.items()
                        },
                    }
                proven = verified.error is None and verified.result == expected
                if proven and validate_owner is not None:
                    try:
                        await validate_owner()
                    except BaseException:
                        proven = False
                if not proven:
                    await self._async_save_envelope(active, original_intents)
                raise
            except Exception:
                await self._async_save_envelope(active, original_intents)
                raise
            if validate_owner is not None:
                try:
                    await validate_owner()
                except BaseException:
                    intents[intent.commit_id] = intent
                    await self._async_save_envelope(active, intents)
                    raise

    async def _async_retained_load(self) -> dict[str, RetainedRollback]:
        failed = False
        result: dict[str, RetainedRollback] = {}
        try:
            async with asyncio.timeout(_STORE_LOAD_TIMEOUT_SECONDS):
                raw = await self._retained_storage().async_load()
            if raw is None:
                return result
            value = _exact_keys(raw, frozenset({"records"}))["records"]
            if not isinstance(value, dict) or len(value) > 256:
                raise _invalid()
            for key, item in value.items():
                parsed = RetainedRollback._from_storage(item)
                if key != str(parsed.record.transaction_id):
                    raise _invalid()
                result[key] = parsed
        except Exception:
            failed = True
        if failed:
            raise ProvisioningJournalError("journal_load_failed")
        return result

    async def _async_retained_save(
        self,
        records: dict[str, RetainedRollback],
        *,
        secrets: tuple[str, ...] = (),
    ) -> None:
        payload = {"records": {key: record._to_storage() for key, record in records.items()}}
        known = secrets + tuple(
            secret for record in records.values() for secret in _storage_secrets(record.record)
        )
        _require_storage_round_trip(payload, self._coordinator, known, store="retained")
        outcome = await _async_settle_storage(
            self._hass, self._retained_storage().async_save(payload)
        )
        verified = await _async_settle_storage(self._hass, self._retained_storage().async_load())
        failure = outcome.error if outcome.error is not None else verified.error
        mismatch = verified.error is None and verified.result != payload
        cancellation = outcome.cancellation or verified.cancellation
        del outcome, verified, payload
        if cancellation is not None:
            raise cancellation from None
        if failure is not None or mismatch:
            if failure is None:
                failure = StorageFailure("read-back did not match the written retained record")
            _raise_storage_failure(self._coordinator, failure, known, store="retained")

    def _retained_storage(self) -> Store:
        if self._retained_store is None:
            self._retained_store = Store(
                self._hass, 1, JOURNAL_STORAGE_KEY + ".retained", atomic_writes=True, private=True
            )
        return self._retained_store

    async def _async_arm(self, record: ProvisioningRecord) -> None:
        """Persist a new armed baseline without retiring an existing capture."""
        records = await self._async_retained_load()
        key = str(record.transaction_id)
        proposed = RetainedRollback(record)
        if key in records:
            if records[key].record != proposed.record:
                raise ProvisioningJournalError("journal_transaction_mismatch")
            return
        if any(
            item.record.panel_request.fingerprint == record.panel_request.fingerprint
            for item in records.values()
        ):
            raise ProvisioningJournalError("journal_transaction_in_progress")
        records[key] = proposed
        # Failure or cancellation can arrive after the row reached disk. Never
        # compensate by deleting the only HA owner of the on-panel baseline.
        await self._async_retained_save(records, secrets=_storage_secrets(record))

    async def async_arm(self, record: ProvisioningRecord) -> None:
        async with self._coordinator.lock:
            await self._async_arm(record)

    async def async_retained(self, transaction_id: UUID) -> RetainedRollback | None:
        async with self._coordinator.lock:
            return (await self._async_retained_load()).get(str(_uuid4(transaction_id)))

    async def async_retained_records(self) -> tuple[RetainedRollback, ...]:
        async with self._coordinator.lock:
            return tuple((await self._async_retained_load()).values())

    async def async_bind_retained(
        self, expected: RetainedRollback, owner: PanelOwner
    ) -> RetainedRollback:
        async with self._coordinator.lock:
            records = await self._async_retained_load()
            key = str(expected.record.transaction_id)
            if records.get(key) != expected:
                raise ProvisioningJournalError("journal_transaction_mismatch")
            bound = expected.record.panel_request.bound_owner
            if bound is not None and bound != owner:
                raise ProvisioningJournalError("baseline_owner_mismatch")
            recovery = expected.recovery_record
            if recovery is not None:
                if recovery.panel_request.bound_owner not in {None, owner}:
                    raise ProvisioningJournalError("baseline_owner_mismatch")
                recovery = replace(
                    recovery, panel_request=replace(recovery.panel_request, bound_owner=owner)
                )
            updated = replace(
                expected,
                record=replace(
                    expected.record,
                    panel_request=replace(expected.record.panel_request, bound_owner=owner),
                ),
                recovery_record=recovery,
            )
            if updated != expected:
                records[key] = updated
                await self._async_retained_save(records)
            return updated

    async def async_bind_active_owner(
        self, expected: ProvisioningRecord, owner: PanelOwner
    ) -> ProvisioningRecord:
        async with self._coordinator.lock:
            current = await self._async_current(expected.transaction_id)
            if current != expected or current.panel_request.bound_owner not in {None, owner}:
                raise ProvisioningJournalError("baseline_owner_mismatch")
            updated = replace(
                current, panel_request=replace(current.panel_request, bound_owner=owner)
            )
            if updated != current:
                await self._async_save(updated)
            return updated

    async def async_begin_scoped_restore(self, expected: RetainedRollback) -> None:
        async with self._coordinator.lock:
            records = await self._async_retained_load()
            key = str(expected.record.transaction_id)
            if (
                records.get(key) != expected
                or expected.recovery_record is not None
                or expected.state
                not in {"armed", "soak", "restore_requested", "restored", "rollback_failed"}
                or expected.finalization_origin is not None
            ):
                raise ProvisioningJournalError("invalid_journal_transition")
            await self._async_reload()
            active = self._coordinator.record
            if active is not None and (
                active.panel_request.public_key == expected.record.panel_request.public_key
                or active.panel_request.slug == expected.record.panel_request.slug
            ):
                raise ProvisioningJournalError("journal_transaction_in_progress")
            recovery = replace(
                expected.record,
                operation=ProvisioningOperation.ROLLBACK,
                phase=ProvisioningPhase.ROLLBACK_PENDING,
                last_error=None,
            )
            records[key] = replace(
                expected,
                state="restore_requested",
                recovery_record=recovery,
                recovery_deployment_id=None,
            )
            await self._async_retained_save(records)

    def scoped(self, transaction_id: UUID) -> ScopedProvisioningJournal:
        return ScopedProvisioningJournal(self, transaction_id)

    async def async_begin_ownerless_finalize(self, expected: RetainedRollback) -> RetainedRollback:
        """Publish fresh operator intent only for this exact verified, ownerless restore."""
        async with self._coordinator.lock:
            await self._async_reload()
            records = await self._async_retained_load()
            key = str(expected.record.transaction_id)
            current = records.get(key)
            if (
                self._coordinator.record is not None
                or current is None
                or current != expected
                or not current.ownerless_finalization_allowed
            ):
                raise ProvisioningJournalError("invalid_journal_transition")
            marked = replace(current, state="finalizing", finalization_origin="ownerless_restored")
            records[key] = marked
            await self._async_retained_save(records)
            return marked

    async def async_begin_ownerless_unactivated_discard(
        self, expected: RetainedRollback
    ) -> RetainedRollback:
        """Mark fresh intent to drop one exact armed, pre-activation baseline."""
        async with self._coordinator.lock:
            await self._async_reload()
            records = await self._async_retained_load()
            key = str(expected.record.transaction_id)
            current = records.get(key)
            if (
                self._coordinator.record is not None
                or current is None
                or current != expected
                or current.state != "armed"
                or not current.ownerless_unactivated_discard_allowed
            ):
                raise ProvisioningJournalError("invalid_journal_transition")
            marked = replace(
                current,
                state="finalizing",
                finalization_origin="ownerless_unactivated",
            )
            records[key] = marked
            await self._async_retained_save(records)
            return marked

    async def _async_retained_state(
        self,
        transaction_id: UUID,
        state: str,
        *,
        evidence: str | None = None,
    ) -> None:
        records = await self._async_retained_load()
        key = str(_uuid4(transaction_id))
        current = records.get(key)
        if current is None:
            raise ProvisioningJournalError("journal_transaction_missing")
        allowed = {
            "armed": {"soak", "restore_requested", "finalizing", "restored", "rollback_failed"},
            "soak": {"restore_requested", "finalizing"},
            "restore_requested": {"restored", "rollback_failed"},
            "rollback_failed": {"restore_requested", "restored", "finalizing"},
            "restored": {"restore_requested", "finalizing", "rollback_failed"},
            "finalizing": set(),
        }
        if state != current.state and state not in allowed[current.state]:
            raise ProvisioningJournalError("invalid_journal_transition")
        records[key] = replace(
            current, state=state, recovery_deployment_id=evidence or current.recovery_deployment_id
        )
        await self._async_retained_save(records)

    async def async_retained_state(
        self,
        transaction_id: UUID,
        state: str,
        *,
        evidence: str | None = None,
    ) -> None:
        async with self._coordinator.lock:
            await self._async_retained_state(transaction_id, state, evidence=evidence)

    async def async_request_restore(self, transaction_id: UUID) -> None:
        await self.async_retained_state(transaction_id, "restore_requested")

    async def async_begin_restore(self, transaction_id: UUID, root_password: str) -> None:
        async with self._coordinator.lock:
            retained = (await self._async_retained_load()).get(str(_uuid4(transaction_id)))
            if retained is None or retained.state != "restore_requested":
                raise ProvisioningJournalError("invalid_journal_transition")
            await self._async_reload()
            if (
                self._coordinator.record is not None
                and self._coordinator.record.transaction_id != transaction_id
            ):
                raise ProvisioningJournalError("journal_transaction_in_progress")
            record = replace(
                retained.record,
                operation=(
                    ProvisioningOperation.ONBOARDING_ROLLBACK
                    if retained.compensation_password(self._coordinator.record) is not None
                    else ProvisioningOperation.ROLLBACK
                ),
                phase=ProvisioningPhase.ROLLBACK_PENDING,
                panel_request=replace(
                    retained.record.panel_request, root_password=_secret_text(root_password)
                ),
            )
            if self._coordinator.record != record:
                await self._async_save(record)

    async def async_remove_retained(self, transaction_id: UUID) -> None:
        async with self._coordinator.lock:
            records = await self._async_retained_load()
            key = str(_uuid4(transaction_id))
            if key not in records:
                return
            if records[key].state != "finalizing":
                raise ProvisioningJournalError("invalid_journal_transition")
            del records[key]
            await self._async_retained_save(records)

    async def async_transition(
        self,
        transaction_id: UUID,
        phase: ProvisioningPhase,
        *,
        last_error: StoredJournalError | None = None,
    ) -> ProvisioningRecord:
        """Persist one approved non-terminal phase edge before returning it."""
        if not isinstance(phase, ProvisioningPhase):
            raise ProvisioningJournalError("invalid_journal_transition")
        if last_error is not None and not isinstance(last_error, StoredJournalError):
            raise _invalid()
        async with self._coordinator.lock:
            record = await self._async_current(transaction_id)
            if phase not in _TRANSITIONS[record.phase]:
                raise ProvisioningJournalError("invalid_journal_transition")
            updated = replace(record, phase=phase, last_error=last_error)
            await self._async_save(updated)
            return updated

    async def async_record_error(
        self,
        transaction_id: UUID,
        last_error: StoredJournalError,
    ) -> ProvisioningRecord:
        """Durably replace the redacted failure identity without changing phase."""
        if not isinstance(last_error, StoredJournalError):
            raise _invalid()
        async with self._coordinator.lock:
            record = await self._async_current(transaction_id)
            updated = replace(record, last_error=last_error)
            await self._async_save(updated)
            return updated

    async def async_complete_commit(
        self,
        transaction_id: UUID,
        *,
        subentry_id: str,
    ) -> ProvisioningRecord:
        """Persist committed, then clear only with proof of subentry creation."""
        if (
            not isinstance(subentry_id, str)
            or not subentry_id
            or len(subentry_id) > 128
            or not subentry_id.isascii()
            or not subentry_id.isprintable()
        ):
            raise ProvisioningJournalError("subentry_creation_not_proven")
        async with self._coordinator.lock:
            record = await self._async_current(transaction_id)
            if record.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT:
                if record.prior_snapshot.baseline is not None:
                    await self._async_retained_state(transaction_id, "soak")
                record = replace(record, phase=ProvisioningPhase.COMMITTED)
                await self._async_save(record)
            elif record.phase is not ProvisioningPhase.COMMITTED:
                raise ProvisioningJournalError("invalid_journal_transition")
            await self._async_remove()
            return record

    async def async_clear_committed(
        self,
        transaction_id: UUID,
    ) -> ProvisioningRecord:
        """Retry removal after the durable committed phase already proves creation."""
        async with self._coordinator.lock:
            record = await self._async_current(transaction_id)
            if record.phase is not ProvisioningPhase.COMMITTED:
                raise ProvisioningJournalError("invalid_journal_transition")
            await self._async_remove()
            return record

    async def async_complete_rollback(
        self,
        transaction_id: UUID,
        *,
        verified: bool,
    ) -> ProvisioningRecord:
        """Persist rolled_back, then clear only after rollback verification."""
        if verified is not True:
            raise ProvisioningJournalError("rollback_verification_required")
        async with self._coordinator.lock:
            record = await self._async_current(transaction_id)
            if record.phase is ProvisioningPhase.ROLLBACK_PENDING:
                record = replace(record, phase=ProvisioningPhase.ROLLED_BACK)
                await self._async_save(record)
            elif record.phase is not ProvisioningPhase.ROLLED_BACK:
                raise ProvisioningJournalError("invalid_journal_transition")
            await self._async_remove()
            return record

    async def async_complete_cleanup(self, transaction_id: UUID) -> None:
        """Clear an unactivated candidate after cleanup, without claiming MQTT health."""
        async with self._coordinator.lock:
            record = await self._async_current(transaction_id)
            if record.phase is not ProvisioningPhase.STAGED:
                raise ProvisioningJournalError("invalid_journal_transition")
            await self._async_remove()

    async def async_complete_absent_rollback(self, transaction_id: UUID) -> None:
        """An exact first-install undo has no predecessor MQTT session to verify."""
        async with self._coordinator.lock:
            record = await self._async_current(transaction_id)
            if (
                record.prior_snapshot.layout is not StoredPanelLayout.ABSENT
                or record.phase is not ProvisioningPhase.ROLLBACK_PENDING
            ):
                raise ProvisioningJournalError("invalid_journal_transition")
            if record.prior_snapshot.baseline is not None:
                await self._async_retained_state(transaction_id, "restored")
            await self._async_remove()

    async def async_diagnostics(self) -> dict[str, object]:
        """Expose allowlisted transaction identity and errors, never recovery secrets."""
        if not self._coordinator.loaded:
            await self.async_load()
        record = self._coordinator.record
        output: dict[str, object] = {
            "count": 0 if record is None else 1,
            "phase": None if record is None else record.phase.value,
        }
        if self._coordinator.intents:
            output["connection_changes"] = [
                {
                    "commit_id": item.commit_id,
                    "entry_id": item.owner.entry_id,
                    "subentry_id": item.owner.subentry_id,
                    "panel": item.owner.slug,
                    "transactions": list(item.transactions),
                    "error": "address_change_incomplete",
                }
                for item in self._coordinator.intents.values()
            ]
        if self._coordinator.last_storage_error is not None:
            output["storage_error"] = self._coordinator.last_storage_error
        if record is not None:
            error = record.last_error
            output.update(
                {
                    "name": str(record.transaction_id),
                    "panel": record.panel_request.slug,
                    "operation": record.operation.value,
                    "last_error": None
                    if error is None
                    else {
                        "stage": error.stage
                        if error.stage in _DIAGNOSTIC_ERROR_STAGES
                        else "unknown",
                        "code": error.code
                        if error.code in PROVISIONING_ERROR_CODES | _DIAGNOSTIC_RECOVERY_CODES
                        else "unknown",
                    },
                }
            )
        return output

    async def _async_reload(self) -> None:
        """Refresh the shared committed view while holding the HA-wide lock."""
        self._coordinator.loaded = False
        load_failed = False
        raw: dict[str, Any] | None = None
        try:
            async with asyncio.timeout(_STORE_LOAD_TIMEOUT_SECONDS):
                raw = await self._store.async_load()
        except Exception:
            load_failed = True
        if load_failed:
            raise ProvisioningJournalError("journal_load_failed")
        if raw is None:
            record = None
            intents: dict[str, ConnectionIntent] = {}
        else:
            parse_failed = False
            record = None
            try:
                keys = frozenset({"record"})
                if "connection_intents" in raw:
                    keys |= {"connection_intents"}
                envelope = _exact_keys(raw, keys)
                record = (
                    None
                    if envelope["record"] is None
                    else ProvisioningRecord._from_storage(envelope["record"])
                )
                raw_intents = envelope.get("connection_intents", {})
                if not isinstance(raw_intents, dict):
                    raise _invalid()
                intents = {
                    key: ConnectionIntent.from_storage(value) for key, value in raw_intents.items()
                }
                if any(key != item.commit_id for key, item in intents.items()):
                    raise _invalid()
            except ProvisioningJournalError:
                raise
            except Exception:
                parse_failed = True
            if parse_failed or (record is None and not intents):
                raise _invalid()
        self._coordinator.record = record
        self._coordinator.intents = intents
        self._coordinator.loaded = True

    async def _async_current(self, transaction_id: UUID) -> ProvisioningRecord:
        candidate_id = _uuid4(transaction_id)
        await self._async_reload()
        record = self._coordinator.record
        if record is None:
            raise ProvisioningJournalError("journal_transaction_missing")
        if record.transaction_id != candidate_id:
            raise ProvisioningJournalError("journal_transaction_mismatch")
        return record

    async def _async_save(self, record: ProvisioningRecord) -> None:
        payload = {"record": record._to_storage()}
        if self._coordinator.intents:
            payload["connection_intents"] = {
                key: intent.to_storage() for key, intent in self._coordinator.intents.items()
            }
        secrets = _storage_secrets(record) + tuple(
            value
            for intent in self._coordinator.intents.values()
            for connection in (intent.prior, intent.proposed)
            for value in (
                connection.host,
                connection.username,
                connection.password,
                connection.public_key,
            )
        )
        _require_storage_round_trip(payload, self._coordinator, secrets, store="journal")
        save_outcome = await _async_settle_storage(
            self._hass,
            self._store.async_save(payload),
        )
        cancellation = save_outcome.cancellation
        failure = save_outcome.error
        del save_outcome
        mismatch = False
        if failure is None:
            verification = await _async_settle_storage(
                self._hass,
                self._store.async_load(),
            )
            if cancellation is None:
                cancellation = verification.cancellation
            if verification.error is not None:
                failure = verification.error
            elif verification.result != payload:
                mismatch = True
            del verification
        if failure is not None or mismatch:
            if cancellation is not None:
                raise cancellation from None
            if failure is None:
                failure = StorageFailure("read-back did not match the written provisioning journal")
            _raise_storage_failure(self._coordinator, failure, secrets, store="journal")
        self._coordinator.record = record
        self._coordinator.loaded = True
        self._coordinator.last_storage_error = None
        if cancellation is not None:
            raise cancellation from None

    async def _async_remove(self) -> None:
        if self._coordinator.intents:
            await self._async_save_envelope(None, self._coordinator.intents)
            return
        remove_outcome = await _async_settle_storage(
            self._hass,
            self._store.async_remove(),
        )
        cancellation = remove_outcome.cancellation
        remove_failed = remove_outcome.error is not None
        del remove_outcome
        verification_failed = True
        if not remove_failed:
            verification = await _async_settle_storage(
                self._hass,
                self._store.async_load(),
            )
            if cancellation is None:
                cancellation = verification.cancellation
            verification_failed = verification.error is not None or verification.result is not None
            del verification
        if remove_failed or verification_failed:
            if cancellation is not None:
                raise cancellation from None
            raise ProvisioningJournalError("journal_remove_failed")
        self._coordinator.record = None
        self._coordinator.loaded = True
        if cancellation is not None:
            raise cancellation from None


class ScopedProvisioningJournal(ProvisioningJournal):
    """Run an existing rollback state machine inside exactly one retained row."""

    __slots__ = ("_transaction_id", "_expected", "_check_owner")

    def __init__(self, journal: ProvisioningJournal, transaction_id: UUID) -> None:
        super().__init__(journal._hass)
        self._transaction_id = _uuid4(transaction_id)
        self._expected: RetainedRollback | None = None
        self._check_owner: Callable[[HomeAssistant, StoredPanelRequest], None] | None = None
        self._coordinator = _JournalCoordinator(lock=journal._coordinator.lock)
        self._store = journal._store
        self._retained_store = journal._retained_storage()

    def guard_recovery(
        self,
        expected: RetainedRollback,
        check_owner: Callable[[HomeAssistant, StoredPanelRequest], None],
    ) -> None:
        """Pin this runner's row. The owner check must not acquire the journal lock."""
        self._expected = expected
        self._check_owner = check_owner

    def assert_live_owner(self) -> None:
        """Check HA config synchronously at the point an action starts."""
        if self._check_owner is not None and self._expected is not None:
            self._check_owner(self._hass, self._expected.record.panel_request)

    async def _async_retained_load(self) -> dict[str, RetainedRollback]:
        records = await super()._async_retained_load()
        if self._expected is not None and records.get(str(self._transaction_id)) != self._expected:
            raise ProvisioningJournalError("journal_transaction_mismatch")
        return records

    async def _async_retained_save(
        self, records: dict[str, RetainedRollback], *, secrets: tuple[str, ...] = ()
    ) -> None:
        # The shared journal lock spans the checked load and save. Advance our
        # expectation only for writes this runner successfully persisted.
        self.assert_live_owner()
        await super()._async_retained_save(records, secrets=secrets)
        if self._expected is not None:
            self._expected = records[str(self._transaction_id)]

    async def _async_reload(self) -> None:
        row = (await self._async_retained_load()).get(str(self._transaction_id))
        if row is None:
            raise ProvisioningJournalError("journal_transaction_missing")
        self._coordinator.record = row.recovery_record
        self._coordinator.loaded = True

    async def async_begin_restore(self, transaction_id: UUID, root_password: str) -> None:
        """A scoped runner resumes its exact existing record without reseeding it."""
        async with self._coordinator.lock:
            await self._async_reload()
            current = self._coordinator.record
            if current is None or current.transaction_id != transaction_id:
                raise ProvisioningJournalError("journal_transaction_mismatch")

    async def async_connection_intents(self) -> tuple[ConnectionIntent, ...]:
        return await ProvisioningJournal(self._hass).async_connection_intents()

    async def _async_save(self, record: ProvisioningRecord) -> None:
        if record.transaction_id != self._transaction_id:
            raise ProvisioningJournalError("journal_transaction_mismatch")
        records = await self._async_retained_load()
        key = str(self._transaction_id)
        row = records.get(key)
        if row is None:
            raise ProvisioningJournalError("journal_transaction_missing")
        records[key] = replace(row, recovery_record=record)
        await self._async_retained_save(records)
        self._coordinator.record = record
        self._coordinator.loaded = True

    async def _async_remove(self) -> None:
        records = await self._async_retained_load()
        key = str(self._transaction_id)
        row = records.get(key)
        if row is None or row.state != "restored":
            raise ProvisioningJournalError("invalid_journal_transition")
        records[key] = replace(row, recovery_record=None)
        await self._async_retained_save(records)
        self._coordinator.record = None
        self._coordinator.loaded = True

    async def async_assert_connection_available(
        self, *, owner: PanelOwner | None = None, request: StoredPanelRequest | None = None
    ) -> None:
        await ProvisioningJournal(self._hass).async_assert_connection_available(
            owner=owner, request=request
        )
