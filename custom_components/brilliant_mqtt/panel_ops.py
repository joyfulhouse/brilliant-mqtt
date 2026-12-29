"""On-panel operation recipes — the ONLY module that composes panel shell commands.

Every function takes a connected PanelShell. No HA imports: unit-testable in
isolation, mirrors the agent repo's pure-module philosophy. The integration only
ever writes the paths it owns: /var/brilliant-mqtt/**, /etc/brilliant-mqtt.env,
and /etc/systemd/system/brilliant-mqtt.service (see the design spec §7).
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import io
import json
import logging
import math
import os
import re
import secrets
import stat
import tarfile
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from typing import Literal
from uuid import RFC_4122, UUID, uuid4

import asyncssh

from . import rollback_inventory
from .agent_payload import bundle_manifest
from .certificates import MAX_CERTIFICATE_CHAIN_BYTES
from .const import (
    BUS_WATCHDOG_SERVICE_NAME,
    COMPONENT_BRIDGE,
    COMPONENT_BUS_WATCHDOG,
    COMPONENT_WIFI_WATCHDOG,
    DEFAULT_REBOOT_JOURNAL_LINES,
    HA_MIRROR_SERVICE_NAME,
    HUE_CA_TIMER_NAME,
    MAX_REBOOT_JOURNAL_LINES,
    PANEL_APP_DIR,
    PANEL_BUS_WATCHDOG_DIR,
    PANEL_BUS_WATCHDOG_UNIT_FILE,
    PANEL_CURRENT_LINK,
    PANEL_ENV_FILE,
    PANEL_HA_MIRROR_APP_DIR,
    PANEL_HA_MIRROR_ENV_FILE,
    PANEL_HA_MIRROR_STAGED_DIR,
    PANEL_HA_MIRROR_UNIT_FILE,
    PANEL_HA_MIRROR_VAR_DIR,
    PANEL_HUE_CA_CERT_FILE,
    PANEL_HUE_CA_DIR,
    PANEL_HUE_CA_SERVICE_UNIT_FILE,
    PANEL_HUE_CA_TIMER_UNIT_FILE,
    PANEL_MQTT_TLS_DIR,
    PANEL_RELEASES_DIR,
    PANEL_RETAINED_TOPICS_FILE,
    PANEL_STAGED_DIR,
    PANEL_UNIT_FILE,
    PANEL_VAR_DIR,
    PANEL_VENDOR_DIR,
    PANEL_VERSION_FILE,
    PANEL_VOICE_ENV_FILE,
    PANEL_VOICE_STAGED_DIR,
    PANEL_VOICE_UNIT_FILE,
    PANEL_VOICE_VAR_DIR,
    PANEL_VOICE_VERSION_FILE,
    PANEL_WIFI_WATCHDOG_DIR,
    PANEL_WIFI_WATCHDOG_UNIT_FILE,
    SERVICE_NAME,
    VOICE_SERVICE_NAME,
    WIFI_WATCHDOG_SERVICE_NAME,
)
from .mutation_fence import PanelWriterError
from .release_identity import (
    ReleaseIdentity,
    RollbackBaseline,
    admit_identity,
    is_pre_ordinal_upgrade,
)
from .setup_protocol import PreflightRequest
from .shell import PanelProcess, PanelShell, RunResult

_LOGGER = logging.getLogger(__name__)

_STAGING_DIR = f"{PANEL_VAR_DIR}.staging"
_STAGING_TARBALL = f"{_STAGING_DIR}.tar.gz"
_STAGED_UNIT = f"{PANEL_STAGED_DIR}/{SERVICE_NAME}.service"
_STAGED_ENV = f"{PANEL_STAGED_DIR}/{SERVICE_NAME}.env"

_VOICE_STAGING_DIR = f"{PANEL_VOICE_VAR_DIR}.staging"
_VOICE_STAGING_TARBALL = f"{PANEL_VOICE_VAR_DIR}.staging.tar.gz"
_VOICE_STAGED_ENV = f"{PANEL_VOICE_STAGED_DIR}/{VOICE_SERVICE_NAME}.env"

_HA_MIRROR_STAGING_DIR = f"{PANEL_HA_MIRROR_APP_DIR}.staging"
_HA_MIRROR_STAGED_ENV = f"{PANEL_HA_MIRROR_STAGED_DIR}/{HA_MIRROR_SERVICE_NAME}.env"


class PanelOpError(RuntimeError):
    """A panel shell command exited non-zero."""

    exit_status: int | None
    stderr: str
    # Set by a shell guard (not a command) whose code must reach the operator.
    authoritative: bool = False
    # A fixed, secret-free name for the transport or guard error that replaced a
    # command's exit status (``_provisioning_run``), for diagnostics only.
    transport_error: str | None = None
    # Allowlisted, secret-free probe branch for ``snapshot_probe_failed`` (#406).
    probe_detail: SnapshotProbeDetail | None = None

    def __init__(
        self,
        message: str,
        *,
        exit_status: int | None = None,
        stderr: str = "",
    ) -> None:
        super().__init__(message)
        self.exit_status = exit_status
        self.stderr = stderr


class ReleaseIdentityBlocked(PanelOpError):
    """An actionable, explicitly safe identity refusal with one-operation binding."""

    def __init__(self, override: dict[str, object], *, pre_ordinal: bool = False) -> None:
        # A pre-ordinal refusal must never carry a binding an operator could copy.
        self.override = {} if pre_ordinal else override
        message = (
            "release_identity_blocked: installed code predates release ordinals and "
            "only a canaried update may replace it. Update this panel's agent, or run "
            "brilliant_mqtt.redeploy for it, without release_override"
            if pre_ordinal
            else "release_identity_blocked: installed code differs and release ordering is "
            "unknown or not increasing. Install a reviewed newer release, or explicitly "
            "retry brilliant_mqtt.redeploy for this panel with release_override="
            + json.dumps(override, sort_keys=True, separators=(",", ":"))
        )
        super().__init__(message)

    def __repr__(self) -> str:
        return "ReleaseIdentityBlocked(<redacted>)"


class ReleaseCodeChangeRefused(PanelOpError):
    """A writer outside the canaried update path tried to change selected core code."""


# Which core-code changes a release transaction may make:
# - "admit": any admitted change (Update entity, redeploy, provisioning: canaried,
#   with a rollback baseline captured first);
# - "bootstrap": install code only where none is installed (repair, component
#   enablement, post-OTA refresh); installed code is kept, never replaced;
# - "frozen": no code writes at all, because the panel holds a retained rollback
#   baseline (#220).
CodePolicy = Literal["admit", "bootstrap", "frozen"]


@dataclass(repr=False)
class ReleaseAdmission:
    shell: PanelShell
    candidate: dict[str, ReleaseIdentity]
    incumbent: dict[str, ReleaseIdentity | None]
    changes: dict[str, bool]
    transaction: str
    pending: set[str] = field(default_factory=set)
    owner: asyncio.Task[object] | None = field(default_factory=asyncio.current_task)
    active: bool = True
    code_policy: CodePolicy = "admit"

    @property
    def noop(self) -> bool:
        return not any(self.changes.values())

    def __repr__(self) -> str:
        return "ReleaseAdmission(<redacted>)"


_RELEASE_ADMISSION: ContextVar[ReleaseAdmission | None] = ContextVar(
    "release_admission", default=None
)


def _identity_payload_dir() -> Path:
    return Path(__file__).parent / "agent_payload"


def _candidate_identities(local_payload_dir: str) -> dict[str, ReleaseIdentity]:
    root = Path(local_payload_dir)
    ordinal = bundle_manifest.release_ordinal(root)
    version = (root / "VERSION").read_text().strip()
    identities: dict[str, ReleaseIdentity] = {}
    for component in bundle_manifest.CORE_TREES:
        digest = bundle_manifest.code_digest(root, component)
        if digest is not None:
            identities[component] = ReleaseIdentity(version, ordinal, digest, None, "candidate")
    if "bridge" not in identities:
        raise ValueError("invalid_release_identity")
    return identities


async def candidate_identities(local_payload_dir: str) -> dict[str, ReleaseIdentity]:
    try:
        return await asyncio.to_thread(_candidate_identities, local_payload_dir)
    except (OSError, ValueError, bundle_manifest.ManifestError):
        raise PanelOpError("release_identity_invalid: rebuild the reviewed payload") from None


def _identity_command(source: str, action: str, marker: str) -> str:
    # Execute the same stdlib hasher on both hosts without trusting on-panel tools.
    source = source.rsplit('if __name__ == "__main__":', 1)[0]
    return f"{_PANEL_PYTHON} - <<'{marker}'\n{source}\n{action}\n{marker}"


async def _identity_source() -> str:
    return await asyncio.to_thread(Path(bundle_manifest.__file__).read_text)


async def _read_release_identities(
    shell: PanelShell, *, probe: bool = False
) -> dict[str, ReleaseIdentity | None]:
    command = _identity_command(
        await _identity_source(),
        f"print(json.dumps(installed_identities(Path({PANEL_VAR_DIR!r})"
        + (", enroll=False" if probe else "")
        + ")))",
        "BRILLIANT_RELEASE_IDENTITY_READ",
    )
    if probe:
        # Preserve transport exceptions only on the non-enrolling, retryable read.
        result = await shell.run(command)
        if result.exit_status != 0:
            raise PanelOpError("release_identity_read_failed")
    else:
        result = await _provisioning_run(shell, command, "release_identity_read_failed")
    try:
        if len(result.stdout) > 16384:
            raise ValueError
        raw = json.loads(result.stdout)
        if not isinstance(raw, dict) or set(raw) != bundle_manifest.CORE_TREES.keys():
            raise ValueError
        return {
            component: ReleaseIdentity.from_dict(value) if value is not None else None
            for component, value in raw.items()
        }
    except (ValueError, TypeError):
        del result
        raise PanelOpError("release_identity_read_failed") from None


async def _write_release_record(
    shell: PanelShell,
    name: str,
    value: dict[str, object],
    *,
    exclusive: bool = False,
    error_code: str = "release_identity_write_failed",
) -> None:
    temporary = f"{PANEL_VAR_DIR}/.release-{name}-{secrets.token_hex(16)}.tmp"
    await _provisioning_run(
        shell,
        f"mkdir -p {PANEL_VAR_DIR} # BRILLIANT_RELEASE_IDENTITY_PREPARE",
        error_code,
    )
    await _provisioning_put_bytes(
        shell,
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode(),
        temporary,
        0o600,
        error_code,
    )
    command = _identity_command(
        await _identity_source(),
        f"temporary = Path({temporary!r})\n"
        "try:\n"
        f"    private_record(Path({PANEL_VAR_DIR!r}), {name!r},\n"
        f"                   json.loads(temporary.read_bytes()), exclusive={exclusive!r})\n"
        "finally:\n    temporary.unlink()",
        "BRILLIANT_RELEASE_IDENTITY_WRITE",
    )
    await _provisioning_run(
        shell,
        command,
        error_code,
    )


def _release_label(identity: ReleaseIdentity | None) -> str:
    """Version and ordinal only: audit logs never carry code digests."""
    if identity is None:
        return "none"
    ordinal = "unknown" if identity.release_ordinal is None else identity.release_ordinal
    return f"{identity.version} (ordinal {ordinal})"


def _identity_binding(
    panel: str,
    incumbent: dict[str, ReleaseIdentity | None],
    candidate: dict[str, ReleaseIdentity],
    transaction: str,
) -> dict[str, object]:
    return {
        "panel": panel,
        "transaction": transaction,
        "incumbent": {key: value.as_dict() if value else None for key, value in incumbent.items()},
        "candidate": {key: value.as_dict() for key, value in candidate.items()},
    }


async def _admit_release(
    shell: PanelShell,
    local_payload_dir: str,
    panel: str,
    components: tuple[str, ...],
    override: Mapping[str, object] | None,
    transaction: str | None = None,
    *,
    allow_pre_ordinal_upgrade: bool = False,
) -> ReleaseAdmission:
    candidate = await candidate_identities(local_payload_dir)
    return await _admit_identities(
        shell,
        candidate,
        panel,
        components,
        override,
        transaction,
        allow_pre_ordinal_upgrade=allow_pre_ordinal_upgrade,
    )


async def _admit_identities(
    shell: PanelShell,
    candidate: dict[str, ReleaseIdentity],
    panel: str,
    components: tuple[str, ...],
    override: Mapping[str, object] | None,
    transaction: str | None = None,
    *,
    allow_pre_ordinal_upgrade: bool = False,
    probe: dict[str, ReleaseIdentity | None] | None = None,
    before_audit: Callable[[], Awaitable[None]] | None = None,
) -> ReleaseAdmission:
    installed = await _read_release_identities(shell)
    if probe is not None and installed != probe:
        raise PanelOpError("release_identity_changed")
    selected = tuple(dict.fromkeys(("bridge", *components)))
    if any(key not in candidate for key in selected):
        raise PanelOpError("release_identity_invalid: selected component missing from payload")
    incumbent = {key: installed.get(key) for key in selected}
    candidate = {key: candidate[key] for key in selected}
    transaction = transaction or uuid4().hex
    if override is not None:
        value = override.get("transaction")
        if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{32}", value) is None:
            raise PanelOpError("release_override_invalid")
        transaction = value
    binding = _identity_binding(panel, incumbent, candidate, transaction)
    if override is not None and dict(override) != binding:
        raise PanelOpError("release_override_mismatch: inspect the current panel and retry")
    automatic = [
        component
        for component in selected
        if is_pre_ordinal_upgrade(incumbent[component], candidate[component])
    ]
    if automatic and not allow_pre_ordinal_upgrade:
        # Only callers that run the canary and retain a rollback baseline may replace
        # a pre-ordinal incumbent. Every other writer fails closed, even with an override.
        raise ReleaseIdentityBlocked(binding, pre_ordinal=True)
    changes: dict[str, bool] = {}
    for component in selected:
        try:
            changes[component] = admit_identity(incumbent[component], candidate[component])
        except ValueError:
            if override is None:
                raise ReleaseIdentityBlocked(binding) from None
            changes[component] = True
    if before_audit is not None and (override is not None or automatic):
        await before_audit()
    if override is not None:
        # Atomic no-replace publication consumes the transaction even if subsequent
        # mutation fails. A retry needs a new explicit, freshly bound approval.
        await _write_release_record(
            shell,
            "override-" + transaction,
            binding,
            exclusive=True,
            error_code="release_override_used_or_write_failed",
        )
    if automatic and override is None:
        await _write_release_record(
            shell,
            "auto-admit-" + transaction,
            {
                **binding,
                "reason": "pre_ordinal_upgrade",
                "record_type": "admission",
                "deployment_status": "not_recorded",
                "components": automatic,
            },
            exclusive=True,
            error_code="release_auto_admission_record_failed",
        )
        _LOGGER.info(
            "%s: auto-admitted pre-ordinal release (admitted; deployment not yet verified) for %s",
            panel,
            ", ".join(
                f"{component} {_release_label(incumbent[component])} -> "
                f"{_release_label(candidate[component])}"
                for component in automatic
            ),
        )
    return ReleaseAdmission(shell, candidate, incumbent, changes, transaction)


@asynccontextmanager
async def release_transaction(
    shell: PanelShell,
    local_payload_dir: str,
    *,
    panel: str,
    components: tuple[str, ...] = (),
    override: Mapping[str, object] | None = None,
    transaction_id: UUID | None = None,
    allow_pre_ordinal_upgrade: bool = False,
    code_policy: CodePolicy = "admit",
    expected_candidate: dict[str, ReleaseIdentity] | None = None,
    probe: dict[str, ReleaseIdentity | None] | None = None,
    before_audit: Callable[[], Awaitable[None]] | None = None,
) -> AsyncIterator[ReleaseAdmission]:
    """Admit every selected writer before CA/config writes; never retain an override.

    ``allow_pre_ordinal_upgrade`` is only for callers that run the canary and retain
    a rollback baseline (update, provisioning); repair and install paths fail closed.
    ``code_policy`` bounds which code writes the shared writers accept (see
    ``CodePolicy``); a non-admitting policy keeps the incumbent's code and unit.
    """
    if _RELEASE_ADMISSION.get() is not None:
        raise PanelOpError("release_transaction_nested")
    candidate = await candidate_identities(local_payload_dir)
    if expected_candidate is not None and candidate != expected_candidate:
        raise PanelOpError("release_candidate_changed")
    admission = await _admit_identities(
        shell,
        candidate,
        panel,
        components,
        override,
        transaction_id.hex if transaction_id is not None else None,
        allow_pre_ordinal_upgrade=allow_pre_ordinal_upgrade,
        probe=probe,
        before_audit=before_audit,
    )
    admission.code_policy = code_policy
    token = _RELEASE_ADMISSION.set(admission)
    try:
        yield admission
    finally:
        admission.active = False
        _RELEASE_ADMISSION.reset(token)


async def _guard_release(
    shell: PanelShell,
    component: str = "bridge",
    local_payload_dir: str | None = None,
    *,
    components: tuple[str, ...] = (),
) -> ReleaseAdmission:
    admission = _RELEASE_ADMISSION.get()
    if admission is None:
        return await _admit_release(
            shell,
            local_payload_dir or str(_identity_payload_dir()),
            "connected-panel",
            (component, *components),
            None,
        )
    if (
        not admission.active
        or admission.shell is not shell
        or admission.owner is not asyncio.current_task()
        or any(key not in admission.changes for key in (component, *components))
    ):
        raise PanelOpError("release_transaction_mismatch")
    await _revalidate_release(shell, admission, local_payload_dir)
    return admission


async def _revalidate_release(
    shell: PanelShell,
    admission: ReleaseAdmission,
    local_payload_dir: str | None = None,
) -> None:
    observed = await _read_release_identities(shell)
    if any(observed.get(key) != identity for key, identity in admission.incumbent.items()):
        raise PanelOpError("release_identity_changed: inspect the current panel and retry")
    if local_payload_dir is not None:
        candidates = await candidate_identities(local_payload_dir)
        if any(candidates.get(key) != value for key, value in admission.candidate.items()):
            raise PanelOpError("release_candidate_changed")


async def _complete_identity(
    shell: PanelShell, admission: ReleaseAdmission, component: str
) -> None:
    """Publish authority only after hashing the newly selected bytes."""
    observed = await _read_release_identities(shell)
    identity = observed.get(component)
    if identity is None or identity.digest != admission.candidate[component].digest:
        raise PanelOpError("release_identity_verification_failed")
    identity = replace(identity, release_ordinal=admission.candidate[component].release_ordinal)
    await _write_release_record(shell, component, identity.as_dict())
    admission.incumbent[component] = identity
    admission.pending.discard(component)


def release_component_changed(component: str) -> bool:
    admission = _RELEASE_ADMISSION.get()
    return (
        admission is not None
        and admission.incumbent.get(component) is not None
        and admission.changes.get(component, False)
    )


def _keeps_incumbent(admission: ReleaseAdmission, component: str) -> bool:
    """True when the policy keeps installed code the candidate would replace."""
    incumbent = admission.incumbent.get(component)
    return (
        admission.code_policy != "admit"
        and incumbent is not None
        and admission.changes.get(component, False)
        and component not in admission.pending
        and incumbent.digest != admission.candidate[component].digest
    )


def release_keeps_incumbent(component: str) -> bool:
    """Whether the active transaction keeps *component*'s differing installed code."""
    admission = _RELEASE_ADMISSION.get()
    return admission is not None and _keeps_incumbent(admission, component)


def _require_code_change_allowed(admission: ReleaseAdmission, component: str) -> None:
    """Refuse a core-code write the transaction's policy does not permit."""
    if admission.code_policy == "frozen":
        raise ReleaseCodeChangeRefused("baseline_retained_finalize_first")
    if admission.code_policy == "bootstrap" and admission.incumbent[component] is not None:
        raise ReleaseCodeChangeRefused(
            "release_update_required: update this panel through the canaried update"
        )


def _require_candidate_code(admission: ReleaseAdmission, component: str) -> None:
    incumbent = admission.incumbent[component]
    if (
        incumbent is not None
        and component not in admission.pending
        and incumbent.digest != admission.candidate[component].digest
    ):
        raise PanelOpError(
            "release_payload_required: deploy admitted code before selecting its unit"
        )


_CORE_COMPONENT_ORDER = (
    COMPONENT_BRIDGE,
    COMPONENT_WIFI_WATCHDOG,
    COMPONENT_BUS_WATCHDOG,
)
_CORE_SERVICES = (
    (COMPONENT_BRIDGE, SERVICE_NAME, PANEL_UNIT_FILE),
    (
        COMPONENT_WIFI_WATCHDOG,
        WIFI_WATCHDOG_SERVICE_NAME,
        PANEL_WIFI_WATCHDOG_UNIT_FILE,
    ),
    (
        COMPONENT_BUS_WATCHDOG,
        BUS_WATCHDOG_SERVICE_NAME,
        PANEL_BUS_WATCHDOG_UNIT_FILE,
    ),
)
_VERSION_PATTERN = r"[0-9A-Za-z][0-9A-Za-z._+-]{0,127}"
_VERSION = re.compile(rf"^{_VERSION_PATTERN}$")
_RELEASE_TARGET = re.compile(
    rf"^{re.escape(PANEL_RELEASES_DIR)}/{_VERSION_PATTERN}--[0-9a-f]{{32}}$"
)
_MANAGED_MQTT_CA_PATH = re.compile(
    rf"(?:"
    rf"{re.escape(PANEL_MQTT_TLS_DIR)}/mqtt-ca-[0-9a-f]{{16}}\.pem"
    rf"|{re.escape(PANEL_RELEASES_DIR)}/{_VERSION_PATTERN}"
    rf"--[0-9a-f]{{32}}/mqtt-ca\.pem"
    rf")"
)
MAX_SNAPSHOT_FILE_BYTES = 16 * 1024
MAX_SNAPSHOT_WIRE_BYTES = 24 * 1024
MAX_MQTT_CA_BYTES = MAX_CERTIFICATE_CHAIN_BYTES
_MAX_LAYOUT_WIRE_BYTES = 16 * 1024
_MAX_VERSION_BYTES = 128
_PANEL_PYTHON = "/data/switch-embedded/env/bin/python3"
_PANEL_ATOMIC_MOVER = "/usr/bin/mv.coreutils"
_PANEL_SHA256SUM = "/usr/bin/sha256sum"
_PanelPreflightLauncher = Callable[[str], Awaitable[PanelProcess]]


# systemd ActiveState vocabulary, defined once and interpolated into the
# on-panel sampler and _stop_service_command so every reader agrees.
_RUNNING_ACTIVE_STATES = frozenset({"active", "reloading"})
_STOPPED_ACTIVE_STATES = frozenset({"inactive", "failed"})
_TRANSITIONAL_ACTIVE_STATES = frozenset({"activating", "deactivating"})
_KNOWN_ACTIVE_STATES = (
    _RUNNING_ACTIVE_STATES
    | _STOPPED_ACTIVE_STATES
    | _TRANSITIONAL_ACTIVE_STATES
    | frozenset({"unknown"})
)
_SETTLED_FOR_STOP_STATES = frozenset({"inactive", "failed", "unknown"})
# A Restart= unit waiting out RestartSec between crashes.
_CRASH_LOOP_SUB_STATES = frozenset({"auto-restart", "auto-restart-queued"})
_SUB_STATE_PATTERN = "[a-z0-9-]{0,32}"
_RESTARTS_PATTERN = "[0-9]{1,12}"
# "ActiveState|SubState|NRestarts"; an empty NRestarts means unknown.
_SAMPLE_PATTERN = re.compile(
    rf"(?P<active>{'|'.join(sorted(_KNOWN_ACTIVE_STATES))})"
    rf"\|(?P<sub>{_SUB_STATE_PATTERN})"
    rf"\|(?P<restarts>{_RESTARTS_PATTERN})?"
)
_MAX_SAMPLE_ROUNDS = 32
# A slow systemctl must not let a round gap exceed the bridge's 5 s RestartSec,
# or a whole auto-restart wait could fall between two samples.
_MAX_SAMPLE_GAP_SECONDS = 4.0


@dataclass(frozen=True, slots=True)
class SnapshotSampling:
    """Bounds for the on-panel service-state sampler behind ``snapshot_panel``.

    The sampler watches the three core units for ``window_seconds`` (measured
    from the first sample round, after the enabled-state reads) so a crash loop
    shows its ``auto-restart`` wait, stopping early after two consecutive
    all-stopped rounds once ``minimum_samples`` were taken. ``interval_seconds``
    may be 0: test sampling uses it with a zero window and the round cap.
    """

    window_seconds: float
    minimum_samples: int
    interval_seconds: float
    deadline_seconds: float
    call_timeout_seconds: float
    maximum_rounds: int

    def __post_init__(self) -> None:
        floats = (
            self.window_seconds,
            self.interval_seconds,
            self.deadline_seconds,
            self.call_timeout_seconds,
        )
        if (
            any(
                type(value) is bool
                or not isinstance(value, int | float)
                or not math.isfinite(value)
                for value in floats
            )
            or type(self.minimum_samples) is not int
            or type(self.maximum_rounds) is not int
            or self.minimum_samples < 1
            or self.maximum_rounds > _MAX_SAMPLE_ROUNDS
            or self.minimum_samples > self.maximum_rounds
            or self.interval_seconds < 0
            or self.window_seconds < 0
            or self.call_timeout_seconds <= 0
            or not self.deadline_seconds >= self.window_seconds + self.call_timeout_seconds
            or (
                self.interval_seconds > 0
                and self.window_seconds / self.interval_seconds + 1 > self.maximum_rounds
            )
        ):
            raise ValueError("invalid_snapshot_sampling")


SNAPSHOT_SAMPLING = SnapshotSampling(
    window_seconds=13.5,
    minimum_samples=2,
    interval_seconds=0.5,
    deadline_seconds=40,
    call_timeout_seconds=3,
    maximum_rounds=_MAX_SAMPLE_ROUNDS,
)


class ServiceActivity(StrEnum):
    """Classified run state of one core unit across the snapshot window."""

    RUNNING = "running"
    STOPPED = "stopped"
    CRASH_LOOPING = "crash_looping"


@dataclass(frozen=True, slots=True)
class ServiceSample:
    """One strict ``systemctl show`` reading of a core unit."""

    active_state: str
    sub_state: str
    restarts: int | None

    @classmethod
    def parse(cls, raw: object) -> ServiceSample | None:
        if type(raw) is not str:
            return None
        match = _SAMPLE_PATTERN.fullmatch(raw)
        if match is None:
            return None
        restarts = match["restarts"]
        return cls(match["active"], match["sub"], None if restarts is None else int(restarts))


_SUB_STATE = re.compile(_SUB_STATE_PATTERN)


@dataclass(frozen=True, slots=True)
class UnsettledService:
    """The core unit whose final sampled state refused a snapshot (#226).

    Only bounded systemd vocabulary is kept, so it can be shown in diagnostics.
    """

    component: str
    active_state: str
    sub_state: str

    def __post_init__(self) -> None:
        if (
            self.component not in _CORE_COMPONENT_ORDER
            or self.active_state not in _KNOWN_ACTIVE_STATES
            or not isinstance(self.sub_state, str)
            or _SUB_STATE.fullmatch(self.sub_state) is None
        ):
            raise ValueError("invalid_unsettled_service")


_SNAPSHOT_PROBE_STEPS = frozenset(
    {"layout", "environment", "version", "bridge_unit", "wifi_unit", "bus_unit"}
)
_SNAPSHOT_PROBE_REASONS = frozenset(
    {
        "not_symlink",
        "is_enabled_unexpected",
        "systemctl_show_failed",
        "systemctl_show_malformed",
        "deadline_exceeded",
        "call_timeout",
        "sample_gap",
        "file_invalid",
        "file_short_read",
        "file_grew",
        "unsettled_service",
    }
)


@dataclass(frozen=True, slots=True)
class SnapshotProbeDetail:
    """Secret-free, allowlisted refusing branch of ``snapshot_probe_failed`` (#406)."""

    step: str
    exit_status: int | None = None
    transport_error: str | None = None
    reason: str | None = None

    def __post_init__(self) -> None:
        if (
            self.step not in _SNAPSHOT_PROBE_STEPS
            or (self.exit_status is not None and type(self.exit_status) is not int)
            or (
                self.transport_error is not None
                and (
                    not isinstance(self.transport_error, str)
                    or (
                        self.transport_error not in _KNOWN_TRANSPORT_CODES
                        and _TRANSPORT_CLASS_NAME.fullmatch(self.transport_error) is None
                    )
                )
            )
            or (self.reason is not None and self.reason not in _SNAPSHOT_PROBE_REASONS)
        ):
            raise ValueError("invalid_snapshot_probe_detail")

    def as_diagnostics(self) -> dict[str, object]:
        return {
            "step": self.step,
            "exit_status": self.exit_status,
            "transport_error": self.transport_error,
            "reason": self.reason,
        }


_SNAPSHOT_TIMING_REASONS = frozenset({"call_timeout", "sample_gap"})


def _parse_probe_reason(stderr: str) -> str | None:
    """Accept only an exact allowlisted final probe token; discard arbitrary stderr."""
    lines = [line.strip() for line in stderr.splitlines() if line.strip()]
    if not lines:
        return None
    token = lines[-1]
    return token if token in _SNAPSHOT_PROBE_REASONS else None


def is_snapshot_timing_retryable(result: RunResult) -> bool:
    """Return True only for a clean layout-timing exit eligible for #219 retry."""
    if result.interrupted or result.exit_status != SNAPSHOT_TIMING_EXIT or result.stdout != "":
        return False
    stripped = result.stderr.strip()
    return stripped == "" or stripped in _SNAPSHOT_TIMING_REASONS


class SnapshotProbeUnsettled(PanelOpError):
    """``snapshot_probe_failed`` because one core unit had not settled."""

    def __init__(self, service: UnsettledService) -> None:
        super().__init__("snapshot_probe_failed")
        self.service = service
        self.probe_detail = SnapshotProbeDetail(step="layout", reason="unsettled_service")


def _crash_looping(samples: Sequence[ServiceSample]) -> bool:
    if any(sample.sub_state in _CRASH_LOOP_SUB_STATES for sample in samples):
        return True
    restarts = [sample.restarts for sample in samples]
    first, last = restarts[0], restarts[-1]
    return (
        all(value is not None for value in restarts)
        and first is not None
        and last is not None
        and last - first >= 2
    )


def classify_service_samples(samples: Sequence[ServiceSample]) -> ServiceActivity:
    """Classify one unit's sampled states; refuse an unsettled final state.

    A unit is CRASH_LOOPING when any sample shows an ``auto-restart`` SubState,
    or when every sample reported NRestarts and it rose by at least 2. With the
    shipped RestartSec (5 s for the bridge, 10 s for the watchdogs) every real
    restart inside the window shows an ``auto-restart`` sample, so the NRestarts
    rule is only a backstop; a mixed sequence such as 3, None, 9 (one unknown
    reading) does not trigger it and classifies by the last sample, e.g. running.
    Otherwise the LAST sample decides: running -> RUNNING, stopped -> STOPPED,
    and a transitional or ``unknown`` state raises ``snapshot_probe_failed``.
    """
    if not samples:
        raise PanelOpError("snapshot_payload_invalid")
    if _crash_looping(samples):
        return ServiceActivity.CRASH_LOOPING
    if samples[-1].active_state in _RUNNING_ACTIVE_STATES:
        return ServiceActivity.RUNNING
    if samples[-1].active_state in _STOPPED_ACTIVE_STATES:
        return ServiceActivity.STOPPED
    raise PanelOpError("snapshot_probe_failed")


class PanelLayout(StrEnum):
    """Core installation layout captured before a fleet activation."""

    ABSENT = "absent"
    LEGACY_FIXED = "legacy_fixed"
    RELEASE_LINK = "release_link"


@dataclass(frozen=True, slots=True, repr=False)
class FileSnapshot:
    """Exact optional owned-file bytes and permission mode."""

    content: bytes | None
    mode: int | None

    def __post_init__(self) -> None:
        if self.content is None:
            if self.mode is not None:
                raise PanelOpError("invalid_panel_snapshot")
            return
        if (
            type(self.content) is not bytes
            or len(self.content) > MAX_SNAPSHOT_FILE_BYTES
            or type(self.mode) is not int
            or not 0 <= self.mode <= 0o777
        ):
            raise PanelOpError("invalid_panel_snapshot")
        object.__setattr__(self, "content", bytes(self.content))

    def __repr__(self) -> str:
        return "FileSnapshot(<redacted>)"


@dataclass(frozen=True, slots=True, repr=False)
class ServiceSnapshot:
    """Exact owned systemd unit and its independent enabled/active state."""

    unit_file: FileSnapshot
    enabled: bool
    active: bool

    def __post_init__(self) -> None:
        if (
            not isinstance(self.unit_file, FileSnapshot)
            or type(self.enabled) is not bool
            or type(self.active) is not bool
            or (self.unit_file.content is None and (self.enabled or self.active))
        ):
            raise PanelOpError("invalid_panel_snapshot")

    def __repr__(self) -> str:
        return "ServiceSnapshot(<redacted>)"


def _normalize_selected_components(
    selected_components: tuple[str, ...],
    *,
    allow_empty: bool = False,
    require_bridge: bool = True,
) -> tuple[str, ...]:
    if (
        not isinstance(selected_components, tuple)
        or (not selected_components and not allow_empty)
        or len(selected_components) > len(_CORE_COMPONENT_ORDER)
        or any(type(component_id) is not str for component_id in selected_components)
        or len(set(selected_components)) != len(selected_components)
        or any(component_id not in _CORE_COMPONENT_ORDER for component_id in selected_components)
        or (require_bridge and selected_components and COMPONENT_BRIDGE not in selected_components)
    ):
        raise PanelOpError("invalid_selected_components")
    chosen = set(selected_components)
    return tuple(component_id for component_id in _CORE_COMPONENT_ORDER if component_id in chosen)


@dataclass(frozen=True, slots=True, repr=False)
class PanelSnapshot:
    """Exact core-owned state needed for a verifiable rollback."""

    layout: PanelLayout
    active_release_target: str | None
    environment_file: FileSnapshot
    version_file: FileSnapshot
    bridge_service: ServiceSnapshot
    wifi_watchdog_service: ServiceSnapshot
    bus_watchdog_service: ServiceSnapshot
    selected_components: tuple[str, ...]
    baseline: RollbackBaseline | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.layout, PanelLayout)
            or not isinstance(self.environment_file, FileSnapshot)
            or not isinstance(self.version_file, FileSnapshot)
            or not isinstance(self.bridge_service, ServiceSnapshot)
            or not isinstance(self.wifi_watchdog_service, ServiceSnapshot)
            or not isinstance(self.bus_watchdog_service, ServiceSnapshot)
        ):
            raise PanelOpError("invalid_panel_snapshot")
        selected_invalid = False
        selected: tuple[str, ...] = ()
        try:
            selected = _normalize_selected_components(
                self.selected_components,
                allow_empty=True,
                require_bridge=self.layout is PanelLayout.RELEASE_LINK,
            )
        except PanelOpError:
            selected_invalid = True
        if selected_invalid:
            raise PanelOpError("invalid_panel_snapshot")
        if self.layout is PanelLayout.RELEASE_LINK:
            if (
                not isinstance(self.active_release_target, str)
                or _RELEASE_TARGET.fullmatch(self.active_release_target) is None
                or self.version_file.content is None
            ):
                raise PanelOpError("invalid_panel_snapshot")
        elif self.active_release_target is not None:
            raise PanelOpError("invalid_panel_snapshot")

        services = (
            (COMPONENT_BRIDGE, self.bridge_service),
            (COMPONENT_WIFI_WATCHDOG, self.wifi_watchdog_service),
            (COMPONENT_BUS_WATCHDOG, self.bus_watchdog_service),
        )
        selected_from_units = tuple(
            component_id
            for component_id, service in services
            if service.unit_file.content is not None
        )
        files_absent = (
            self.environment_file.content is None
            and self.version_file.content is None
            and not selected_from_units
        )
        if self.layout is PanelLayout.ABSENT:
            if not files_absent or selected:
                raise PanelOpError("invalid_panel_snapshot")
        elif selected != selected_from_units:
            raise PanelOpError("invalid_panel_snapshot")
        elif self.layout is PanelLayout.RELEASE_LINK and (
            self.environment_file.content is None or self.bridge_service.unit_file.content is None
        ):
            raise PanelOpError("invalid_panel_snapshot")
        object.__setattr__(self, "selected_components", selected)

    def __repr__(self) -> str:
        return "PanelSnapshot(<redacted>)"


def _valid_uuid4(value: object) -> bool:
    return (
        isinstance(value, UUID)
        and value.variant == RFC_4122
        and value.version == 4
        and UUID(value.hex) == value
    )


@dataclass(frozen=True, slots=True)
class StagedRelease:
    """One immutable, transaction-unique release prepared on a panel."""

    version: str
    transaction_id: UUID
    release_target: str
    selected_components: tuple[str, ...]

    def __post_init__(self) -> None:
        if (
            not isinstance(self.version, str)
            or _VERSION.fullmatch(self.version) is None
            or not _valid_uuid4(self.transaction_id)
        ):
            raise PanelOpError("invalid_staged_release")
        expected_target = f"{PANEL_RELEASES_DIR}/{self.version}--{self.transaction_id.hex}"
        if self.release_target != expected_target:
            raise PanelOpError("invalid_staged_release")
        object.__setattr__(
            self,
            "selected_components",
            _normalize_selected_components(self.selected_components),
        )


async def _provisioning_run(
    shell: PanelShell,
    command: str,
    error_code: str,
) -> RunResult:
    """Run a fixed provisioning command without retaining transport details."""
    failed = False
    transport_error: str | None = None
    result: RunResult | None = None
    try:
        if error_code.startswith(("baseline_", "rollback_")):
            process = await shell.start(command)
            settlement = asyncio.create_task(process.wait())
            try:
                result = await asyncio.shield(settlement)
            except BaseException:
                process.terminate()
                closing = asyncio.create_task(shell.close())
                while not closing.done():
                    try:
                        await asyncio.shield(closing)
                    except (asyncio.CancelledError, Exception):
                        pass
                if not closing.cancelled():
                    closing.exception()
                # The shared operation lock must not be released while a remote
                # restore could still write. The next panel generation fences reuse.
                while not settlement.done():
                    try:
                        await asyncio.shield(settlement)
                    except (asyncio.CancelledError, Exception):
                        pass
                if not settlement.cancelled():
                    settlement.exception()
                raise
        else:
            result = await shell.run(command)
    except asyncio.CancelledError:
        raise
    except PanelOpError as error:
        if error.authoritative:
            raise
        failed = True
        transport_error = _transport_error_name(error)
    except Exception as error:
        failed = True
        transport_error = _transport_error_name(error)
    if failed or result is None or result.exit_status != 0:
        exit_status = None if result is None else result.exit_status
        stderr = "" if result is None else result.stderr
        command = "<redacted>"
        result = None
        refusal = PanelOpError(error_code, exit_status=exit_status, stderr=stderr)
        refusal.transport_error = transport_error
        raise refusal
    return result


# Fixed writer-fence codes safe to show verbatim. Any other error is named only
# by its class, since an exception message is arbitrary text.
_KNOWN_TRANSPORT_CODES = frozenset({"panel_writer_unsettled", "concurrent_panel_writer"})
_TRANSPORT_CLASS_NAME = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,63}")


def _transport_error_name(error: Exception) -> str:
    """Name a transport or guard error by an allowlisted code or its class, never a message."""
    if isinstance(error, PanelWriterError | PanelOpError):
        code = str(error).split(":", 1)[0]
        if code in _KNOWN_TRANSPORT_CODES:
            return code
    name = type(error).__name__
    return name if _TRANSPORT_CLASS_NAME.fullmatch(name) else "unknown"


async def _provisioning_put_dir(
    shell: PanelShell,
    local_dir: str,
    remote_dir: str,
    error_code: str,
) -> None:
    failed = False
    try:
        await shell.put_dir(local_dir, remote_dir)
    except asyncio.CancelledError:
        raise
    except Exception:
        failed = True
    if failed:
        local_dir = "<redacted>"
        remote_dir = "<redacted>"
        raise PanelOpError(error_code)


async def _provisioning_put_bytes(
    shell: PanelShell,
    data: bytes,
    remote_path: str,
    mode: int,
    error_code: str,
) -> None:
    failed = False
    try:
        await shell.put_bytes(data, remote_path, mode)
    except asyncio.CancelledError:
        raise
    except Exception:
        failed = True
    if failed:
        data = b""
        remote_path = "<redacted>"
        raise PanelOpError(error_code)


SNAPSHOT_TIMING_EXIT = 46


def _layout_probe_command(sampling: SnapshotSampling = SNAPSHOT_SAMPLING) -> str:
    """Return the on-panel layout probe plus bounded service-state sampler.

    The heredoc runs on the panel's Python 3.10. Each round is ONE batched
    ``systemctl show`` for the three core units; any malformed reading, failed or
    timed-out call, missed deadline, or observation span over 4 s fails closed.
    Only a timing failure without prior instability permits a fresh window.
    """
    legacy_paths = (
        PANEL_ENV_FILE,
        PANEL_VERSION_FILE,
        PANEL_UNIT_FILE,
        PANEL_WIFI_WATCHDOG_UNIT_FILE,
        PANEL_BUS_WATCHDOG_UNIT_FILE,
        PANEL_APP_DIR,
        PANEL_VENDOR_DIR,
        PANEL_WIFI_WATCHDOG_DIR,
        PANEL_BUS_WATCHDOG_DIR,
    )
    services = tuple(
        (component_id, service_name) for component_id, service_name, _ in _CORE_SERVICES
    )
    unit_choices = (
        (PANEL_UNIT_FILE, _STAGED_UNIT),
        (
            PANEL_WIFI_WATCHDOG_UNIT_FILE,
            f"{PANEL_WIFI_WATCHDOG_DIR}/{WIFI_WATCHDOG_SERVICE_NAME}.service",
        ),
        (
            PANEL_BUS_WATCHDOG_UNIT_FILE,
            f"{PANEL_BUS_WATCHDOG_DIR}/{BUS_WATCHDOG_SERVICE_NAME}.service",
        ),
    )
    return (
        f"{_PANEL_PYTHON} - <<'BRILLIANT_MQTT_SNAPSHOT'\n"
        "import json, os, re, subprocess, sys, time\n"
        "def fail(code, reason):\n"
        "    sys.stderr.write(reason + '\\n')\n"
        "    raise SystemExit(code)\n"
        "started = time.monotonic()\n"
        f"deadline = started + {float(sampling.deadline_seconds)!r}\n"
        f"window = {float(sampling.window_seconds)!r}\n"
        f"interval = {float(sampling.interval_seconds)!r}\n"
        f"call_timeout = {float(sampling.call_timeout_seconds)!r}\n"
        f"minimum_rounds = {sampling.minimum_samples!r}\n"
        f"maximum_rounds = {sampling.maximum_rounds!r}\n"
        f"maximum_gap = {_MAX_SAMPLE_GAP_SECONDS!r}\n"
        f"known_states = {tuple(sorted(_KNOWN_ACTIVE_STATES))!r}\n"
        f"stopped_states = {tuple(sorted(_STOPPED_ACTIVE_STATES))!r}\n"
        f"running_states = {tuple(sorted(_RUNNING_ACTIVE_STATES))!r}\n"
        f"restart_states = {tuple(sorted(_CRASH_LOOP_SUB_STATES))!r}\n"
        f"sub_state_pattern = re.compile({_SUB_STATE_PATTERN!r})\n"
        f"restarts_pattern = re.compile({_RESTARTS_PATTERN!r})\n"
        "properties = ('ActiveState', 'SubState', 'NRestarts')\n"
        f"current = {PANEL_CURRENT_LINK!r}\n"
        f"legacy_paths = {legacy_paths!r}\n"
        f"services = {services!r}\n"
        "if os.path.lexists(current):\n"
        "    if not os.path.islink(current):\n"
        "        fail(41, 'not_symlink')\n"
        "    layout = 'release_link'\n"
        "    target = os.readlink(current)\n"
        "    selections = []\n"
        f"    for unit, staged in {unit_choices!r}:\n"
        "        if not os.path.exists(unit): unit = staged\n"
        "        if os.path.isfile(unit):\n"
        "            with open(unit, 'rb') as selected:\n"
        f"                selections.append({f'{PANEL_CURRENT_LINK}/'.encode()!r} "
        "in selected.read())\n"
        "    if selections and not any(selections):\n"
        "        layout, target = 'legacy_fixed', None\n"
        "else:\n"
        "    legacy = any(os.path.lexists(path) for path in legacy_paths)\n"
        "    layout = 'legacy_fixed' if legacy else 'absent'\n"
        "    target = None\n"
        f"timing_exit = {SNAPSHOT_TIMING_EXIT}\n"
        "def systemctl(*arguments):\n"
        "    try:\n"
        "        return subprocess.run(\n"
        "            ('systemctl',) + arguments,\n"
        "            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,\n"
        "            check=False, text=True, timeout=call_timeout,\n"
        "        )\n"
        "    except subprocess.TimeoutExpired:\n"
        "        fail(timing_exit, 'call_timeout')\n"
        "enabled = {}\n"
        "for component_id, service_name in services:\n"
        "    value = systemctl('is-enabled', service_name).stdout.strip()\n"
        # Older systemd can leave stdout empty for is-enabled on an absent unit,
        # so default that case to "not-found".
        "    if not value:\n"
        "        value = 'not-found'\n"
        "    if value in ('alias', 'enabled', 'enabled-runtime', 'linked',\n"
        "                 'linked-runtime'):\n"
        "        enabled[component_id] = True\n"
        "    elif value in ('disabled', 'generated', 'indirect', 'masked', 'not-found',\n"
        "                   'static', 'transient'):\n"
        "        enabled[component_id] = False\n"
        "    else:\n"
        "        fail(45, 'is_enabled_unexpected')\n"
        "names = tuple(service_name for _, service_name in services)\n"
        "def sample_round():\n"
        "    result = systemctl('show', '-p', 'ActiveState', '-p', 'SubState',\n"
        "                       '-p', 'NRestarts', *names)\n"
        "    output = result.stdout\n"
        "    if result.returncode != 0 or not output.endswith('\\n'):\n"
        "        fail(45, 'systemctl_show_failed')\n"
        "    blocks = output[:-1].split('\\n\\n')\n"
        "    if len(blocks) != len(names):\n"
        "        fail(45, 'systemctl_show_malformed')\n"
        "    readings = []\n"
        "    for block in blocks:\n"
        "        values = {}\n"
        "        for line in block.split('\\n'):\n"
        "            key, separator, value = line.partition('=')\n"
        "            if not separator or key not in properties or key in values:\n"
        "                fail(45, 'systemctl_show_malformed')\n"
        "            values[key] = value\n"
        "        if len(values) != len(properties):\n"
        "            fail(45, 'systemctl_show_malformed')\n"
        "        if values['ActiveState'] not in known_states:\n"
        "            fail(45, 'systemctl_show_malformed')\n"
        "        if sub_state_pattern.fullmatch(values['SubState']) is None:\n"
        "            fail(45, 'systemctl_show_malformed')\n"
        "        restarts = values['NRestarts']\n"
        # systemd prints an unset counter as `[not set]` (or nothing): unknown.
        "        if restarts in ('', '[not set]'):\n"
        "            restarts = ''\n"
        "        elif restarts_pattern.fullmatch(restarts) is None:\n"
        "            fail(45, 'systemctl_show_malformed')\n"
        "        readings.append((values['ActiveState'], values['SubState'], restarts))\n"
        "    return readings\n"
        "samples = {component_id: [] for component_id, _ in services}\n"
        "rounds = 0\n"
        "quiet_rounds = 0\n"
        "previous_round = None\n"
        "restart_seen = False\n"
        # The window starts here, after the enabled reads, so slow is-enabled
        # calls cannot shrink it; the deadline still counts from script start.
        "sampling_started = time.monotonic()\n"
        "while True:\n"
        "    round_started = time.monotonic()\n"
        "    if round_started >= deadline:\n"
        "        fail(45, 'deadline_exceeded')\n"
        "    if previous_round is not None and round_started - previous_round > maximum_gap:\n"
        "        fail(timing_exit, 'sample_gap')\n"
        "    readings = sample_round()\n"
        "    for (component, _), reading in zip(services, readings):\n"
        "        if (reading[:2] not in (('active', 'running'), ('inactive', 'dead'))\n"
        "                or not reading[2] or (samples[component] and\n"
        "                '|'.join(reading) != samples[component][0])):\n"
        "            timing_exit = 45\n"
        # A unit can be read anywhere inside a batched call: bound the whole
        # previous-start to current-end span, not just each call or start gap.
        "    earliest_read = round_started if previous_round is None else previous_round\n"
        "    finished = time.monotonic()\n"
        "    if finished > deadline:\n"
        "        fail(45, 'deadline_exceeded')\n"
        "    if finished - earliest_read > maximum_gap:\n"
        "        fail(timing_exit, 'sample_gap')\n"
        "    previous_round = round_started\n"
        "    rounds += 1\n"
        "    for (component_id, _), reading in zip(services, readings):\n"
        "        if reading[1] in restart_states or (samples[component_id] and\n"
        "                reading[2] != samples[component_id][0].split('|')[2]):\n"
        "            restart_seen = True\n"
        "        samples[component_id].append('|'.join(reading))\n"
        "    if all(reading[0] in stopped_states for reading in readings):\n"
        "        quiet_rounds += 1\n"
        "    else:\n"
        "        quiet_rounds = 0\n"
        "    if rounds >= maximum_rounds:\n"
        "        break\n"
        "    if rounds >= minimum_rounds:\n"
        "        if quiet_rounds >= 2:\n"
        "            break\n"
        "        if finished - sampling_started >= window:\n"
        "            states = [reading[0] for reading in readings]\n"
        "            if restart_seen or 'activating' not in states or not all(\n"
        "                state in running_states + stopped_states + ('activating',)\n"
        "                for state in states\n"
        "            ):\n"
        "                break\n"
        "    time.sleep(interval)\n"
        "print(json.dumps(\n"
        "    {'active_release_target': target, 'enabled': enabled, 'layout': layout,\n"
        "     'samples': samples},\n"
        "    sort_keys=True, separators=(',', ':'),\n"
        "))\n"
        "BRILLIANT_MQTT_SNAPSHOT"
    )


def _file_probe_command(path: str, maximum_bytes: int) -> str:
    return (
        f"{_PANEL_PYTHON} - <<'BRILLIANT_MQTT_FILE_SNAPSHOT'\n"
        "import base64, errno, json, os, stat, sys\n"
        "def fail(code, reason):\n"
        "    sys.stderr.write(reason + '\\n')\n"
        "    raise SystemExit(code)\n"
        f"path = {path!r}\n"
        f"maximum = {maximum_bytes}\n"
        "try:\n"
        "    descriptor = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)\n"
        "except FileNotFoundError:\n"
        '    print(\'{"content":null,"mode":null,"present":false}\')\n'
        "    raise SystemExit(0)\n"
        "except OSError as error:\n"
        "    if error.errno == errno.ENOENT:\n"
        '        print(\'{"content":null,"mode":null,"present":false}\')\n'
        "        raise SystemExit(0)\n"
        "    raise\n"
        "try:\n"
        "    metadata = os.fstat(descriptor)\n"
        "    if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > maximum:\n"
        "        fail(42, 'file_invalid')\n"
        "    chunks = []\n"
        "    remaining = metadata.st_size\n"
        "    while remaining:\n"
        "        chunk = os.read(descriptor, min(remaining, 65536))\n"
        "        if not chunk:\n"
        "            fail(43, 'file_short_read')\n"
        "        chunks.append(chunk)\n"
        "        remaining -= len(chunk)\n"
        "    if os.read(descriptor, 1):\n"
        "        fail(44, 'file_grew')\n"
        "finally:\n"
        "    os.close(descriptor)\n"
        "content = b''.join(chunks)\n"
        "print(json.dumps(\n"
        "    {'content': base64.b64encode(content).decode('ascii'),\n"
        "     'mode': stat.S_IMODE(metadata.st_mode), 'present': True},\n"
        "    sort_keys=True, separators=(',', ':'),\n"
        "))\n"
        "BRILLIANT_MQTT_FILE_SNAPSHOT"
    )


# Tests install a fast sampler by monkeypatching this global (ha/tests/conftest.py),
# so snapshot_panel must read it through the module global at call time.
SNAPSHOT_LAYOUT_COMMAND = _layout_probe_command()
SNAPSHOT_FILE_COMMANDS = {
    "environment": _file_probe_command(PANEL_ENV_FILE, MAX_SNAPSHOT_FILE_BYTES),
    "version": _file_probe_command(PANEL_VERSION_FILE, _MAX_VERSION_BYTES),
    "bridge_unit": _file_probe_command(PANEL_UNIT_FILE, MAX_SNAPSHOT_FILE_BYTES),
    "wifi_unit": _file_probe_command(
        PANEL_WIFI_WATCHDOG_UNIT_FILE,
        MAX_SNAPSHOT_FILE_BYTES,
    ),
    "bus_unit": _file_probe_command(
        PANEL_BUS_WATCHDOG_UNIT_FILE,
        MAX_SNAPSHOT_FILE_BYTES,
    ),
}


def _json_object(
    raw: str, expected_keys: frozenset[str], maximum_bytes: int
) -> dict[str, object] | None:
    if not isinstance(raw, str):
        return None
    try:
        wire_size = len(raw.encode("utf-8"))
    except UnicodeError:
        return None
    if wire_size > maximum_bytes:
        return None

    def object_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
        value: dict[str, object] = {}
        for key, item in pairs:
            if type(key) is not str or key in value:
                raise ValueError
            value[key] = item
        return value

    try:
        value = json.loads(
            raw,
            object_pairs_hook=object_pairs,
            parse_constant=lambda _value: (_ for _ in ()).throw(ValueError()),
        )
    except (
        UnicodeError,
        ValueError,
        TypeError,
        RecursionError,
        json.JSONDecodeError,
    ):
        return None
    if type(value) is not dict or frozenset(value) != expected_keys:
        return None
    return value


def _parse_service_enabled(raw: object) -> dict[str, bool] | None:
    if type(raw) is not dict or frozenset(raw) != frozenset(_CORE_COMPONENT_ORDER):
        return None
    enabled: dict[str, bool] = {}
    for component_id in _CORE_COMPONENT_ORDER:
        value = raw.get(component_id)
        if type(value) is not bool:
            return None
        enabled[component_id] = value
    return enabled


def _parse_service_samples(raw: object) -> dict[str, tuple[ServiceSample, ...]] | None:
    """Strictly parse the sampler's per-component rounds (2-32, equal length)."""
    if type(raw) is not dict or frozenset(raw) != frozenset(_CORE_COMPONENT_ORDER):
        return None
    parsed: dict[str, tuple[ServiceSample, ...]] = {}
    for component_id in _CORE_COMPONENT_ORDER:
        values = raw.get(component_id)
        if (
            type(values) is not list
            or not SNAPSHOT_SAMPLING.minimum_samples <= len(values) <= _MAX_SAMPLE_ROUNDS
        ):
            return None
        samples = tuple(ServiceSample.parse(value) for value in values)
        complete = tuple(sample for sample in samples if sample is not None)
        if len(complete) != len(samples):
            return None
        parsed[component_id] = complete
    if len({len(samples) for samples in parsed.values()}) != 1:
        return None
    return parsed


def _parse_file_snapshot(raw: str, maximum_bytes: int) -> FileSnapshot | None:
    value = _json_object(
        raw,
        frozenset({"content", "mode", "present"}),
        MAX_SNAPSHOT_WIRE_BYTES,
    )
    if value is None or type(value["present"]) is not bool:
        return None
    if value["present"] is False:
        if value["content"] is not None or value["mode"] is not None:
            return None
        return FileSnapshot(content=None, mode=None)
    encoded = value["content"]
    mode = value["mode"]
    if (
        not isinstance(encoded, str)
        or not encoded.isascii()
        or type(mode) is not int
        or not 0 <= mode <= 0o777
    ):
        return None
    try:
        content = base64.b64decode(encoded, validate=True)
    except (binascii.Error, ValueError):
        return None
    if len(content) > maximum_bytes or base64.b64encode(content).decode("ascii") != encoded:
        return None
    return FileSnapshot(content=content, mode=mode)


async def _snapshot_probe_run(shell: PanelShell, command: str, step: str) -> RunResult:
    """Run one snapshot probe step and attach its allowlisted refusal branch (#406)."""
    try:
        return await _provisioning_run(shell, command, "snapshot_probe_failed")
    except PanelOpError as error:
        if str(error).split(":", 1)[0] == "snapshot_probe_failed":
            error.probe_detail = SnapshotProbeDetail(
                step=step,
                exit_status=error.exit_status,
                transport_error=error.transport_error,
                reason=_parse_probe_reason(error.stderr),
            )
        raise


async def snapshot_panel(shell: PanelShell) -> PanelSnapshot:
    """Capture bounded, exact rollback state for the three fleet-owned services.

    Each core unit is sampled over a bounded window (see ``SnapshotSampling``).
    A crash-looping unit raises
    ``service_crash_looping`` before any file probe: no safe rollback baseline
    exists for a bridge that cannot stay up, and accepting it would leave a later
    rollback waiting forever for its health. Missing agent files do not prove
    systemd absence: a loaded, disabled unit can still be auto-restarting.
    """
    layout_result = await _snapshot_probe_run(shell, SNAPSHOT_LAYOUT_COMMAND, "layout")
    layout_value = _json_object(
        layout_result.stdout,
        frozenset({"active_release_target", "enabled", "layout", "samples"}),
        _MAX_LAYOUT_WIRE_BYTES,
    )
    if layout_value is None:
        raise PanelOpError("snapshot_payload_invalid")
    enabled = _parse_service_enabled(layout_value["enabled"])
    samples = _parse_service_samples(layout_value["samples"])
    raw_layout = layout_value["layout"]
    if not isinstance(raw_layout, str):
        layout = None
    else:
        try:
            layout = PanelLayout(raw_layout)
        except ValueError:
            layout = None
    target = layout_value["active_release_target"]
    if (
        layout is None
        or enabled is None
        or samples is None
        or (target is not None and not isinstance(target, str))
    ):
        raise PanelOpError("snapshot_payload_invalid")
    # Crash evidence outranks an unsettled final state on any other unit.
    if any(_crash_looping(samples[component_id]) for component_id in _CORE_COMPONENT_ORDER):
        raise PanelOpError("service_crash_looping")
    activities: dict[str, ServiceActivity] = {}
    for component_id in _CORE_COMPONENT_ORDER:
        try:
            activities[component_id] = classify_service_samples(samples[component_id])
        except PanelOpError as error:
            if str(error) != "snapshot_probe_failed":
                raise
            final = samples[component_id][-1]
            raise SnapshotProbeUnsettled(
                UnsettledService(component_id, final.active_state, final.sub_state)
            ) from None
    states = {
        component_id: (
            enabled[component_id],
            activities[component_id] is ServiceActivity.RUNNING,
        )
        for component_id in _CORE_COMPONENT_ORDER
    }

    parsed_files: dict[str, FileSnapshot] = {}
    for key, command in SNAPSHOT_FILE_COMMANDS.items():
        result = await _snapshot_probe_run(shell, command, key)
        maximum = _MAX_VERSION_BYTES if key == "version" else MAX_SNAPSHOT_FILE_BYTES
        parsed = _parse_file_snapshot(result.stdout, maximum)
        if parsed is None:
            raise PanelOpError("snapshot_payload_invalid")
        parsed_files[key] = parsed

    snapshot_values_invalid = False
    bridge: ServiceSnapshot | None = None
    wifi: ServiceSnapshot | None = None
    bus: ServiceSnapshot | None = None
    try:
        bridge = ServiceSnapshot(
            parsed_files["bridge_unit"],
            enabled=states[COMPONENT_BRIDGE][0],
            active=states[COMPONENT_BRIDGE][1],
        )
        wifi = ServiceSnapshot(
            parsed_files["wifi_unit"],
            enabled=states[COMPONENT_WIFI_WATCHDOG][0],
            active=states[COMPONENT_WIFI_WATCHDOG][1],
        )
        bus = ServiceSnapshot(
            parsed_files["bus_unit"],
            enabled=states[COMPONENT_BUS_WATCHDOG][0],
            active=states[COMPONENT_BUS_WATCHDOG][1],
        )
    except Exception:
        snapshot_values_invalid = True
    if snapshot_values_invalid or bridge is None or wifi is None or bus is None:
        raise PanelOpError("snapshot_payload_invalid")
    selected = tuple(
        component_id
        for component_id, service in (
            (COMPONENT_BRIDGE, bridge),
            (COMPONENT_WIFI_WATCHDOG, wifi),
            (COMPONENT_BUS_WATCHDOG, bus),
        )
        if service.unit_file.content is not None
    )
    invalid = False
    snapshot: PanelSnapshot | None = None
    try:
        snapshot = PanelSnapshot(
            layout=layout,
            active_release_target=target,
            environment_file=parsed_files["environment"],
            version_file=parsed_files["version"],
            bridge_service=bridge,
            wifi_watchdog_service=wifi,
            bus_watchdog_service=bus,
            selected_components=selected,
        )
    except Exception:
        invalid = True
    if invalid or snapshot is None:
        raise PanelOpError("snapshot_payload_invalid")
    return snapshot


async def capture_baseline(
    shell: PanelShell,
    snapshot: PanelSnapshot,
    *,
    replacement_id: UUID | None = None,
    maximum_bytes: int = 32 * 1024 * 1024,
    maximum_entries: int = 4096,
    capture_seconds: int = 120,
    free_reserve: int = 32 * 1024 * 1024,
) -> PanelSnapshot:
    """Complete and publish the bounded code/config baseline before admitting writes."""
    if snapshot.baseline is not None:
        await verify_baseline(shell, snapshot)
        return snapshot
    if snapshot.layout is not PanelLayout.ABSENT and (
        not snapshot.bridge_service.active or snapshot.environment_file.content is None
    ):
        raise PanelOpError("baseline_correlation_unsupported")
    command = _identity_command(
        await _identity_source(),
        "import signal\n"
        f"signal.alarm({capture_seconds})\n"
        f"print(json.dumps(capture_baseline(Path({PANEL_VAR_DIR!r}), "
        f"{(replacement_id or uuid4()).hex!r}, "
        f"maximum_bytes={maximum_bytes}, maximum_entries={maximum_entries}, "
        f"capture_seconds={capture_seconds}, free_reserve={free_reserve})))",
        "BRILLIANT_BASELINE_CAPTURE",
    )
    result = await _provisioning_run(shell, command, "baseline_capture_failed")
    try:
        if len(result.stdout) > 16384:
            raise ValueError
        baseline = RollbackBaseline.from_dict(json.loads(result.stdout))
    except (ValueError, TypeError):
        raise PanelOpError("baseline_capture_invalid") from None
    if replacement_id is not None and baseline.identifier != replacement_id.hex:
        raise PanelOpError("baseline_capture_invalid")
    captured = replace(snapshot, baseline=baseline)
    failure: Exception | asyncio.CancelledError | None = None
    try:
        observed = await snapshot_panel(shell)
        if observed != snapshot:
            raise PanelOpError("baseline_changed")
    except (Exception, asyncio.CancelledError) as error:
        failure = error
    if failure is None:
        return captured
    # The published archive/pin never authorised a mutation, so retire it now
    # instead of leaving a stranded baseline that blocks this panel.
    finalized, cancellation = await _settled_finalize(shell, captured)
    if not finalized:
        _LOGGER.warning(
            "baseline_capture_interrupted: unused rollback baseline may remain; "
            "preserve any journal and baseline; see docs/canary-rollback.md"
        )
    if isinstance(failure, asyncio.CancelledError):
        raise failure
    if cancellation is not None:
        raise cancellation
    if not finalized:
        raise PanelOpError("baseline_capture_interrupted") from None
    raise failure


_BASELINE_FINALIZE_SECONDS = 120.0


async def _settled_finalize(
    shell: PanelShell, snapshot: PanelSnapshot
) -> tuple[bool, asyncio.CancelledError | None]:
    """Finalize a just-published baseline, shielded and bounded.

    An outer cancellation waits for the finalize to settle and is returned, never
    swallowed. Past the bound the finalize is cancelled, which terminates the
    remote process and fences the shell (see ``_provisioning_run``).
    """

    async def finalize() -> bool:
        # HA reports exceptions from cancelled shields. Keep remote failures
        # inside this task and report only the sanitized capture outcome.
        try:
            await asyncio.wait_for(
                _baseline_action(shell, snapshot, "finalize"), _BASELINE_FINALIZE_SECONDS
            )
        except (Exception, asyncio.CancelledError):
            return False
        return True

    task = asyncio.create_task(finalize())
    owner = asyncio.current_task()
    initial_cancellations = owner.cancelling() if owner is not None else 0
    cancellation: asyncio.CancelledError | None = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as error:
            # A completed child can race owner cancellation. A cancelled child
            # alone is cleanup failure; an old handled owner cancel is not new intent.
            if not task.cancelled() or (
                owner is not None and owner.cancelling() > initial_cancellations
            ):
                cancellation = error
        except Exception:
            pass
    finalized = not task.cancelled() and task.exception() is None and task.result()
    return finalized, cancellation


async def _baseline_action(shell: PanelShell, snapshot: PanelSnapshot, action: str) -> None:
    baseline = snapshot.baseline
    if baseline is None:
        raise PanelOpError("baseline_incomplete")
    command = _identity_command(
        await _identity_source(),
        f"baseline_action(Path({PANEL_VAR_DIR!r}), {baseline.identifier!r}, "
        f"{baseline.digest!r}, {action!r})",
        "BRILLIANT_BASELINE_ACTION",
    )
    await _provisioning_run(shell, command, "baseline_" + action + "_failed")


async def verify_baseline(shell: PanelShell, snapshot: PanelSnapshot) -> None:
    await _baseline_action(shell, snapshot, "verify")


async def finalize_baseline(shell: PanelShell, snapshot: PanelSnapshot) -> None:
    await _baseline_action(shell, snapshot, "finalize")


def candidate_release_absent_command(target: str, temporary: str) -> str:
    """Panel probe: 1 if either candidate path exists, including a dangling symlink.

    The heredoc body runs on the panel interpreter. Older controls are not
    guaranteed a recent pathlib, so this matches the layout probe: ``os.path.lexists``,
    with no f-strings or walrus operators in the panel script. The f-string here
    is evaluated on Home Assistant before the script is sent.
    """
    if "\n" in target or "\n" in temporary or "\x00" in target or "\x00" in temporary:
        raise PanelOpError("baseline_invalid")
    return (
        f"{_PANEL_PYTHON} - <<'BRILLIANT_CANDIDATE_ABSENT'\n"
        "import os\n"
        f"paths = ({target!r}, {temporary!r})\n"
        "print(int(any(os.path.lexists(path) for path in paths)))\n"
        "BRILLIANT_CANDIDATE_ABSENT"
    )


async def prove_unactivated_capture(
    shell: PanelShell,
    snapshot: PanelSnapshot,
    *,
    version: str,
    transaction_id: UUID,
) -> None:
    """Prove a pre-activation capture still matches the panel and no candidate exists.

    ``check_restored`` compares the live owned tree with the capture. The
    transaction release directory must also be absent: staging has not run, so
    discarding the archive cannot hide a candidate.
    """
    if (
        snapshot.baseline is None
        or _VERSION.fullmatch(version) is None
        or not _valid_uuid4(transaction_id)
    ):
        raise PanelOpError("baseline_invalid")
    await verify_baseline(shell, snapshot)
    await _baseline_action(shell, snapshot, "check_restored")
    target = f"{PANEL_RELEASES_DIR}/{version}--{transaction_id.hex}"
    temporary = f"{PANEL_RELEASES_DIR}/.{version}--{transaction_id.hex}.tmp"
    result = await _provisioning_run(
        shell,
        candidate_release_absent_command(target, temporary),
        "baseline_read_failed",
    )
    if result.stdout.strip() != "0":
        raise PanelOpError("baseline_candidate_present")


_BROKER_REACHABILITY = frozenset({"ok", "dns", "connection_refused", "timeout", "connect"})


def broker_reachability_command(host: str, port: int, *, timeout_seconds: float = 5.0) -> str:
    """Build a read-only panel probe for broker DNS and TCP reachability."""
    if (
        not isinstance(host, str)
        or not host
        or len(host) > 253
        or any(ord(char) < 33 or ord(char) == 127 for char in host)
        or type(port) is not int
        or not 1 <= port <= 65535
        or type(timeout_seconds) is not float
        or not 0.1 <= timeout_seconds <= 30.0
    ):
        raise PanelOpError("broker_reachability_invalid")
    return (
        f"{_PANEL_PYTHON} - <<'BRILLIANT_BROKER_REACH'\n"
        "import socket\n"
        "import time\n"
        f"host = {host!r}\n"
        f"port = {port!r}\n"
        f"timeout = {timeout_seconds!r}\n"
        "def classify():\n"
        "    try:\n"
        "        infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)\n"
        "    except socket.gaierror:\n"
        "        return 'dns'\n"
        "    if not infos:\n"
        "        return 'dns'\n"
        "    saw_refused = False\n"
        "    saw_timeout = False\n"
        "    deadline = time.monotonic() + timeout\n"
        "    for index, info in enumerate(infos):\n"
        "        remaining = deadline - time.monotonic()\n"
        "        if remaining <= 0:\n"
        "            saw_timeout = True\n"
        "            break\n"
        "        sock = None\n"
        "        try:\n"
        "            sock = socket.socket(info[0], info[1], info[2])\n"
        "            # Reserve a share of the bounded budget for every later address.\n"
        "            sock.settimeout(remaining / (len(infos) - index))\n"
        "            sock.connect(info[4])\n"
        "        except ConnectionRefusedError:\n"
        "            saw_refused = True\n"
        "        except TimeoutError:\n"
        "            saw_timeout = True\n"
        "        except OSError:\n"
        "            pass\n"
        "        else:\n"
        "            return 'ok'\n"
        "        finally:\n"
        "            if sock is not None:\n"
        "                sock.close()\n"
        "    if saw_refused:\n"
        "        return 'connection_refused'\n"
        "    if saw_timeout:\n"
        "        return 'timeout'\n"
        "    return 'connect'\n"
        "print(classify())\n"
        "BRILLIANT_BROKER_REACH"
    )


def interpret_broker_reachability(stdout: str) -> str:
    """Map one probe line to an allowlisted cause. Unexpected output fails closed."""
    token = stdout.strip()
    if token not in _BROKER_REACHABILITY:
        return "connect"
    return token


async def probe_broker_reachability(
    shell: PanelShell,
    host: str,
    port: int,
) -> str:
    """Resolve and TCP-connect to the broker from the panel. Read-only."""
    command = broker_reachability_command(host, port)
    result = await _provisioning_run(shell, command, "broker_reachability_failed")
    return interpret_broker_reachability(result.stdout)


async def check_rollback_slot(
    shell: PanelShell,
    expected: RollbackBaseline | None = None,
    *,
    replacement: RollbackBaseline | None = None,
) -> None:
    """Only rollover may admit a pair of exact, independently checked captures."""
    try:
        source = await asyncio.to_thread(Path(rollback_inventory.__file__).read_text)
        reference = expected.as_dict() if expected is not None else None
        second = f", {replacement.as_dict()!r}" if replacement else ""
        command = _identity_command(
            source,
            "import signal\nsignal.alarm(60)\n"
            f"print(inventory({PANEL_VAR_DIR!r}, {reference!r}{second}))",
            "BRILLIANT_BASELINE_INVENTORY",
        )
        async with asyncio.timeout(75):
            result = await _provisioning_run(shell, command, "baseline_read_failed")
    except (OSError, PanelOpError):
        raise PanelOpError("baseline_read_failed") from None
    allowed = {"ready\n", "occupied\n", "ambiguous\n"}
    if result.interrupted or result.stderr or result.stdout not in allowed:
        raise PanelOpError("baseline_read_failed")
    if result.stdout == "occupied\n" and expected is None:
        raise PanelOpError("baseline_admission_occupied")
    if result.stdout != "ready\n":
        raise PanelOpError("baseline_inventory_ambiguous")


async def baseline_retained(shell: PanelShell) -> bool:
    result = await _provisioning_run(
        shell,
        f"{_PANEL_PYTHON} - <<'BRILLIANT_BASELINE_RETAINED'\n"
        "from pathlib import Path\n"
        f"print(int(any(Path({PANEL_VAR_DIR!r}).glob('.rollback/[0-9a-f]*/complete.json'))))\n"
        "BRILLIANT_BASELINE_RETAINED",
        "baseline_read_failed",
    )
    if result.stdout.strip() not in {"0", "1"}:
        raise PanelOpError("baseline_read_failed")
    return result.stdout.strip() == "1"


async def restart_restored(
    shell: PanelShell,
    snapshot: PanelSnapshot,
    deployment_id: str,
    *,
    on_service_stopped: Callable[[], None],
) -> None:
    """Change only deployment correlation after exact restoration was verified."""
    if re.fullmatch(r"[0-9a-f]{32}", deployment_id) is None:
        raise PanelOpError("baseline_invalid")
    await _provisioning_run(shell, _stop_service_command(SERVICE_NAME), "rollback_service_failed")
    content = snapshot.environment_file.content
    if content is None or not snapshot.bridge_service.active:
        raise PanelOpError("baseline_correlation_unsupported")
    lines = content.splitlines(keepends=True)
    content = b"".join(
        line for line in lines if not line.strip().startswith(b"BRILLIANT_DEPLOYMENT_ID=")
    )
    if content and not content.endswith(b"\n"):
        content += b"\n"
    content += f"BRILLIANT_DEPLOYMENT_ID={deployment_id}\n".encode()
    transaction = uuid4()
    staged = StagedRelease(
        "recovery", transaction, f"{PANEL_RELEASES_DIR}/recovery--{transaction.hex}", ("bridge",)
    )
    await _restore_file(
        shell, PANEL_ENV_FILE, FileSnapshot(content, snapshot.environment_file.mode), staged
    )
    on_service_stopped()
    await _provisioning_run(shell, f"systemctl start {SERVICE_NAME}", "rollback_service_failed")


def _staged_temp_path(staged: StagedRelease) -> str:
    return f"{PANEL_RELEASES_DIR}/.{staged.version}--{staged.transaction_id.hex}.tmp"


def _release_mqtt_ca_path(staged: StagedRelease) -> str:
    return f"{staged.release_target}/mqtt-ca.pem"


def _release_mqtt_ca_digest_command(staged: StagedRelease, digest: str) -> str:
    if re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise PanelOpError("invalid_staged_release")
    path = f"{_staged_temp_path(staged)}/mqtt-ca.pem"
    return f"test \"$({_PANEL_SHA256SUM} -- {path})\" = '{digest}  {path}'"


def _mqtt_ca_environment_assignments(environment: str) -> tuple[str, ...]:
    assignments: list[str] = []
    for line in environment.split("\n"):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        key, separator, _value = stripped.partition("=")
        if separator and key.strip() == ENV_MQTT_TLS_CA_FILE:
            assignments.append(stripped)
    return tuple(assignments)


def _no_symlinks_command(root: str) -> str:
    """Reject symlinks while preserving a failing ``find`` exit status."""
    return f'links="$(find {root} -type l -print -quit)" && test -z "$links"'


def _release_validation_command(
    staged: StagedRelease,
    *,
    promoted: bool = False,
) -> str:
    """Validate the uploaded release without interpolating caller-controlled paths."""
    root = staged.release_target if promoted else _staged_temp_path(staged)
    required_files = (
        f"{root}/app/brilliant_mqtt/__main__.py",
        f"{root}/wifi_watchdog/brilliant_wifi_watchdog/run.py",
        f"{root}/bus_watchdog/brilliant_bus_watchdog/run.py",
        f"{root}/brilliant-mqtt-release.service",
        f"{root}/brilliant-wifi-watchdog-release.service",
        f"{root}/brilliant-bus-watchdog-release.service",
        f"{root}/brilliant-mqtt.env",
        f"{root}/VERSION",
    )
    checks = [
        f"test -d {root}",
        f"test ! -L {root}",
        f"test -d {root}/vendor",
        f"test ! -L {root}/vendor",
    ]
    for path in required_files:
        checks.extend((f"test -f {path}", f"test ! -L {path}"))
    mqtt_ca_file = f"{root}/mqtt-ca.pem"
    mqtt_ca_binding = f"{ENV_MQTT_TLS_CA_FILE}={_release_mqtt_ca_path(staged)}"
    mqtt_ca_assignment = rf"^[[:space:]]*{ENV_MQTT_TLS_CA_FILE}[[:space:]]*="
    checks.extend(
        (
            f'test "$(stat -c %a -- {root}/brilliant-mqtt.env)" = 600',
            f'test "$(cat -- {root}/VERSION)" = {staged.version}',
            (
                f"(if grep -Eq -- '{mqtt_ca_assignment}' {root}/brilliant-mqtt.env; then "
                f"test \"$(grep -Ec -- '{mqtt_ca_assignment}' "
                f'{root}/brilliant-mqtt.env)" = 1 && '
                f"grep -Fxq -- {mqtt_ca_binding} {root}/brilliant-mqtt.env && "
                f"test -f {mqtt_ca_file} && test ! -L {mqtt_ca_file} && "
                f'test "$(stat -c %a -- {mqtt_ca_file})" = 644; '
                f"else test ! -e {mqtt_ca_file} && test ! -L {mqtt_ca_file}; fi)"
            ),
            _no_symlinks_command(root),
        )
    )
    return " && ".join(checks)


def _shell_arg(value: str) -> str:
    """Quote one bounded value as an inert POSIX-shell argument."""
    if not isinstance(value, str) or "\0" in value:
        raise PanelOpError("invalid_preflight_request")
    return "'" + value.replace("'", "'\"'\"'") + "'"


def panel_preflight_launcher(
    shell: PanelShell,
    staged: StagedRelease,
) -> _PanelPreflightLauncher:
    """Build a launcher pinned to one validated immutable release."""
    if not isinstance(staged, StagedRelease):
        raise PanelOpError("invalid_staged_release")

    async def launch(raw_request: str) -> PanelProcess:
        request: PreflightRequest | None = None
        invalid = False
        try:
            request = PreflightRequest.from_json(raw_request)
        except Exception:
            invalid = True
        raw_request = "<redacted>"
        if invalid or request is None:
            raise PanelOpError("invalid_preflight_request")

        canonical_request = request.to_json()
        await _provisioning_run(
            shell,
            _release_validation_command(staged, promoted=True),
            "preflight_release_invalid",
        )
        release = staged.release_target
        command = (
            f"export PYTHONPATH={_shell_arg(f'{release}/app:{release}/vendor')} && "
            f"exec {_PANEL_PYTHON} -m brilliant_mqtt.preflight "
            f"--environment-file {_shell_arg(f'{release}/brilliant-mqtt.env')} "
            f"--request-json {_shell_arg(canonical_request)}"
        )
        process: PanelProcess | None = None
        failed = False
        try:
            process = await shell.start(command)
        except asyncio.CancelledError:
            raise
        except Exception:
            failed = True
        command = "<redacted>"
        canonical_request = "<redacted>"
        request = None
        if failed or process is None:
            raise PanelOpError("preflight_start_failed")
        return process

    return launch


def _stage_prepare_command(staged: StagedRelease) -> str:
    temporary = _staged_temp_path(staged)
    return (
        f"mkdir -p -- {PANEL_RELEASES_DIR} && "
        f"test -d {PANEL_RELEASES_DIR} && test ! -L {PANEL_RELEASES_DIR} && "
        f"rm -rf -- {temporary} && "
        f"test ! -e {staged.release_target} && test ! -L {staged.release_target}"
    )


def _stage_promote_command(staged: StagedRelease) -> str:
    temporary = _staged_temp_path(staged)
    return (
        f"{_PANEL_ATOMIC_MOVER} --no-clobber --no-target-directory -- "
        f"{temporary} {staged.release_target} && "
        f"test ! -e {temporary} && test ! -L {temporary} && "
        f"test -d {staged.release_target} && test ! -L {staged.release_target}"
    )


async def _settled_cleanup_run(shell: PanelShell, command: str) -> bool:
    """Run cleanup to settlement and report failure without losing cancellation."""
    cleanup_task = asyncio.create_task(shell.run(command))
    owner = asyncio.current_task()
    observed_cancellations = owner.cancelling() if owner is not None else 0
    cancellation: asyncio.CancelledError | None = None
    while not cleanup_task.done():
        try:
            await asyncio.shield(cleanup_task)
        except asyncio.CancelledError as error:
            current_cancellations = owner.cancelling() if owner is not None else 0
            if current_cancellations > observed_cancellations:
                cancellation = error
                observed_cancellations = current_cancellations
            if cleanup_task.done():
                break
        except Exception:
            break
    succeeded = False
    try:
        succeeded = cleanup_task.result().exit_status == 0
    except BaseException:
        pass
    command = "<redacted>"
    if cancellation is not None:
        raise cancellation from None
    return succeeded


async def stage_release(
    shell: PanelShell,
    local_payload_dir: str,
    version: str,
    environment: str,
    selected_components: tuple[str, ...],
    transaction_id: UUID,
    mqtt_ca: bytes | None = None,
) -> StagedRelease:
    """Upload and remotely validate one unique release without changing live state."""
    normalized = _normalize_selected_components(selected_components)
    if (
        not isinstance(version, str)
        or _VERSION.fullmatch(version) is None
        or not _valid_uuid4(transaction_id)
        or not isinstance(local_payload_dir, str)
        or not local_payload_dir
        or not isinstance(environment, str)
    ):
        raise PanelOpError("invalid_staged_release")
    staged = StagedRelease(
        version=version,
        transaction_id=transaction_id,
        release_target=f"{PANEL_RELEASES_DIR}/{version}--{transaction_id.hex}",
        selected_components=normalized,
    )
    encoding_failed = False
    environment_bytes = b""
    try:
        environment_bytes = environment.encode("utf-8")
    except UnicodeError:
        encoding_failed = True
    if encoding_failed or len(environment_bytes) > MAX_SNAPSHOT_FILE_BYTES:
        environment = "<redacted>"
        environment_bytes = b""
        raise PanelOpError("invalid_staged_release")
    mqtt_ca_path = _release_mqtt_ca_path(staged)
    expected_ca_assignment = f"{ENV_MQTT_TLS_CA_FILE}={mqtt_ca_path}"
    ca_assignments = _mqtt_ca_environment_assignments(environment)
    if mqtt_ca is None:
        valid_ca = not ca_assignments
    else:
        valid_ca = (
            type(mqtt_ca) is bytes
            and bool(mqtt_ca)
            and len(mqtt_ca) <= MAX_MQTT_CA_BYTES
            and b"PRIVATE KEY" not in mqtt_ca.upper()
            and ca_assignments == (expected_ca_assignment,)
        )
    if not valid_ca:
        environment = "<redacted>"
        environment_bytes = b""
        mqtt_ca = None
        raise PanelOpError("invalid_staged_release")
    mqtt_ca_digest = hashlib.sha256(mqtt_ca).hexdigest() if mqtt_ca is not None else None

    admission = await _guard_release(
        shell, local_payload_dir=local_payload_dir, components=normalized
    )
    if admission.noop:
        return staged
    if not all(admission.changes.values()):
        raise PanelOpError("release_selection_conflict")

    failure: BaseException | None = None
    try:
        await _provisioning_run(
            shell,
            _stage_prepare_command(staged),
            "stage_prepare_failed",
        )
        await _provisioning_put_dir(
            shell,
            local_payload_dir,
            _staged_temp_path(staged),
            "stage_upload_failed",
        )
        await _provisioning_run(
            shell,
            f"rm -f -- {_staged_temp_path(staged)}/mqtt-ca.pem",
            "stage_upload_failed",
        )
        await _provisioning_put_bytes(
            shell,
            environment_bytes,
            f"{_staged_temp_path(staged)}/brilliant-mqtt.env",
            0o600,
            "stage_upload_failed",
        )
        environment_bytes = b""
        environment = "<redacted>"
        if mqtt_ca is not None:
            await _provisioning_put_bytes(
                shell,
                mqtt_ca,
                f"{_staged_temp_path(staged)}/mqtt-ca.pem",
                0o644,
                "stage_upload_failed",
            )
            mqtt_ca = None
            await _provisioning_run(
                shell,
                _release_mqtt_ca_digest_command(staged, mqtt_ca_digest or ""),
                "stage_validation_failed",
            )
            mqtt_ca_digest = None
        await _provisioning_put_bytes(
            shell,
            version.encode("ascii"),
            f"{_staged_temp_path(staged)}/VERSION",
            0o644,
            "stage_upload_failed",
        )
        await _provisioning_run(
            shell,
            _release_validation_command(staged),
            "stage_validation_failed",
        )
        await _provisioning_run(
            shell,
            _stage_promote_command(staged),
            "stage_promotion_failed",
        )
    except BaseException as error:
        failure = error

    local_payload_dir = "<redacted>"
    environment = "<redacted>"
    environment_bytes = b""
    mqtt_ca = None
    mqtt_ca_digest = None
    if failure is not None:
        cleanup_succeeded = await _settled_cleanup_run(
            shell,
            _cleanup_staged_command(staged),
        )
        if not cleanup_succeeded:
            if not isinstance(failure, Exception):
                raise failure from None
            raise PanelOpError("staged_cleanup_failed")
        raise failure from None
    return staged


def _activation_paths(staged: StagedRelease) -> dict[str, tuple[str, str]]:
    suffix = f".fleet-{staged.transaction_id.hex}.tmp"
    return {
        "environment": (
            f"{staged.release_target}/brilliant-mqtt.env",
            f"{PANEL_ENV_FILE}{suffix}",
        ),
        "version": (
            f"{staged.release_target}/VERSION",
            f"{PANEL_VERSION_FILE}{suffix}",
        ),
        "bridge_unit": (
            f"{staged.release_target}/brilliant-mqtt-release.service",
            f"{PANEL_UNIT_FILE}{suffix}",
        ),
        "wifi_unit": (
            f"{staged.release_target}/brilliant-wifi-watchdog-release.service",
            f"{PANEL_WIFI_WATCHDOG_UNIT_FILE}{suffix}",
        ),
        "bus_unit": (
            f"{staged.release_target}/brilliant-bus-watchdog-release.service",
            f"{PANEL_BUS_WATCHDOG_UNIT_FILE}{suffix}",
        ),
    }


def _activation_prepare_command(staged: StagedRelease) -> str:
    paths = _activation_paths(staged)
    temporary_paths = " ".join(temporary for _, temporary in paths.values())
    operations = [f"rm -f -- {temporary_paths}"]
    for source, temporary in paths.values():
        operations.append(f"cp -- {source} {temporary}")
    operations.extend(
        (
            f"chmod 600 {paths['environment'][1]}",
            f"chmod 644 {paths['version'][1]}",
            f"chmod 644 {paths['bridge_unit'][1]}",
            f"chmod 644 {paths['wifi_unit'][1]}",
            f"chmod 644 {paths['bus_unit'][1]}",
        )
    )
    return " && ".join(operations)


def _stop_service_command(service_name: str) -> str:
    # Stop every unsettled state, including a crash-looping unit's `activating`
    # (auto-restart), which `is-active --quiet` reports as not running.
    settled = "|".join(sorted(_SETTLED_FOR_STOP_STATES))
    capture = f'state="$(systemctl is-active {service_name} 2>/dev/null || true)"; '
    return (
        f"{capture}"
        f'case "$state" in {settled}) ;; *) systemctl stop {service_name} ;; esac; '
        f"{capture}"
        f'case "$state" in {settled}) ;; *) exit 47 ;; esac'
    )


def _is_enabled_state_capture(service_name: str) -> str:
    return (
        f'state="$(systemctl is-enabled {service_name} 2>/dev/null || true)"; '
        '[ -z "$state" ] && state=not-found;'
    )


def _disabled_state_command(service_name: str) -> str:
    return (
        f"{_is_enabled_state_capture(service_name)} "
        'case "$state" in '
        "disabled|generated|indirect|masked|not-found|static|transient) ;; "
        "*) exit 48 ;; esac"
    )


def _disable_service_command(service_name: str) -> str:
    return (
        f"systemctl disable {service_name} >/dev/null 2>&1 || true; "
        f"{_disabled_state_command(service_name)}"
    )


def _activation_commit_command(staged: StagedRelease) -> str:
    paths = _activation_paths(staged)
    selected = set(staged.selected_components)
    current_temporary = f"{PANEL_CURRENT_LINK}.fleet-{staged.transaction_id.hex}.tmp"
    operations = [
        (
            f"if [ -e {PANEL_CURRENT_LINK} ] || [ -L {PANEL_CURRENT_LINK} ]; "
            f"then [ -L {PANEL_CURRENT_LINK} ]; fi"
        ),
        f"{_PANEL_ATOMIC_MOVER} --force --no-target-directory -- "
        f"{paths['environment'][1]} {PANEL_ENV_FILE}",
        f"{_PANEL_ATOMIC_MOVER} --force --no-target-directory -- "
        f"{paths['version'][1]} {PANEL_VERSION_FILE}",
        f"{_PANEL_ATOMIC_MOVER} --force --no-target-directory -- "
        f"{paths['bridge_unit'][1]} {PANEL_UNIT_FILE}",
    ]
    for component_id, key, destination in (
        (
            COMPONENT_WIFI_WATCHDOG,
            "wifi_unit",
            PANEL_WIFI_WATCHDOG_UNIT_FILE,
        ),
        (
            COMPONENT_BUS_WATCHDOG,
            "bus_unit",
            PANEL_BUS_WATCHDOG_UNIT_FILE,
        ),
    ):
        if component_id in selected:
            operations.append(
                f"{_PANEL_ATOMIC_MOVER} --force --no-target-directory -- "
                f"{paths[key][1]} {destination}"
            )
        else:
            operations.append(f"rm -f -- {paths[key][1]} {destination}")
    operations.extend(
        (
            f"rm -f -- {current_temporary}",
            f"ln -s {staged.release_target} {current_temporary}",
            f"{_PANEL_ATOMIC_MOVER} --force --no-target-directory -- "
            f"{current_temporary} {PANEL_CURRENT_LINK}",
        )
    )
    return " && ".join(operations)


async def _converge_service(
    shell: PanelShell,
    service_name: str,
    *,
    selected: bool,
    error_code: str,
) -> None:
    if selected:
        await _provisioning_run(
            shell,
            f"systemctl enable {service_name}",
            error_code,
        )
        await _provisioning_run(
            shell,
            f"systemctl start {service_name}",
            error_code,
        )
        await _provisioning_run(
            shell,
            (
                f"systemctl is-enabled --quiet {service_name} && "
                f"systemctl is-active --quiet {service_name}"
            ),
            error_code,
        )
        return
    await _provisioning_run(
        shell,
        _disabled_state_command(service_name),
        error_code,
    )
    await _provisioning_run(
        shell,
        _stop_service_command(service_name),
        error_code,
    )


async def _read_staged_identities(
    shell: PanelShell, staged: StagedRelease
) -> dict[str, ReleaseIdentity]:
    result = await _provisioning_run(
        shell,
        _identity_command(
            await _identity_source(),
            f"root = Path({staged.release_target!r})\n"
            "print(json.dumps({key: {'version': (root / 'VERSION').read_text().strip(), "
            "'release_ordinal': release_ordinal(root), 'digest': code_digest(root, key), "
            "'deployment_id': None, 'layout': 'candidate'} "
            f"for key in {staged.selected_components!r}" + "}))",
            "BRILLIANT_STAGED_IDENTITY_READ",
        ),
        "release_identity_read_failed",
    )
    try:
        raw = json.loads(result.stdout)
        candidate = {key: ReleaseIdentity.from_dict(value) for key, value in raw.items()}
    except (AttributeError, TypeError, ValueError):
        raise PanelOpError("release_identity_read_failed") from None
    return candidate


async def activate_staged(
    shell: PanelShell,
    staged: StagedRelease,
    *,
    on_services_stopped: Callable[[], None],
) -> None:
    """Atomically select a validated release and converge only fleet core units."""
    if not isinstance(staged, StagedRelease) or not callable(on_services_stopped):
        raise PanelOpError("invalid_staged_release")
    admission = await _guard_release(shell, components=staged.selected_components)
    if admission.noop:
        return
    candidate = await _read_staged_identities(shell, staged)
    if candidate != admission.candidate:
        raise PanelOpError("release_candidate_changed")
    if not all(admission.changes.values()):
        raise PanelOpError("release_selection_conflict")
    await _provisioning_run(
        shell,
        _release_validation_command(staged, promoted=True),
        "activation_prepare_failed",
    )
    await _provisioning_run(
        shell,
        _activation_prepare_command(staged),
        "activation_prepare_failed",
    )
    for _, service_name, _ in _CORE_SERVICES:
        await _provisioning_run(
            shell,
            _stop_service_command(service_name),
            "activation_stop_failed",
        )
    selected = set(staged.selected_components)
    for component_id, service_name, _ in _CORE_SERVICES:
        if component_id not in selected:
            await _provisioning_run(
                shell,
                _disable_service_command(service_name),
                "activation_service_failed",
            )
    try:
        on_services_stopped()
    except asyncio.CancelledError:
        raise
    except Exception:
        raise PanelOpError("activation_boundary_failed") from None
    await _provisioning_run(
        shell,
        _activation_commit_command(staged),
        "activation_commit_failed",
    )
    for component in staged.selected_components:
        await _complete_identity(shell, admission, component)
    await _provisioning_run(
        shell,
        "systemctl daemon-reload",
        "activation_reload_failed",
    )
    for component_id, service_name, _ in _CORE_SERVICES:
        await _converge_service(
            shell,
            service_name,
            selected=component_id in selected,
            error_code="activation_service_failed",
        )


def _rollback_temp_path(path: str, staged: StagedRelease) -> str:
    return f"{path}.rollback-{staged.transaction_id.hex}.tmp"


async def _restore_file(
    shell: PanelShell,
    path: str,
    snapshot: FileSnapshot,
    staged: StagedRelease,
) -> None:
    temporary = _rollback_temp_path(path, staged)
    await _provisioning_run(
        shell,
        f"rm -f -- {temporary}",
        "rollback_restore_failed",
    )
    if snapshot.content is None:
        await _provisioning_run(
            shell,
            f"rm -f -- {path}",
            "rollback_restore_failed",
        )
        return
    assert snapshot.mode is not None
    await _provisioning_put_bytes(
        shell,
        snapshot.content,
        temporary,
        snapshot.mode,
        "rollback_restore_failed",
    )
    await _provisioning_run(
        shell,
        (
            f"test -f {temporary} && test ! -L {temporary} && "
            f'test "$(stat -c %a -- {temporary})" = {snapshot.mode:o} && '
            f"{_PANEL_ATOMIC_MOVER} --force --no-target-directory -- "
            f"{temporary} {path}"
        ),
        "rollback_restore_failed",
    )


def _rollback_link_command(
    snapshot: PanelSnapshot,
    staged: StagedRelease,
) -> str:
    temporary = f"{PANEL_CURRENT_LINK}.rollback-{staged.transaction_id.hex}.tmp"
    guard = (
        f"if [ -e {PANEL_CURRENT_LINK} ] || [ -L {PANEL_CURRENT_LINK} ]; "
        f"then [ -L {PANEL_CURRENT_LINK} ] || exit 46; fi"
    )
    if snapshot.layout is PanelLayout.RELEASE_LINK:
        assert snapshot.active_release_target is not None
        return (
            f"{guard}; rm -f -- {temporary}; "
            f"ln -s {snapshot.active_release_target} {temporary} && "
            f"{_PANEL_ATOMIC_MOVER} --force --no-target-directory -- "
            f"{temporary} {PANEL_CURRENT_LINK}"
        )
    return f"{guard}; rm -f -- {temporary} {PANEL_CURRENT_LINK}"


async def _restore_service_state(
    shell: PanelShell,
    service_name: str,
    snapshot: ServiceSnapshot,
) -> None:
    if snapshot.enabled:
        await _provisioning_run(
            shell,
            f"systemctl enable {service_name}",
            "rollback_service_failed",
        )
    else:
        await _provisioning_run(
            shell,
            _disabled_state_command(service_name),
            "rollback_service_failed",
        )
    if snapshot.active:
        await _provisioning_run(
            shell,
            f"systemctl start {service_name}",
            "rollback_service_failed",
        )
    else:
        await _provisioning_run(
            shell,
            _stop_service_command(service_name),
            "rollback_service_failed",
        )


def _rollback_cleanup_command(staged: StagedRelease) -> str:
    paths = (
        PANEL_ENV_FILE,
        PANEL_VERSION_FILE,
        PANEL_UNIT_FILE,
        PANEL_WIFI_WATCHDOG_UNIT_FILE,
        PANEL_BUS_WATCHDOG_UNIT_FILE,
    )
    temporary_paths = [_rollback_temp_path(path, staged) for path in paths]
    temporary_paths.extend(temporary for _, temporary in _activation_paths(staged).values())
    temporary_paths.append(f"{PANEL_CURRENT_LINK}.rollback-{staged.transaction_id.hex}.tmp")
    temporary_paths.append(f"{PANEL_CURRENT_LINK}.fleet-{staged.transaction_id.hex}.tmp")
    return f"rm -f -- {' '.join(temporary_paths)}"


async def rollback_snapshot(
    shell: PanelShell,
    snapshot: PanelSnapshot,
    staged: StagedRelease,
) -> None:
    """Restore exact files, link, and independent core service states."""
    if not isinstance(snapshot, PanelSnapshot):
        raise PanelOpError("invalid_panel_snapshot")
    if not isinstance(staged, StagedRelease):
        raise PanelOpError("invalid_staged_release")
    await verify_baseline(shell, snapshot)
    failure: BaseException | None = None
    try:
        for _, service_name, _ in _CORE_SERVICES:
            await _provisioning_run(
                shell,
                _stop_service_command(service_name),
                "rollback_service_failed",
            )
        await _baseline_action(shell, snapshot, "restore")
        for service_name, service_snapshot in (
            (SERVICE_NAME, snapshot.bridge_service),
            (
                WIFI_WATCHDOG_SERVICE_NAME,
                snapshot.wifi_watchdog_service,
            ),
            (
                BUS_WATCHDOG_SERVICE_NAME,
                snapshot.bus_watchdog_service,
            ),
        ):
            if not service_snapshot.enabled:
                await _provisioning_run(
                    shell,
                    _disable_service_command(service_name),
                    "rollback_service_failed",
                )
        for path, file_snapshot in (
            (PANEL_ENV_FILE, snapshot.environment_file),
            (PANEL_VERSION_FILE, snapshot.version_file),
            (PANEL_UNIT_FILE, snapshot.bridge_service.unit_file),
            (
                PANEL_WIFI_WATCHDOG_UNIT_FILE,
                snapshot.wifi_watchdog_service.unit_file,
            ),
            (
                PANEL_BUS_WATCHDOG_UNIT_FILE,
                snapshot.bus_watchdog_service.unit_file,
            ),
        ):
            await _restore_file(shell, path, file_snapshot, staged)
        await _provisioning_run(
            shell,
            _rollback_link_command(snapshot, staged),
            "rollback_restore_failed",
        )
        await _provisioning_run(
            shell,
            "systemctl daemon-reload",
            "rollback_reload_failed",
        )
        for service_name, service_snapshot in (
            (SERVICE_NAME, snapshot.bridge_service),
            (
                WIFI_WATCHDOG_SERVICE_NAME,
                snapshot.wifi_watchdog_service,
            ),
            (
                BUS_WATCHDOG_SERVICE_NAME,
                snapshot.bus_watchdog_service,
            ),
        ):
            await _restore_service_state(shell, service_name, service_snapshot)

        verification_failed = False
        observed: PanelSnapshot | None = None
        try:
            observed = await snapshot_panel(shell)
        except asyncio.CancelledError:
            raise
        except Exception:
            verification_failed = True
        if (
            verification_failed
            or observed is None
            or replace(observed, baseline=None) != replace(snapshot, baseline=None)
        ):
            observed = None
            raise PanelOpError("rollback_verification_failed")
    except BaseException as error:
        failure = error

    cleanup_succeeded = await _settled_cleanup_run(
        shell,
        _rollback_cleanup_command(staged),
    )
    if not cleanup_succeeded:
        if failure is not None and not isinstance(failure, Exception):
            raise failure from None
        raise PanelOpError("rollback_cleanup_failed")
    if failure is not None:
        raise failure from None


def _cleanup_staged_command(staged: StagedRelease) -> str:
    temporary = _staged_temp_path(staged)
    return (
        f"rm -rf -- {temporary}; "
        f"test ! -e {staged.release_target}/.rollback-retained || exit 49; "
        f"if [ -e {PANEL_CURRENT_LINK} ] || [ -L {PANEL_CURRENT_LINK} ]; then "
        f"test -L {PANEL_CURRENT_LINK} || exit 46; "
        f'test "$(readlink {PANEL_CURRENT_LINK})" != {staged.release_target} '
        "|| exit 47; "
        f"fi; rm -rf -- {staged.release_target}"
    )


async def cleanup_staged(shell: PanelShell, staged: StagedRelease) -> None:
    """Delete only a transaction-owned candidate after proving it is inactive."""
    if not isinstance(staged, StagedRelease):
        raise PanelOpError("invalid_staged_release")
    await _provisioning_run(
        shell,
        _cleanup_staged_command(staged),
        "staged_cleanup_failed",
    )


async def restart_candidate(
    shell: PanelShell,
    staged: StagedRelease,
    *,
    on_service_stopped: Callable[[], None],
) -> None:
    """Restart the selected bridge around a stop-confirmed health boundary."""
    if not isinstance(staged, StagedRelease) or not callable(on_service_stopped):
        raise PanelOpError("invalid_staged_release")
    await _provisioning_run(
        shell,
        (
            f"test -L {PANEL_CURRENT_LINK} && "
            f'test "$(readlink {PANEL_CURRENT_LINK})" = {staged.release_target}'
        ),
        "candidate_not_active",
    )
    await _provisioning_run(
        shell,
        _stop_service_command(SERVICE_NAME),
        "candidate_restart_failed",
    )
    try:
        on_service_stopped()
    except asyncio.CancelledError:
        raise
    except Exception:
        raise PanelOpError("candidate_boundary_failed") from None
    await _provisioning_run(
        shell,
        f"systemctl start {SERVICE_NAME}",
        "candidate_restart_failed",
    )
    await _provisioning_run(
        shell,
        f"systemctl is-active --quiet {SERVICE_NAME}",
        "candidate_restart_failed",
    )


async def _checked(shell: PanelShell, command: str) -> RunResult:
    """Run a STATE-MUTATING command, raising if it fails.

    Without this a failed `systemctl`/`mv`/`rm` would vanish silently and the
    only symptom would be a 10-minute LWT availability timeout. Read-only probes
    and best-effort teardown steps deliberately stay on the plain `shell.run`.
    """
    result = await shell.run(command)
    if result.exit_status != 0:
        raise PanelOpError(f"`{command}` exited {result.exit_status}: {result.stderr.strip()}")
    return result


def _env_quote(value: str) -> str:
    """Double-quote a string value for a systemd EnvironmentFile.

    systemd parses the env file line-by-line and exports each into the
    root-running unit's environment. Unquoted, a newline injects extra vars
    (`LD_PRELOAD=…` → root RCE), a trailing backslash splices lines, and a
    leading `#` comments the var out. We fail closed on control chars and quote
    everything else so the value round-trips byte-for-byte.
    """
    if any(
        character in "\n\r" or _invalid_systemd_environment_character(character)
        for character in value
    ):
        raise ValueError(
            "control characters or unsupported Unicode are not allowed "
            "in systemd environment values"
        )
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _invalid_systemd_environment_character(character: str) -> bool:
    """Match systemd EnvironmentFile's excluded Unicode scalar values."""
    codepoint = ord(character)
    return (
        codepoint == 0
        or codepoint == 0xFEFF
        or 0xD800 <= codepoint <= 0xDFFF
        or 0xFDD0 <= codepoint <= 0xFDEF
        or codepoint & 0xFFFF in {0xFFFE, 0xFFFF}
    )


# One composite probe so inspection is a single round-trip. Key=0/1 lines, then
# (optionally) the deployed payload version as the last line.
INSPECT_COMMAND = (
    f"test -f {PANEL_UNIT_FILE} && echo unit=1 || echo unit=0; "
    f"test -f {PANEL_ENV_FILE} && echo env=1 || echo env=0; "
    f"systemctl is-enabled {SERVICE_NAME} >/dev/null 2>&1 && echo enabled=1 || echo enabled=0; "
    f"systemctl is-active {SERVICE_NAME} >/dev/null 2>&1 && echo active=1 || echo active=0; "
    f"test -f {_STAGED_UNIT} && echo sunit=1 || echo sunit=0; "
    f"test -f {_STAGED_ENV} && echo senv=1 || echo senv=0; "
    f"{{ test -f {PANEL_CURRENT_LINK}/app/brilliant_mqtt/__main__.py "
    f"&& test -d {PANEL_CURRENT_LINK}/vendor; }} || "
    f"{{ test -f {PANEL_VAR_DIR}/app/brilliant_mqtt/__main__.py "
    f"&& test -d {PANEL_VAR_DIR}/vendor; }} && echo payload=1 || echo payload=0; "
    f"cat {PANEL_VERSION_FILE} 2>/dev/null || true"
)


@dataclass(frozen=True)
class PanelState:
    """Parsed result of one inspect_panel() probe."""

    unit_present: bool
    env_present: bool
    enabled: bool
    active: bool
    staged_unit_present: bool
    staged_env_present: bool
    payload_present: bool  # agent entrypoint (app/<pkg>/__main__.py) + vendor/ present
    payload_version: str | None  # None on pre-integration installs (no VERSION file)


async def inspect_panel(shell: PanelShell) -> PanelState:
    """Probe install/health state in one shell round-trip."""
    result = await shell.run(INSPECT_COMMAND)
    flags: dict[str, bool] = {}
    version: str | None = None
    for line in result.stdout.splitlines():
        key, sep, value = line.partition("=")
        if sep and key in ("unit", "env", "enabled", "active", "sunit", "senv", "payload"):
            flags[key] = value == "1"
        elif line.strip():
            version = line.strip()
    return PanelState(
        unit_present=flags.get("unit", False),
        env_present=flags.get("env", False),
        enabled=flags.get("enabled", False),
        active=flags.get("active", False),
        staged_unit_present=flags.get("sunit", False),
        staged_env_present=flags.get("senv", False),
        payload_present=flags.get("payload", False),
        payload_version=version,
    )


# The on-panel agent's env-var contract (agent_payload/.../config.py Settings.from_env).
# render_env writes these; parse_env/read_env recover them when adopting an
# already-installed panel during onboarding.
ENV_PANEL = "BRILLIANT_PANEL"
ENV_DEPLOYMENT_ID = "BRILLIANT_DEPLOYMENT_ID"
ENV_MQTT_HOST = "MQTT_HOST"
ENV_MQTT_PORT = "MQTT_PORT"
ENV_MQTT_USERNAME = "MQTT_USERNAME"
ENV_MQTT_PASSWORD = "MQTT_PASSWORD"
ENV_MQTT_TLS_ENABLED = "MQTT_TLS_ENABLED"
ENV_MQTT_TLS_CA_FILE = "MQTT_TLS_CA_FILE"
ENV_RETAINED_TOPICS_FILE = "RETAINED_TOPICS_FILE"
ENV_MESH_PRIORITY = "MESH_PRIORITY"
ENV_SCENE_BRIDGE_ENABLED = "SCENE_BRIDGE_ENABLED"
ENV_HOT_POLL_SECONDS = "HOT_POLL_SECONDS"
ENV_RESYNC_SECONDS = "RESYNC_SECONDS"

_MQTT_TLS_TRUE_VALUES = frozenset({"1", "true", "on", "yes"})
_MQTT_TLS_FALSE_VALUES = frozenset({"0", "false", "off", "no"})
MQTT_TLS_GUARD_COMMAND = (
    f"for file in {PANEL_ENV_FILE} {_STAGED_ENV}; do "
    'if test -f "$file"; then '
    "awk -F= '$1 ~ /^[[:space:]]*MQTT_TLS_ENABLED[[:space:]]*$/ "
    '{ print }\' "$file" || exit $?; '
    "fi; done"
)


def render_env(
    panel: str,
    mesh_priority: int,
    mqtt_host: str,
    mqtt_port: int,
    mqtt_username: str,
    mqtt_password: str,
    scene_bridge_enabled: bool = False,
    mqtt_tls_enabled: bool = False,
    mqtt_tls_ca_file: str | None = None,
    deployment_id: str | None = None,
    hot_poll_seconds: int | None = None,
    resync_seconds: int | None = None,
) -> str:
    """Render /etc/brilliant-mqtt.env — exactly what the agent's config.py reads.

    String values are quoted via _env_quote (user-typed broker passwords routinely
    contain `#`, quotes, `$`, backslash); the int fields are safe and stay bare.
    """
    if type(mqtt_tls_enabled) is not bool:
        raise ValueError("invalid_mqtt_tls_enabled")
    if mqtt_tls_ca_file and not mqtt_tls_enabled:
        raise ValueError("mqtt_tls_ca_file_requires_tls")
    if mqtt_tls_ca_file is not None and (
        not isinstance(mqtt_tls_ca_file, str)
        or _MANAGED_MQTT_CA_PATH.fullmatch(mqtt_tls_ca_file) is None
    ):
        raise ValueError("invalid_mqtt_tls_ca_file")
    if deployment_id is not None and re.fullmatch(r"[0-9a-f]{32}", deployment_id) is None:
        raise ValueError("invalid_deployment_id")
    if hot_poll_seconds is not None and (
        type(hot_poll_seconds) is not int or not 0 <= hot_poll_seconds <= 60
    ):
        raise ValueError("invalid_hot_poll_seconds")
    if resync_seconds is not None and (
        type(resync_seconds) is not int or not 60 <= resync_seconds <= 86400
    ):
        raise ValueError("invalid_resync_seconds")

    broker_env = (
        f"{ENV_PANEL}={_env_quote(panel)}\n"
        f"{ENV_MQTT_HOST}={_env_quote(mqtt_host)}\n"
        f"{ENV_MQTT_PORT}={mqtt_port}\n"
        f"{ENV_MQTT_USERNAME}={_env_quote(mqtt_username)}\n"
        f"{ENV_MQTT_PASSWORD}={_env_quote(mqtt_password)}\n"
        f"{ENV_MQTT_TLS_ENABLED}={1 if mqtt_tls_enabled else 0}\n"
    )
    if deployment_id is not None:
        broker_env += f"{ENV_DEPLOYMENT_ID}={deployment_id}\n"
    if mqtt_tls_ca_file:
        broker_env += f"{ENV_MQTT_TLS_CA_FILE}={mqtt_tls_ca_file}\n"
    cadence_env = ""
    if hot_poll_seconds is not None:
        cadence_env += f"{ENV_HOT_POLL_SECONDS}={hot_poll_seconds}\n"
    if resync_seconds is not None:
        cadence_env += f"{ENV_RESYNC_SECONDS}={resync_seconds}\n"
    return (
        broker_env + f"{ENV_RETAINED_TOPICS_FILE}={PANEL_RETAINED_TOPICS_FILE}\n"
        f"{ENV_MESH_PRIORITY}={mesh_priority}\n"
        f"{ENV_SCENE_BRIDGE_ENABLED}={1 if scene_bridge_enabled else 0}\n"
        f"{cadence_env}"
        f"LOG_LEVEL=INFO\n"
    )


def _env_unquote(raw: str) -> str:
    r"""Reverse _env_quote: strip surrounding double-quotes, unescape \\ and \".

    _env_quote only ever escapes ``\`` and ``"``, so this unescapes ONLY those two
    sequences — any other backslash run (e.g. a hand-deployed ``\n`` or ``\$``) is
    left byte-for-byte intact rather than silently collapsed (``\n`` → ``n``), which
    would corrupt the value when it is later re-rendered and pushed to the panel.
    """
    if len(raw) >= 2 and raw[0] == '"' and raw[-1] == '"':
        inner = raw[1:-1]
        out: list[str] = []
        i = 0
        while i < len(inner):
            ch = inner[i]
            if ch == "\\" and i + 1 < len(inner) and inner[i + 1] in ('"', "\\"):
                out.append(inner[i + 1])
                i += 2
            else:
                out.append(ch)
                i += 1
        return "".join(out)
    return raw


def parse_env(text: str) -> dict[str, str]:
    """Parse a rendered env file back into ``{KEY: value}`` — reverse of render_env.

    Quoted strings are unquoted; bare ints keep their string form; blank/comment
    lines are skipped. Used ONLY by the config flow's adopt-installed path — repair
    still always regenerates the env from entry data, never reads it back.
    """
    parsed: dict[str, str] = {}
    for line in text.split("\n"):
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, raw = stripped.partition("=")
        parsed[key.strip()] = _env_unquote(raw.strip())
    return parsed


async def read_env(shell: PanelShell) -> dict[str, str]:
    """Read + parse the panel's live env file (adopt-installed onboarding path)."""
    result = await shell.run(f"cat {PANEL_ENV_FILE}")
    return parse_env(result.stdout)


def _mqtt_tls_assignments(env_content: str) -> tuple[bool | None, ...]:
    """Classify MQTT TLS assignments without under-parsing systemd quotes.

    ``None`` means an assignment was present but was not provably true or
    false. Existing ambiguous values are treated conservatively by the guard.
    """
    values: list[bool | None] = []
    for line in env_content.split("\n"):
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        key, separator, raw = stripped.partition("=")
        if not separator or key.strip() != ENV_MQTT_TLS_ENABLED:
            continue
        value = raw.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1].strip()
        normalized = value.lower()
        if normalized in _MQTT_TLS_TRUE_VALUES:
            values.append(True)
        elif normalized in _MQTT_TLS_FALSE_VALUES:
            values.append(False)
        else:
            values.append(None)
    return tuple(values)


async def async_assert_no_mqtt_tls_downgrade(
    shell: PanelShell,
    desired_env_content: str,
) -> None:
    """Refuse an implicit TLS-to-plaintext lifecycle operation before mutation."""
    desired_assignments = _mqtt_tls_assignments(desired_env_content)
    desired_tls = desired_assignments[-1] if desired_assignments else False
    if desired_tls is None:
        raise PanelOpError("invalid desired MQTT_TLS_ENABLED value")
    if desired_tls:
        return

    existing = await _checked(shell, MQTT_TLS_GUARD_COMMAND)
    existing_assignments = _mqtt_tls_assignments(existing.stdout)
    if any(value is not False for value in existing_assignments):
        raise PanelOpError(
            "mqtt_tls_downgrade_refused: existing panel TLS state is enabled or "
            "ambiguous; this Home Assistant release cannot round-trip TLS settings; "
            "keep this panel under manual lifecycle management"
        )


async def write_env(shell: PanelShell, env_content: str) -> None:
    """(Re)write ONLY the env file to /etc + the /var staged copy (0600); no unit.

    Reconfigure changes broker/mesh values on an already-installed panel where the
    unit is unchanged, so this rewrites just the env in both locations; the caller
    restarts the agent to pick it up.
    """
    await async_assert_no_mqtt_tls_downgrade(shell, env_content)
    await _checked(shell, f"mkdir -p {PANEL_STAGED_DIR}")
    env_bytes = env_content.encode()
    await shell.put_bytes(env_bytes, PANEL_ENV_FILE, 0o600)
    await shell.put_bytes(env_bytes, _STAGED_ENV, 0o600)


async def stage_mqtt_ca(shell: PanelShell, ca_bytes: bytes) -> str:
    """Verify and atomically install an immutable, content-addressed MQTT CA."""
    if type(ca_bytes) is not bytes or not ca_bytes or b"PRIVATE KEY" in ca_bytes.upper():
        raise ValueError("invalid_mqtt_tls_ca")

    digest = hashlib.sha256(ca_bytes).hexdigest()
    remote_path = f"{PANEL_MQTT_TLS_DIR}/mqtt-ca-{digest[:16]}.pem"
    temp_path = f"{remote_path}.tmp-{secrets.token_hex(16)}"
    await _checked(shell, f"mkdir -p {PANEL_MQTT_TLS_DIR}")
    try:
        # put_bytes may truncate its target, so it is restricted to a unique
        # temporary path. The content-addressed final is never opened for write.
        await shell.put_bytes(ca_bytes, temp_path, 0o644)
        remote_digest = await _checked(shell, f"{_PANEL_SHA256SUM} -- {temp_path}")
        remote_fields = remote_digest.stdout.split(maxsplit=1)
        if not remote_fields or remote_fields[0] != digest:
            raise PanelOpError("mqtt_ca_verification_failed")

        # A hard link is an atomic no-replace promotion on the persistent
        # filesystem. If another run already installed this short-hash path,
        # accept it only when the complete bytes match and it is not a symlink.
        promoted = await shell.run(f"ln {temp_path} {remote_path}")
        if promoted.exit_status != 0:
            existing = await shell.run(
                f"test -f {remote_path} && test ! -L {remote_path} "
                f"&& cmp -s {temp_path} {remote_path}"
            )
            if existing.exit_status != 0:
                raise PanelOpError("mqtt_ca_promotion_failed")
            existing_mode = await shell.run(f"stat -c %a -- {remote_path}")
            if existing_mode.exit_status != 0 or existing_mode.stdout.strip() != "644":
                raise PanelOpError("mqtt_ca_promotion_failed")
    except BaseException:
        # Cleanup is best-effort after a primary failure. Never replace a
        # verification/transport/process-control outcome with a later rm error.
        try:
            await _checked(shell, f"rm -f {temp_path}")
        except Exception:
            pass
        raise

    # A successful install is not reported while its staging file remains.
    await _checked(shell, f"rm -f {temp_path}")
    return remote_path


async def ensure_configs(shell: PanelShell, unit_content: str, env_content: str) -> None:
    """Idempotently (re)write unit + env to /etc AND the /var staged copies.

    The staged copies are the OTA-proof restore source: /var survives firmware
    updates, /etc may not. Env files carry the broker password → 0600 both places.
    """
    admission = await _guard_release(shell)
    keep = _keeps_incumbent(admission, "bridge")
    if not keep:
        _require_candidate_code(admission, "bridge")
    incumbent = admission.incumbent["bridge"]
    if incumbent is not None and incumbent.deployment_id is not None:
        # Keep the selected release's provenance when legacy configuration rendering
        # does not carry the field. Fresh recovery correlation is a separate operation.
        if ENV_DEPLOYMENT_ID not in parse_env(env_content):
            env_content += f"\n{ENV_DEPLOYMENT_ID}={incumbent.deployment_id}\n"
    await async_assert_no_mqtt_tls_downgrade(shell, env_content)
    if keep or not admission.changes["bridge"]:
        # Kept installed code keeps its own unit: never the bundled candidate's.
        await _ensure_preserved_unit(shell, admission, "bridge", None if keep else unit_content)
        for path in (PANEL_ENV_FILE, _STAGED_ENV):
            await _write_identity_config(shell, path, env_content.encode(), 0o600)
        await _refresh_admitted_correlation(shell, admission, env_content)
        return
    from .update_intent import AuthorizedShell

    unit, env = unit_content.encode(), env_content.encode()
    if not isinstance(shell, AuthorizedShell) or not await shell.commit_bridge_configs(unit, env):
        await _checked(shell, f"mkdir -p {PANEL_STAGED_DIR}")
        await shell.put_bytes(unit, PANEL_UNIT_FILE, 0o644)
        await shell.put_bytes(env, PANEL_ENV_FILE, 0o600)
        await shell.put_bytes(unit, _STAGED_UNIT, 0o644)
        await shell.put_bytes(env, _STAGED_ENV, 0o600)
    await _checked(shell, "systemctl daemon-reload")
    if "bridge" in admission.pending:
        await _complete_identity(shell, admission, "bridge")
    await _refresh_admitted_correlation(shell, admission, env_content)


async def _refresh_admitted_correlation(
    shell: PanelShell,
    admission: ReleaseAdmission,
    environment: str,
) -> None:
    deployment_id = parse_env(environment).get(ENV_DEPLOYMENT_ID)
    if deployment_id is None:
        return
    observed = await _read_release_identities(shell)
    bridge = observed.get("bridge")
    for component, identity in admission.incumbent.items():
        expected = replace(identity, deployment_id=deployment_id) if identity else None
        if (
            expected is not None
            and expected.layout == "release_link"
            and observed.get(component) is None
            and component != "bridge"
            and bridge is not None
            and bridge.layout == "legacy_fixed"
        ):
            # A watchdog without a unit was only read from a release that the bridge
            # no longer runs from. Install it like an absent one.
            expected = None
            admission.changes[component] = True
        if observed.get(component) != expected:
            raise PanelOpError("release_identity_changed")
        admission.incumbent[component] = expected


async def _identity_file(shell: PanelShell, path: str) -> FileSnapshot:
    result = await _provisioning_run(
        shell, _file_probe_command(path, MAX_SNAPSHOT_FILE_BYTES), "release_config_read_failed"
    )
    snapshot = _parse_file_snapshot(result.stdout, MAX_SNAPSHOT_FILE_BYTES)
    if snapshot is None:
        raise PanelOpError("release_config_read_failed")
    return snapshot


async def _write_identity_config(shell: PanelShell, path: str, content: bytes, mode: int) -> bool:
    existing = await _identity_file(shell, path)
    if existing.content == content and existing.mode == mode:
        return False
    await _provisioning_run(
        shell, f"mkdir -p {os.path.dirname(path)}", "release_config_write_failed"
    )
    await _provisioning_put_bytes(shell, content, path, mode, "release_config_write_failed")
    return True


async def _ensure_preserved_unit(
    shell: PanelShell,
    admission: ReleaseAdmission,
    component: str,
    fallback: str | None,
) -> None:
    service, live, staged = {
        "bridge": (SERVICE_NAME, PANEL_UNIT_FILE, _STAGED_UNIT),
        "wifi_watchdog": (
            WIFI_WATCHDOG_SERVICE_NAME,
            PANEL_WIFI_WATCHDOG_UNIT_FILE,
            _WATCHDOG_STAGED_UNIT,
        ),
        "bus_watchdog": (
            BUS_WATCHDOG_SERVICE_NAME,
            PANEL_BUS_WATCHDOG_UNIT_FILE,
            _BUS_WATCHDOG_STAGED_UNIT,
        ),
    }[component]
    incumbent = admission.incumbent[component]
    assert incumbent is not None
    existing = await _identity_file(shell, live)
    content = existing.content
    if content is None:
        if incumbent.layout == "release_link":
            selected = await _identity_file(
                shell, f"{PANEL_CURRENT_LINK}/{service}-release.service"
            )
            content = selected.content
            if content is None:
                raise PanelOpError("release_config_source_missing")
        else:
            selected = await _identity_file(shell, staged)
            content = selected.content
            if content is None:
                if fallback is None:
                    raise PanelOpError("release_config_source_missing")
                content = fallback.encode()
    await _revalidate_release(shell, admission)
    changed = await _write_identity_config(shell, live, content, 0o644)
    changed = await _write_identity_config(shell, staged, content, 0o644) or changed
    if changed:
        await _provisioning_run(shell, "systemctl daemon-reload", "release_config_write_failed")


async def enable_now(shell: PanelShell) -> None:
    await _checked(shell, f"systemctl enable --now {SERVICE_NAME}")


async def enable(shell: PanelShell) -> None:
    """Start the bridge at boot. This does not start it now."""
    await _checked(shell, f"systemctl enable {SERVICE_NAME}")


async def restart(shell: PanelShell) -> None:
    await _checked(shell, f"systemctl restart {SERVICE_NAME}")


async def restart_running(shell: PanelShell) -> None:
    """Restart the bridge, but don't start one that was stopped in the meantime."""
    await _checked(shell, f"systemctl try-restart {SERVICE_NAME}")


def journal_command(lines: int) -> str:
    return f"journalctl -u {SERVICE_NAME} -n {lines} --no-pager"


async def collect_journal(shell: PanelShell, lines: int = 50) -> str:
    return (await shell.run(journal_command(lines))).stdout


REBOOT_COMMAND = "reboot"
# Bound the reboot issue: the box goes down mid-command, so run() should return (via
# the disconnect) quickly. If sshd never returns an exit status before the panel is
# gone the timeout fires and — like the disconnect — counts as success.
_REBOOT_ISSUE_TIMEOUT_SECONDS = 20.0
DIAGNOSTICS_COUNT_LIMIT = 64 * 1024
_DIAGNOSTICS_PARSE_LIMIT = 64 * 1024


async def reboot(shell: PanelShell) -> None:
    """Tolerate sshd dropping mid-reboot, but surface refusal or a failed command."""
    try:
        async with asyncio.timeout(_REBOOT_ISSUE_TIMEOUT_SECONDS):
            result = await shell.run(REBOOT_COMMAND)
    except PanelWriterError:
        raise
    except (OSError, asyncssh.Error):
        # Expected: sshd went down with the panel (disconnect/EOF), or the channel
        # never returned before the box did (TimeoutError, itself an OSError subclass).
        return
    # AsyncSSH can return without an exit status when sshd shuts down.
    if result.exit_status != 0 and not result.interrupted:
        raise PanelOpError("reboot_failed", exit_status=result.exit_status)


def _diagnostics_probes(lines: int) -> tuple[tuple[str, str], ...]:
    """Return fixed probe IDs and read-only commands.

    Probe output is never persisted directly. ``collect_diagnostics`` reduces every
    result to a fixed-schema allowlist of numeric metrics, enum states, and event counts.
    """
    unit_lines = max(1, lines // 2)
    return (
        ("uptime", "cat /proc/uptime"),
        ("memory", "free -k"),
        ("var_filesystem", "df -Pk /var"),
        ("boot_events", f"journalctl -b -n {lines} --no-pager"),
        (
            "bridge_events",
            f"journalctl -u {SERVICE_NAME} -n {unit_lines} --no-pager",
        ),
        (
            "kernel_events",
            "journalctl -k | grep -iE 'wlan|brcm|dhd|deauth|disassoc|carrier|oom' | tail -60",
        ),
        ("wifi_link", "iw dev wlan0 link"),
        ("wifi_power_save", "iw dev wlan0 get power_save"),
        ("connman_services", "connmanctl services | head -n 15"),
        (
            "bridge_status",
            f"systemctl status {SERVICE_NAME} --no-pager | head -n 15",
        ),
    )


def _bounded_count(value: int) -> int:
    return min(max(value, 0), DIAGNOSTICS_COUNT_LIMIT)


def _text_counts(prefix: str, value: str) -> dict[str, int]:
    return {
        f"{prefix}_bytes": _bounded_count(len(value.encode("utf-8", errors="replace"))),
        f"{prefix}_lines": _bounded_count(len(value.splitlines())),
    }


def _safe_nonnegative_int(value: str) -> int | None:
    if not re.fullmatch(r"\d{1,18}", value):
        return None
    return int(value)


def _parse_uptime(stdout: str) -> dict[str, object]:
    for line in stdout[:_DIAGNOSTICS_PARSE_LIMIT].splitlines():
        match = re.fullmatch(
            r"\s*(\d{1,12})(?:\.\d{1,6})?\s+\d{1,12}(?:\.\d{1,6})?\s*",
            line,
        )
        if match is not None:
            return {"uptime_seconds": int(match.group(1))}
    return {}


def _parse_memory(stdout: str) -> dict[str, object]:
    for line in stdout[:_DIAGNOSTICS_PARSE_LIMIT].splitlines():
        fields = line.split()
        if len(fields) < 4 or fields[0] != "Mem:":
            continue
        total, used, free = (_safe_nonnegative_int(field) for field in fields[1:4])
        if total is not None and used is not None and free is not None:
            return {
                "total_kib": total,
                "used_kib": used,
                "free_kib": free,
            }
    return {}


def _parse_var_filesystem(stdout: str) -> dict[str, object]:
    for line in reversed(stdout[:_DIAGNOSTICS_PARSE_LIMIT].splitlines()):
        fields = line.split()
        if len(fields) < 6 or fields[-1] != "/var":
            continue
        total, used, available = (_safe_nonnegative_int(field) for field in fields[1:4])
        used_match = re.fullmatch(r"(\d{1,3})%", fields[4])
        if (
            total is not None
            and used is not None
            and available is not None
            and used_match is not None
            and int(used_match.group(1)) <= 100
        ):
            return {
                "total_kib": total,
                "used_kib": used,
                "available_kib": available,
                "used_percent": int(used_match.group(1)),
            }
    return {}


def _event_categories(stdout: str) -> dict[str, object]:
    counts: dict[str, int] = {}
    bounded = stdout[-_DIAGNOSTICS_PARSE_LIMIT:]
    if len(stdout) > _DIAGNOSTICS_PARSE_LIMIT:
        _partial, separator, bounded = bounded.partition("\n")
        if not separator:
            return {}
    failure_pattern = re.compile(
        r"\b(?:fail(?:ed|ure)?|error|denied|reject(?:ed)?|invalid|expired|"
        r"unable|timeout|timed out)\b"
    )
    for line in bounded.splitlines():
        normalized = line.casefold()
        categories: set[str] = set()
        failure = failure_pattern.search(normalized) is not None
        if (
            failure
            and "mqtt" in normalized
            and ("auth" in normalized or "credential" in normalized)
        ):
            categories.add("mqtt_authentication_failure")
        if failure and ("tls" in normalized or "certificate" in normalized):
            categories.add("tls_failure")
        if "deauth" in normalized or "disassoc" in normalized:
            categories.add("wifi_deauthentication")
        if "carrier" in normalized:
            categories.add("carrier_change")
        if "out of memory" in normalized or re.search(r"\boom\b", normalized):
            categories.add("out_of_memory")
        if "timeout" in normalized or "timed out" in normalized:
            categories.add("timeout")
        if failure:
            categories.add("bridge_failure")
        if "connman" in normalized and categories & {"timeout", "bridge_failure"}:
            categories.add("connman_failure")
        for category in categories:
            counts[category] = min(counts.get(category, 0) + 1, DIAGNOSTICS_COUNT_LIMIT)
    return {"categories": dict(sorted(counts.items()))} if counts else {}


def _parse_wifi_link(stdout: str) -> dict[str, object]:
    bounded = stdout[:_DIAGNOSTICS_PARSE_LIMIT]
    normalized = bounded.casefold()
    result: dict[str, object] = {}
    if "not connected" in normalized:
        result["wifi_state"] = "disconnected"
    elif re.search(r"(?m)^\s*connected to\s", normalized):
        result["wifi_state"] = "connected"
    signal = re.search(r"(?im)^\s*signal:\s*(-?\d{1,3})\s*dBm\s*$", bounded)
    if signal is not None:
        rssi = int(signal.group(1))
        if -200 <= rssi <= 0:
            result["rssi_dbm"] = rssi
    return result


def _parse_power_save(stdout: str) -> dict[str, object]:
    match = re.search(
        r"(?im)^\s*power save:\s*(on|off)\s*$",
        stdout[:_DIAGNOSTICS_PARSE_LIMIT],
    )
    return {"power_save": match.group(1).lower()} if match is not None else {}


def _parse_connman_services(stdout: str) -> dict[str, object]:
    count = sum(bool(line.strip()) for line in stdout[:_DIAGNOSTICS_PARSE_LIMIT].splitlines())
    return {"service_count": _bounded_count(count)}


def _parse_bridge_status(stdout: str) -> dict[str, object]:
    bounded = stdout[:_DIAGNOSTICS_PARSE_LIMIT]
    result: dict[str, object] = {}
    active = re.search(
        r"(?im)^\s*Active:\s*(active|inactive|failed|activating|deactivating)\b",
        bounded,
    )
    if active is not None:
        result["active_state"] = active.group(1).lower()
    enabled = re.search(
        r"(?im)^\s*Loaded:.*;\s*(enabled|disabled|static|masked)\s*[;)]",
        bounded,
    )
    if enabled is not None:
        result["enabled_state"] = enabled.group(1).lower()
    return result


def _parse_diagnostics_probe(probe_id: str, stdout: str) -> dict[str, object]:
    if probe_id == "uptime":
        return _parse_uptime(stdout)
    if probe_id == "memory":
        return _parse_memory(stdout)
    if probe_id == "var_filesystem":
        return _parse_var_filesystem(stdout)
    if probe_id in {"boot_events", "bridge_events", "kernel_events"}:
        return _event_categories(stdout)
    if probe_id == "wifi_link":
        return _parse_wifi_link(stdout)
    if probe_id == "wifi_power_save":
        return _parse_power_save(stdout)
    if probe_id == "connman_services":
        return _parse_connman_services(stdout)
    if probe_id == "bridge_status":
        return _parse_bridge_status(stdout)
    return {}


async def _diagnostics_probe(
    shell: PanelShell,
    probe_id: str,
    command: str,
) -> dict[str, object]:
    """Reduce one probe to an allowlisted summary without retaining raw content."""
    try:
        result = await shell.run(command)
    except (OSError, asyncssh.Error):
        return {"id": probe_id, "outcome": "transport_error"}
    stdout = result.stdout if isinstance(result.stdout, str) else ""
    stderr = result.stderr if isinstance(result.stderr, str) else ""
    summary: dict[str, object] = {
        "id": probe_id,
        "outcome": "ok" if result.exit_status == 0 else "nonzero",
        **_text_counts("stdout", stdout),
        **_text_counts("stderr", stderr),
    }
    summary.update(_parse_diagnostics_probe(probe_id, stdout))
    return summary


async def collect_diagnostics(shell: PanelShell, lines: int = DEFAULT_REBOOT_JOURNAL_LINES) -> str:
    """Assemble a secret-safe, typed pre-reboot diagnostics summary.

    The panel's journald is volatile (/run tmpfs — only the current boot survives a
    reboot), so known wedge categories are counted before reboot. Original stdout,
    stderr, journal lines, command strings, SSIDs, MACs, and exception text are never
    serialized. Each probe is best-effort; a transport failure becomes a stable outcome.
    """
    bounded_lines = min(max(lines, 1), MAX_REBOOT_JOURNAL_LINES)
    probes = [
        await _diagnostics_probe(shell, probe_id, command)
        for probe_id, command in _diagnostics_probes(bounded_lines)
    ]
    return (
        json.dumps(
            {
                "journal_line_limit": bounded_lines,
                "probes": probes,
                "schema_version": 1,
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        + "\n"
    )


async def deploy_payload(shell: PanelShell, local_payload_dir: str, version: str) -> None:
    """Upload the bundled agent payload and swap it into place.

    *local_payload_dir* must contain app/ and vendor/ (built by
    scripts/build_payload.sh). An in-memory archive is uploaded and extracted into
    staging before the swap, briefly using space for the live tree, staging tree,
    and tarball. The panel holds the old files in staging until publication
    finishes. An unacknowledged dispatch still requires normal recovery.
    """
    admission = await _guard_release(shell, local_payload_dir=local_payload_dir)
    if not admission.changes["bridge"]:
        return
    _require_code_change_allowed(admission, "bridge")
    if version != admission.candidate["bridge"].version:
        raise PanelOpError("release_candidate_changed")
    loop = asyncio.get_running_loop()
    archive = await loop.run_in_executor(None, _build_payload_archive, local_payload_dir)
    await _checked(shell, f"rm -rf {_STAGING_DIR} {_STAGING_TARBALL}")
    await shell.put_bytes(archive, _STAGING_TARBALL, 0o600)
    result = await shell.run(_extract_payload_command(archive))
    if result.exit_status != 0 or result.interrupted:
        raise PanelOpError(f"staging_archive_invalid: extraction exited {result.exit_status}")
    await _revalidate_release(shell, admission, local_payload_dir)
    incumbent = admission.incumbent["bridge"]
    selected = incumbent is None or incumbent.layout == "legacy_fixed"
    candidate = admission.candidate["bridge"]
    command = _bridge_publish_command(await _identity_source(), candidate, selected=selected)
    result = await _provisioning_run(shell, command, "bridge_publication_failed")
    if not selected:
        # A release link still owns the unit until ensure_configs selects fixed code.
        admission.pending.add("bridge")
        return
    try:
        if len(result.stdout) > 16384:
            raise ValueError
        identity = ReleaseIdentity.from_dict(json.loads(result.stdout))
        if identity != replace(
            candidate, layout="legacy_fixed", deployment_id=identity.deployment_id
        ):
            raise ValueError
    except (ValueError, TypeError):
        raise PanelOpError("release_identity_verification_failed") from None
    admission.incumbent["bridge"] = identity


def _build_payload_archive(local_payload_dir: str) -> bytes:
    """Build an in-memory payload archive; callers must run this off-loop."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        archive.add(local_payload_dir, arcname=".", filter=_normalize_payload_member)
    return buffer.getvalue()


def _normalize_payload_member(member: tarfile.TarInfo) -> tarfile.TarInfo:
    if not (member.isfile() or member.isdir() or member.issym()):
        raise OSError("payload contains unsupported file type")
    member.uid = member.gid = 0
    member.uname = member.gname = "root"
    if member.isdir():
        member.mode = 0o755
    elif member.isfile():
        member.mode = 0o755 if member.mode & stat.S_IXUSR else 0o644
    return member


def _archive_check(size: int, digest: str | None = None) -> str:
    """Hash the private staging file in place. Only extraction requires a full match."""
    return f"""\
{_PANEL_PYTHON} -I -S -B - <<'BRILLIANT_ARCHIVE_CHECK'
import hashlib, os, stat, subprocess
path = {_STAGING_TARBALL!r}
expected = {digest!r}
limit = {size}
try:
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
except FileNotFoundError:
    if expected is not None:
        raise SystemExit(1)
    print("missing")
    raise SystemExit(0)
with os.fdopen(fd, "rb") as stream:
    info = os.fstat(fd)
    if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
            or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600):
        raise SystemExit(1)
    checksum = hashlib.sha256()
    if info.st_size <= limit:
        remaining = info.st_size
        while remaining:
            chunk = stream.read(min(remaining, 65536))
            if not chunk:
                raise SystemExit(1)
            checksum.update(chunk)
            remaining -= len(chunk)
        if stream.read(1):
            raise SystemExit(1)
    if expected is None:
        print(info.st_size, checksum.hexdigest())
    else:
        if info.st_size != limit or checksum.hexdigest() != expected:
            raise SystemExit(1)
        os.mkdir({_STAGING_DIR!r}, 0o755)
        os.lseek(fd, 0, os.SEEK_SET)
        subprocess.run(["tar", "xzf", "-", "-C", {_STAGING_DIR!r}], stdin=stream, check=True)
        os.unlink(path)
BRILLIANT_ARCHIVE_CHECK"""


async def archive_prefix(shell: PanelShell, archive: bytes) -> tuple[int | None, int]:
    """Return observed size and verified resume offset for this exact archive."""
    result = await shell.run(_archive_check(len(archive)))
    if result.interrupted and result.exit_status < 0 and not result.stdout and not result.stderr:
        # AsyncSSH reports a dropped connection as a missing exit status, not an
        # exception. The probe is read-only, so let the bounded retry reconnect.
        raise asyncssh.ConnectionLost("staging_archive_probe_interrupted")
    if result.exit_status != 0 or result.interrupted or result.stderr:
        raise PanelOpError("staging_archive_invalid")
    if result.stdout == "missing\n":
        return None, 0
    match = re.fullmatch(r"([0-9]{1,19}) ([0-9a-f]{64})\n", result.stdout)
    if match is None:
        raise PanelOpError("staging_archive_invalid")
    size = int(match[1])
    if size > len(archive) or hashlib.sha256(memoryview(archive)[:size]).hexdigest() != match[2]:
        return size, 0
    return size, size


def _extract_payload_command(archive: bytes) -> str:
    return _archive_check(len(archive), hashlib.sha256(archive).hexdigest())


def _bridge_publish_command(source: str, candidate: ReleaseIdentity, *, selected: bool) -> str:
    """Keep the swap, VERSION and verified authority under one writer generation."""
    action = f"""
root = Path({PANEL_VAR_DIR!r})
stage = Path({_STAGING_DIR!r})
candidate = {candidate.as_dict()!r}
selected = {selected!r}
if code_digest(stage, "bridge") != candidate["digest"]:
    raise ManifestError("staged bridge changed")
if release_ordinal(stage) != candidate["release_ordinal"]:
    raise ManifestError("staged ordinal changed")
if (stage / "VERSION").read_text().strip() != candidate["version"]:
    raise ManifestError("staged version changed")

root.mkdir(parents=True, exist_ok=True)
backup = Path(tempfile.mkdtemp(prefix=".previous-", dir=stage))
version = backup / "new-version"
with version.open("x") as stream:
    stream.write(candidate["version"])
    stream.flush()
    os.fchmod(stream.fileno(), 0o644)
    os.fsync(stream.fileno())
previous = private_record(root, "bridge")
moves = []
def move(source, destination):
    os.replace(source, destination)
    moves.append((source, destination))

try:
    for name in ("app", "vendor", "VERSION"):
        live = root / name
        if os.path.lexists(live):
            move(live, backup / name)
        move(version if name == "VERSION" else stage / name, live)
    _sync_directory(root)
    if selected:
        # Never enroll the intermediate, unknown-ordinal identity.
        identity = installed_identities(root, enroll=False)["bridge"]
        if (identity is None or identity["layout"] != "legacy_fixed"
                or identity["version"] != candidate["version"]
                or identity["digest"] != candidate["digest"]):
            raise ManifestError("selected bridge changed")
        identity["release_ordinal"] = candidate["release_ordinal"]
        private_record(root, "bridge", identity)
except Exception:
    # A failed directory sync can follow a successful record replacement.
    # Only undo known moves while the previous authority is still present.
    if private_record(root, "bridge") == previous:
        for source, destination in reversed(moves):
            os.replace(destination, source)
        _sync_directory(root)
    raise
if selected:
    print(json.dumps(identity))
shutil.rmtree(stage)
"""
    return _identity_command(source, action, "BRILLIANT_BRIDGE_PUBLISH")


def _slider_state_directory(environment: str) -> str | None:
    """Read the supported systemd value forms; refuse ambiguous escape/continuation syntax."""
    directory = None
    for line in environment.splitlines():
        if not line.strip() or line.lstrip().startswith(("#", ";")):
            continue
        key, separator, raw = line.strip().partition("=")
        if not separator:
            continue
        raw = raw.strip()
        if raw.startswith("'") and re.fullmatch(r"'[^']*'", raw):
            value = raw[1:-1]
        elif raw.startswith('"') and re.fullmatch(r'"(?:[^"\\]|\\["\\])*"', raw):
            value = _env_unquote(raw)
        elif not any(character in raw for character in "'\"\\"):
            value = raw
        else:
            raise PanelOpError("slider_recovery_environment_unsupported")
        if key.strip() == "MOTION_DESIRED_STATE_DIR":
            directory = value
    return directory


async def _restore_virtual_sliders_on_uninstall(shell: PanelShell) -> None:
    """Require verified restoration before removing backups and retry code."""
    environment = await _checked(
        shell, f"if [ -e {PANEL_ENV_FILE} ]; then cat {PANEL_ENV_FILE}; fi"
    )
    configured_dir = _slider_state_directory(environment.stdout)
    if configured_dir and not configured_dir.startswith("/"):
        working = await _checked(
            shell, f"systemctl show --property=WorkingDirectory --value {SERVICE_NAME}"
        )
        working_dir = working.stdout.strip() or "/"
        if not working_dir.startswith("/") or "\n" in working_dir:
            raise PanelOpError("slider_recovery_working_directory_unknown")
        configured_dir = f"{working_dir.rstrip('/')}/{configured_dir}"
    state_paths = [f"{PANEL_VAR_DIR}/state/virtual-sliders.json"]
    configured_paths: list[str] = []
    if configured_dir:
        configured_paths.append(f"{configured_dir.rstrip('/')}/virtual-sliders.json")
        state_paths.extend(configured_paths)
    codec_source = await asyncio.to_thread(
        (Path(__file__).parent / "agent_payload/app/brilliant_mqtt/slider_config.py").read_text
    )
    await _checked(
        shell,
        f"{_PANEL_PYTHON} - <<'BRILLIANT_RESTORE_VIRTUAL_SLIDERS'\n"
        "import asyncio, json, os, sys\n"
        "from pathlib import Path\n"
        f"var_dir = Path({PANEL_VAR_DIR!r})\n"
        f"state_paths = list(dict.fromkeys({state_paths!r}))\n"
        f"explicit_paths = set({configured_paths!r})\n"
        "owned_roots = []\n"
        "def scan_failed(error):\n"
        "    raise error\n"
        f"for scan_root in (var_dir, Path({_STAGING_DIR!r})):\n"
        "    if scan_root.is_symlink():\n"
        "        raise ValueError('Unverified recovery scan root symlink')\n"
        "    if not scan_root.exists():\n"
        "        continue\n"
        "    owned_roots.append(scan_root.resolve(strict=True))\n"
        "    for root, directories, files in os.walk(scan_root, onerror=scan_failed):\n"
        "        if 'virtual-sliders.json' in files:\n"
        "            state_paths.append(str(Path(root) / 'virtual-sliders.json'))\n"
        "codec = {}\n"
        f"exec({codec_source!r}, codec)\n"
        "owners = {}\n"
        "def backups(path):\n"
        "    data = json.loads(path.read_text())\n"
        "    if not isinstance(data, dict):\n"
        "        raise ValueError('Invalid slider recovery state')\n"
        "    for row in data.values():\n"
        "        if not isinstance(row, dict) or 'original_slider_config' not in row:\n"
        "            raise ValueError('Invalid slider recovery row')\n"
        "        original = row['original_slider_config']\n"
        "        if original is None and (row.get('orphaned') is True or\n"
        "                row.get('mode') not in ('virtual', 'passthrough', "
        " 'virtual_dimmer', 'stepped', 'gesture_50')):\n"
        "            raise ValueError('Recovery row has no original slider configuration')\n"
        "        if original is not None and (not isinstance(original, str) or not original):\n"
        "            raise ValueError('Invalid original slider backup')\n"
        "        if (original is not None and\n"
        "                codec['decode_slider_config_target'](original) is None):\n"
        "            raise ValueError('Malformed original slider configuration')\n"
        "        if not all(isinstance(row.get(k), str) and row[k] for k in\n"
        "                   ('config_device_id', 'config_peripheral_id', 'config_var_name')):\n"
        "            raise ValueError('Incomplete slider recovery coordinates')\n"
        "        if original is not None:\n"
        "            target = tuple(row[k] for k in\n"
        "                ('config_device_id', 'config_peripheral_id', 'config_var_name'))\n"
        "            if target in owners and owners[target] != original:\n"
        "                raise ValueError('Conflicting slider originals across recovery files')\n"
        "            owners[target] = original\n"
        "    targets = {(r['config_device_id'], r['config_peripheral_id'],\n"
        "                r['config_var_name']) for r in data.values()\n"
        "                if r['original_slider_config'] is not None}\n"
        "    if len(targets) != sum(r['original_slider_config'] is not None\n"
        "                           for r in data.values()):\n"
        "        raise ValueError('Conflicting slider recovery coordinates')\n"
        "    return any(row['original_slider_config'] is not None for row in data.values())\n"
        "paths = []\n"
        "explicit_targets = {Path(name).resolve(strict=True) for name in explicit_paths\n"
        "                    if Path(name).exists() or Path(name).is_symlink()}\n"
        "for name in state_paths:\n"
        "    path = Path(name)\n"
        "    if not path.exists() and not path.is_symlink():\n"
        "        continue\n"
        "    resolved = path.resolve(strict=True)\n"
        "    if resolved not in explicit_targets and not any(\n"
        "            resolved.is_relative_to(root) for root in owned_roots):\n"
        "        raise ValueError('Discovered recovery file escapes owned removal roots')\n"
        "    if resolved not in paths:\n"
        "        paths.append(resolved)\n"
        "pending = [p for p in paths if backups(p)]\n"
        "if pending:\n"
        "    root = var_dir / 'current' if (var_dir / 'current').exists() else var_dir\n"
        "    if not (root / 'app').is_dir():\n"
        "        raise ValueError('Slider recovery payload missing')\n"
        "    sys.path[:0] = [str(root / sub) for sub in ('app', 'vendor')\n"
        "                    if (root / sub).is_dir()]\n"
        "    from brilliant_mqtt.virtual_sliders import restore_all_persisted_slider_bindings\n"
        "    for state_path in pending:\n"
        "        if not asyncio.run(restore_all_persisted_slider_bindings(state_path)):\n"
        "            sys.exit('Virtual slider restoration incomplete; retry uninstall')\n"
        "        if not state_path.exists() or backups(state_path):\n"
        "            sys.exit('Virtual slider recovery was not retired; retry uninstall')\n"
        "BRILLIANT_RESTORE_VIRTUAL_SLIDERS",
    )


_UNINSTALL_BRIDGE_STATE_COMMAND = (
    f"systemctl show {SERVICE_NAME} --property=LoadState --property=ActiveState "
    "--property=MainPID --property=ControlPID"
)


async def _quiesce_bridge_for_uninstall(shell: PanelShell) -> None:
    stopped = await shell.run(f"systemctl disable --now {SERVICE_NAME}")
    result = await shell.run(_UNINSTALL_BRIDGE_STATE_COMMAND)
    pairs = [line.partition("=") for line in result.stdout.splitlines() if line.strip()]
    state = {key: value.strip() for key, separator, value in pairs if separator}
    properties = {"LoadState", "ActiveState", "MainPID", "ControlPID"}
    if (
        len(pairs) != len(state)
        or not {"LoadState", "ActiveState"} <= state.keys()
        or not state.keys() <= properties
        or stopped.exit_status < 0
        or result.exit_status < 0
    ):
        raise PanelOpError("slider_recovery_writer_state_unknown")
    absent = state["LoadState"] == "not-found" and state["ActiveState"] == "inactive"
    if absent and (stopped.exit_status not in {0, 1} or result.exit_status not in {0, 1}):
        raise PanelOpError("slider_recovery_writer_state_unknown")
    if not absent and (stopped.exit_status != 0 or result.exit_status != 0):
        raise PanelOpError("slider_recovery_stop_failed")
    if not absent and state.keys() != properties:
        raise PanelOpError("slider_recovery_writer_state_unknown")
    if (
        state["LoadState"] not in {"loaded", "masked", "not-found"}
        or state["ActiveState"] != "inactive"
        or state.get("MainPID", "0") != "0"
        or state.get("ControlPID", "0") != "0"
        or (state["LoadState"] == "not-found" and not absent)
    ):
        raise PanelOpError("slider_recovery_writer_not_quiescent")


async def uninstall(shell: PanelShell) -> None:
    """Stop + disable + remove everything the integration owns on the panel.

    Restoration requires a successfully stopped writer or positively confirmed
    absent unit. Every removal and the reload must also succeed.
    """
    if await baseline_retained(shell):
        raise PanelOpError("baseline_retained_finalize_first")
    await _quiesce_bridge_for_uninstall(shell)
    await _restore_virtual_sliders_on_uninstall(shell)
    await _checked(shell, f"rm -f {PANEL_UNIT_FILE} {PANEL_ENV_FILE}")
    await _checked(shell, f"rm -rf {PANEL_VAR_DIR} {_STAGING_DIR} {_STAGING_TARBALL}")
    await _checked(shell, "systemctl daemon-reload")


# ---------------------------------------------------------------------------
# Voice satellite recipes
# ---------------------------------------------------------------------------

VOICE_INSPECT_COMMAND = (
    f"test -f {PANEL_VOICE_UNIT_FILE} && echo unit=1 || echo unit=0; "
    f"test -f {PANEL_VOICE_ENV_FILE} && echo env=1 || echo env=0; "
    f"systemctl is-enabled {VOICE_SERVICE_NAME} >/dev/null 2>&1"
    f" && echo enabled=1 || echo enabled=0; "
    f"systemctl is-active {VOICE_SERVICE_NAME} >/dev/null 2>&1"
    f" && echo active=1 || echo active=0; "
    f"test -f {PANEL_VOICE_VAR_DIR}/app/brilliant_voice/__main__.py "
    f"&& test -d {PANEL_VOICE_VAR_DIR}/lva && test -d {PANEL_VOICE_VAR_DIR}/python "
    f"&& echo payload=1 || echo payload=0; "
    f"cat {PANEL_VOICE_VERSION_FILE} 2>/dev/null || true"
)


@dataclass(frozen=True)
class VoicePanelState:
    """Parsed result of one inspect_voice() probe."""

    unit_present: bool
    env_present: bool
    enabled: bool
    active: bool
    payload_present: bool  # supervisor entry + lva/ + python/ all present
    payload_version: str | None


async def inspect_voice(shell: PanelShell) -> VoicePanelState:
    """Probe voice install/health state in one shell round-trip."""
    result = await shell.run(VOICE_INSPECT_COMMAND)
    flags: dict[str, bool] = {}
    version: str | None = None
    for line in result.stdout.splitlines():
        key, sep, value = line.partition("=")
        if sep and key in ("unit", "env", "enabled", "active", "payload"):
            flags[key] = value == "1"
        elif line.strip():
            version = line.strip()
    return VoicePanelState(
        unit_present=flags.get("unit", False),
        env_present=flags.get("env", False),
        enabled=flags.get("enabled", False),
        active=flags.get("active", False),
        payload_present=flags.get("payload", False),
        payload_version=version,
    )


def render_voice_env(
    panel: str,
    name: str,
    api_port: int,
    wake_word: str,
    ha_host: str,
    enable_aec: bool,
) -> str:
    """Render /etc/brilliant-voice.env — exactly what brilliant_voice/config.py reads."""
    return (
        f"BRILLIANT_PANEL={_env_quote(panel)}\n"
        f"VOICE_NAME={_env_quote(name)}\n"
        f"VOICE_API_PORT={api_port}\n"
        f"VOICE_WAKE_WORD={_env_quote(wake_word)}\n"
        f"VOICE_HA_HOST={_env_quote(ha_host)}\n"
        f"VOICE_ENABLE_AEC={1 if enable_aec else 0}\n"
        f"LOG_LEVEL=INFO\n"
    )


_VOICE_ARCH_CHECK = '[ "$(uname -m)" = armv7l ]'


async def require_voice_architecture(shell: PanelShell) -> None:
    """Refuse unsupported native voice code before configuring or starting it."""
    arch_check = await shell.run(_VOICE_ARCH_CHECK)
    if arch_check.exit_status != 0:
        raise PanelOpError(
            "voice satellite payload is armv7l-only; this panel's architecture is "
            "not supported (see docs/brilliant-panel/i350-support.md)"
        )


async def deploy_voice_payload(shell: PanelShell, local_tarball_path: str, version: str) -> None:
    """Upload the voice payload tarball and swap the extracted tree into place.

    *local_tarball_path* is the downloaded brilliant-voice-payload-*.tar.gz (its top
    dir is brilliant-voice/, stripped on extract). Stage+swap so a failed transfer
    or extract never half-replaces a working install; the current tree is moved aside
    (not rm) so a mid-swap mv failure stays recoverable.

    The payload bundles armv7l native code, so any other architecture is refused
    before anything on the panel is touched (issue #155).
    """
    await require_voice_architecture(shell)
    await shell.run(f"rm -rf {_VOICE_STAGING_DIR} {_VOICE_STAGING_TARBALL}")
    await shell.put_file(local_tarball_path, _VOICE_STAGING_TARBALL, 0o644)
    await _checked(shell, _voice_swap_command())
    await shell.put_bytes(version.encode(), PANEL_VOICE_VERSION_FILE, 0o644)


def _voice_swap_command() -> str:
    return " && ".join(
        [
            f"mkdir -p {_VOICE_STAGING_DIR}",
            f"tar xzf {_VOICE_STAGING_TARBALL} -C {_VOICE_STAGING_DIR} --strip-components=1",
            f"rm -f {_VOICE_STAGING_TARBALL}",
            f"rm -rf {PANEL_VOICE_VAR_DIR}.bak",
            f"{{ [ -e {PANEL_VOICE_VAR_DIR} ] && "
            f"mv {PANEL_VOICE_VAR_DIR} {PANEL_VOICE_VAR_DIR}.bak; true; }}",
            f"mv {_VOICE_STAGING_DIR} {PANEL_VOICE_VAR_DIR}",
            f"rm -rf {PANEL_VOICE_VAR_DIR}.bak",
        ]
    )


async def ensure_voice_config(shell: PanelShell, env_content: str) -> None:
    """Install the voice unit (from the deployed payload) + write env to /etc + staged.

    The systemd unit lives in /var (inside the payload, OTA-persistent); /etc is
    OTA-replaced, so copy the unit into /etc and write the env to both /etc and the
    /var staged copy. The env carries no secret but stays 0600 to match the bridge.
    """
    await require_voice_architecture(shell)
    await _checked(shell, f"mkdir -p {PANEL_VOICE_STAGED_DIR}")
    await _checked(
        shell, f"cp {PANEL_VOICE_VAR_DIR}/{VOICE_SERVICE_NAME}.service {PANEL_VOICE_UNIT_FILE}"
    )
    env_bytes = env_content.encode()
    await shell.put_bytes(env_bytes, PANEL_VOICE_ENV_FILE, 0o600)
    await shell.put_bytes(env_bytes, _VOICE_STAGED_ENV, 0o600)
    await _checked(shell, "systemctl daemon-reload")


async def enable_voice(shell: PanelShell) -> None:
    await require_voice_architecture(shell)
    await _checked(shell, f"systemctl enable --now {VOICE_SERVICE_NAME}")


async def restart_voice(shell: PanelShell) -> None:
    await require_voice_architecture(shell)
    await _checked(shell, f"systemctl restart {VOICE_SERVICE_NAME}")


async def uninstall_voice(shell: PanelShell) -> None:
    """Stop + disable + remove everything the voice feature owns on the panel."""
    await shell.run(f"systemctl disable --now {VOICE_SERVICE_NAME} 2>/dev/null || true")
    await _checked(shell, f"rm -f {PANEL_VOICE_UNIT_FILE} {PANEL_VOICE_ENV_FILE}")
    await _checked(
        shell, f"rm -rf {PANEL_VOICE_VAR_DIR} {_VOICE_STAGING_DIR} {_VOICE_STAGING_TARBALL}"
    )
    await _checked(shell, "systemctl daemon-reload")


# ---------------------------------------------------------------------------
# HA mirror recipes
# ---------------------------------------------------------------------------

HA_MIRROR_INSPECT_COMMAND = (
    f"test -f {PANEL_HA_MIRROR_UNIT_FILE} && echo unit=1 || echo unit=0; "
    f"test -f {PANEL_HA_MIRROR_ENV_FILE} && echo env=1 || echo env=0; "
    f"systemctl is-enabled {HA_MIRROR_SERVICE_NAME} >/dev/null 2>&1"
    f" && echo enabled=1 || echo enabled=0; "
    f"systemctl is-active {HA_MIRROR_SERVICE_NAME} >/dev/null 2>&1"
    f" && echo active=1 || echo active=0; "
    f"test -f {_HA_MIRROR_STAGED_ENV} && echo senv=1 || echo senv=0; "
    f"test -f {PANEL_HA_MIRROR_APP_DIR}/brilliant_ha_mirror/__main__.py "
    f"&& echo payload=1 || echo payload=0"
)


@dataclass(frozen=True)
class HaMirrorState:
    """Parsed result of one inspect_ha_mirror() probe."""

    unit_present: bool
    env_present: bool
    enabled: bool
    active: bool
    staged_env_present: bool
    payload_present: bool


async def inspect_ha_mirror(shell: PanelShell) -> HaMirrorState:
    """Probe HA mirror state, accepting only a complete unambiguous proof."""
    result = await shell.run(HA_MIRROR_INSPECT_COMMAND)
    expected = {"unit", "env", "enabled", "active", "senv", "payload"}
    if result.exit_status != 0:
        raise PanelOpError("HA mirror inspection failed")
    flags: dict[str, bool] = {}
    for line in result.stdout.splitlines():
        key, sep, value = line.partition("=")
        if not sep or key not in expected or key in flags or value not in {"0", "1"}:
            raise PanelOpError("HA mirror inspection returned ambiguous state")
        flags[key] = value == "1"
    if set(flags) != expected:
        raise PanelOpError("HA mirror inspection returned incomplete state")
    return HaMirrorState(
        unit_present=flags["unit"],
        env_present=flags["env"],
        enabled=flags["enabled"],
        active=flags["active"],
        staged_env_present=flags["senv"],
        payload_present=flags["payload"],
    )


def render_ha_mirror_env(
    *,
    panel: str,
    ha_ws_url: str,
    ha_token: str,
    mirror_label: str,
    leader_priority: int,
    mqtt_host: str,
    mqtt_port: int,
    mqtt_username: str,
    mqtt_password: str,
) -> str:
    """Render the HA mirror env file, including secret and leader-election settings."""
    return (
        f"PANEL={_env_quote(panel)}\n"
        f"HA_WS_URL={_env_quote(ha_ws_url)}\n"
        f"HA_TOKEN={_env_quote(ha_token)}\n"
        f"MIRROR_LABEL={_env_quote(mirror_label)}\n"
        f"LEADER_PRIORITY={_env_quote(str(leader_priority))}\n"
        f"MQTT_HOST={_env_quote(mqtt_host)}\n"
        f"MQTT_PORT={_env_quote(str(mqtt_port))}\n"
        f"MQTT_USERNAME={_env_quote(mqtt_username)}\n"
        f"MQTT_PASSWORD={_env_quote(mqtt_password)}\n"
        "LOG_LEVEL=INFO\n"
    )


async def deploy_ha_mirror(shell: PanelShell, local_dir: str) -> None:
    """Upload local_dir (contains brilliant_ha_mirror/) and swap its app into place."""
    await shell.run(f"rm -rf {_HA_MIRROR_STAGING_DIR}")
    await shell.put_dir(local_dir, _HA_MIRROR_STAGING_DIR)
    await _checked(shell, _ha_mirror_swap_command())


def _ha_mirror_swap_command() -> str:
    """Move-aside swap for the HA mirror app directory."""
    return " && ".join(
        [
            f"mkdir -p {PANEL_HA_MIRROR_VAR_DIR}",
            f"rm -rf {PANEL_HA_MIRROR_APP_DIR}.bak",
            f"{{ [ -e {PANEL_HA_MIRROR_APP_DIR} ] && "
            f"mv {PANEL_HA_MIRROR_APP_DIR} {PANEL_HA_MIRROR_APP_DIR}.bak; true; }}",
            f"mv {_HA_MIRROR_STAGING_DIR} {PANEL_HA_MIRROR_APP_DIR}",
            f"rm -rf {PANEL_HA_MIRROR_APP_DIR}.bak",
        ]
    )


async def ensure_ha_mirror_config(shell: PanelShell, unit_content: str, env_content: str) -> None:
    """Write the HA mirror unit and live/staged secret env, then reload systemd."""
    await _checked(shell, f"mkdir -p {PANEL_HA_MIRROR_STAGED_DIR}")
    await shell.put_bytes(unit_content.encode(), PANEL_HA_MIRROR_UNIT_FILE, 0o644)
    env_bytes = env_content.encode()
    await shell.put_bytes(env_bytes, PANEL_HA_MIRROR_ENV_FILE, 0o600)
    await shell.put_bytes(env_bytes, _HA_MIRROR_STAGED_ENV, 0o600)
    await _checked(shell, "systemctl daemon-reload")


async def enable_ha_mirror(shell: PanelShell) -> None:
    await _checked(shell, f"systemctl enable --now {HA_MIRROR_SERVICE_NAME}")


async def uninstall_ha_mirror(shell: PanelShell) -> None:
    """Stop + disable + remove everything the HA mirror feature owns on the panel."""
    await shell.run(f"systemctl disable --now {HA_MIRROR_SERVICE_NAME} 2>/dev/null || true")
    await _checked(shell, f"rm -f {PANEL_HA_MIRROR_UNIT_FILE} {PANEL_HA_MIRROR_ENV_FILE}")
    await _checked(shell, f"rm -rf {PANEL_HA_MIRROR_VAR_DIR}")
    await _checked(shell, "systemctl daemon-reload")


def _parse_watchdog_probe(stdout: str) -> tuple[dict[str, bool], str | None]:
    """Split a watchdog inspect probe into its key=value flags + the VERSION marker.

    The marker is the last non-empty line that is not a ``key=value`` flag (the
    ``cat VERSION`` tail of the probe); it is None when the file is absent — a
    legacy install that predates the marker.
    """
    flags: dict[str, bool] = {}
    version: str | None = None
    for line in stdout.splitlines():
        key, sep, value = line.partition("=")
        if sep and key in ("unit", "enabled", "active", "payload"):
            flags[key] = value == "1"
        elif line.strip():
            version = line.strip()
    return flags, version


# ---------------------------------------------------------------------------
# Wi-Fi watchdog recipes
# ---------------------------------------------------------------------------

_WATCHDOG_STAGING_DIR = f"{PANEL_WIFI_WATCHDOG_DIR}.staging"
_WATCHDOG_STAGED_UNIT = f"{PANEL_WIFI_WATCHDOG_DIR}/{WIFI_WATCHDOG_SERVICE_NAME}.service"
_WATCHDOG_LOG_FILE = f"{PANEL_VAR_DIR}/wifi-watchdog.log"
_WATCHDOG_STATE_FILE = f"{PANEL_VAR_DIR}/wifi-watchdog.state"

WIFI_WATCHDOG_INSPECT_COMMAND = (
    f"test -f {PANEL_WIFI_WATCHDOG_UNIT_FILE} && echo unit=1 || echo unit=0; "
    f"systemctl is-enabled {WIFI_WATCHDOG_SERVICE_NAME} >/dev/null 2>&1"
    f" && echo enabled=1 || echo enabled=0; "
    f"systemctl is-active {WIFI_WATCHDOG_SERVICE_NAME} >/dev/null 2>&1"
    f" && echo active=1 || echo active=0; "
    f"test -f {PANEL_WIFI_WATCHDOG_DIR}/brilliant_wifi_watchdog/run.py "
    f"&& echo payload=1 || echo payload=0; "
    f"cat {PANEL_WIFI_WATCHDOG_DIR}/VERSION 2>/dev/null || true"
)


@dataclass(frozen=True)
class WifiWatchdogState:
    """Parsed result of one inspect_wifi_watchdog() probe."""

    unit_present: bool
    enabled: bool
    active: bool
    payload_present: bool  # run.py entrypoint present inside PANEL_WIFI_WATCHDOG_DIR
    # Release marker written by deploy_*_watchdog (PANEL_WIFI_WATCHDOG_DIR/VERSION); None on a
    # legacy install that predates the marker, so a relay converges it too.
    version: str | None = None


async def inspect_wifi_watchdog(shell: PanelShell) -> WifiWatchdogState:
    """Probe Wi-Fi watchdog install/health state in one shell round-trip."""
    result = await shell.run(WIFI_WATCHDOG_INSPECT_COMMAND)
    flags, version = _parse_watchdog_probe(result.stdout)
    return WifiWatchdogState(
        unit_present=flags.get("unit", False),
        enabled=flags.get("enabled", False),
        active=flags.get("active", False),
        payload_present=flags.get("payload", False),
        version=version,
    )


async def deploy_wifi_watchdog(shell: PanelShell, local_dir: str, version: str) -> bool:
    """Return whether the Wi-Fi watchdog code was replaced.

    *local_dir* is the integration payload's agent_payload/wifi_watchdog/, which
    contains the brilliant_wifi_watchdog/ package. Shipped as ONE gzipped
    tarball (see _deploy_watchdog_tarball); the current dir is moved aside
    (.bak) so a mid-swap failure stays recoverable.

    *version* is the bundled payload release (agent_payload/VERSION); it is
    stamped to {PANEL_WIFI_WATCHDOG_DIR}/VERSION only AFTER the swap succeeds, so the marker always
    describes the tree that is actually live and a relay can converge on it.

    Result on panel: {PANEL_WIFI_WATCHDOG_DIR}/brilliant_wifi_watchdog/run.py + VERSION.
    """
    return await _deploy_watchdog_tarball(
        shell,
        local_dir,
        _WATCHDOG_STAGING_DIR,
        f"{_WATCHDOG_STAGING_DIR}.tar.gz",
        _watchdog_swap_command(),
        f"{PANEL_WIFI_WATCHDOG_DIR}/VERSION",
        version,
    )


def _watchdog_swap_command() -> str:
    """Move-aside swap for the watchdog directory.

    Ensures the parent /var/brilliant-mqtt exists (bridge already creates it, but
    the watchdog may be deployed standalone), moves the current install aside to
    .bak, puts the staged dir in place, then drops the backup.  A single failed
    mv leaves a restorable .bak rather than a missing install.
    """
    return " && ".join(
        [
            f"mkdir -p {PANEL_VAR_DIR}",
            f"rm -rf {PANEL_WIFI_WATCHDOG_DIR}.bak",
            f"{{ [ -e {PANEL_WIFI_WATCHDOG_DIR} ] && "
            f"mv {PANEL_WIFI_WATCHDOG_DIR} {PANEL_WIFI_WATCHDOG_DIR}.bak; true; }}",
            f"mv {_WATCHDOG_STAGING_DIR} {PANEL_WIFI_WATCHDOG_DIR}",
            f"rm -rf {PANEL_WIFI_WATCHDOG_DIR}.bak",
        ]
    )


async def ensure_wifi_watchdog_unit(shell: PanelShell, unit_content: str) -> None:
    """Write the watchdog unit to /etc and a staged OTA-proof copy, then reload.

    The watchdog has no env file of its own; the systemd unit uses
    EnvironmentFile=-/etc/brilliant-mqtt.env (optional, shared with the bridge).
    """
    admission = await _guard_release(shell, "wifi_watchdog")
    if _keeps_incumbent(admission, "wifi_watchdog"):
        await _ensure_preserved_unit(shell, admission, "wifi_watchdog", None)
        return
    if not admission.changes["wifi_watchdog"]:
        await _ensure_preserved_unit(shell, admission, "wifi_watchdog", unit_content)
        return
    _require_candidate_code(admission, "wifi_watchdog")
    await _checked(shell, f"mkdir -p {PANEL_WIFI_WATCHDOG_DIR}")
    unit_bytes = unit_content.encode()
    await shell.put_bytes(unit_bytes, PANEL_WIFI_WATCHDOG_UNIT_FILE, 0o644)
    await shell.put_bytes(unit_bytes, _WATCHDOG_STAGED_UNIT, 0o644)
    await _checked(shell, "systemctl daemon-reload")
    if "wifi_watchdog" in admission.pending:
        await _complete_identity(shell, admission, "wifi_watchdog")


async def enable_wifi_watchdog(shell: PanelShell) -> None:
    await _checked(shell, f"systemctl enable --now {WIFI_WATCHDOG_SERVICE_NAME}")


async def restart_wifi_watchdog(shell: PanelShell) -> None:
    """Restart the running watchdog so freshly deployed code is actually loaded."""
    await _checked(shell, f"systemctl restart {WIFI_WATCHDOG_SERVICE_NAME}")


async def uninstall_wifi_watchdog(shell: PanelShell) -> None:
    """Stop + disable + remove everything the Wi-Fi watchdog owns on the panel.

    Removes the unit file, the code directory (+ staging sibling), and the
    watchdog's persistent log/state files that live as siblings to the bridge's
    PANEL_VAR_DIR.  PANEL_VAR_DIR itself is NOT removed — it belongs to the bridge.
    """
    await shell.run(f"systemctl disable --now {WIFI_WATCHDOG_SERVICE_NAME} 2>/dev/null || true")
    await _checked(shell, f"rm -f {PANEL_WIFI_WATCHDOG_UNIT_FILE}")
    await _checked(shell, f"rm -rf {PANEL_WIFI_WATCHDOG_DIR} {_WATCHDOG_STAGING_DIR}")
    await _checked(shell, f"rm -f {_WATCHDOG_LOG_FILE} {_WATCHDOG_STATE_FILE}")
    await _checked(shell, "systemctl daemon-reload")


# ---------------------------------------------------------------------------
# Bus-health watchdog recipes
# ---------------------------------------------------------------------------

_BUS_WATCHDOG_STAGING_DIR = f"{PANEL_BUS_WATCHDOG_DIR}.staging"
_BUS_WATCHDOG_STAGED_UNIT = f"{PANEL_BUS_WATCHDOG_DIR}/{BUS_WATCHDOG_SERVICE_NAME}.service"
_BUS_WATCHDOG_LOG_FILE = f"{PANEL_VAR_DIR}/bus-watchdog.log"
_BUS_WATCHDOG_STATE_FILE = f"{PANEL_VAR_DIR}/bus-watchdog.state"

BUS_WATCHDOG_INSPECT_COMMAND = (
    f"test -f {PANEL_BUS_WATCHDOG_UNIT_FILE} && echo unit=1 || echo unit=0; "
    f"systemctl is-enabled {BUS_WATCHDOG_SERVICE_NAME} >/dev/null 2>&1"
    f" && echo enabled=1 || echo enabled=0; "
    f"systemctl is-active {BUS_WATCHDOG_SERVICE_NAME} >/dev/null 2>&1"
    f" && echo active=1 || echo active=0; "
    f"test -f {PANEL_BUS_WATCHDOG_DIR}/brilliant_bus_watchdog/run.py "
    f"&& echo payload=1 || echo payload=0; "
    f"cat {PANEL_BUS_WATCHDOG_DIR}/VERSION 2>/dev/null || true"
)


@dataclass(frozen=True)
class BusWatchdogState:
    """Parsed result of one inspect_bus_watchdog() probe."""

    unit_present: bool
    enabled: bool
    active: bool
    payload_present: bool  # run.py entrypoint present inside PANEL_BUS_WATCHDOG_DIR
    # Release marker written by deploy_*_watchdog (PANEL_BUS_WATCHDOG_DIR/VERSION); None on a
    # legacy install that predates the marker, so a relay converges it too.
    version: str | None = None


async def inspect_bus_watchdog(shell: PanelShell) -> BusWatchdogState:
    """Probe bus-health watchdog install/health state in one shell round-trip."""
    result = await shell.run(BUS_WATCHDOG_INSPECT_COMMAND)
    flags, version = _parse_watchdog_probe(result.stdout)
    return BusWatchdogState(
        unit_present=flags.get("unit", False),
        enabled=flags.get("enabled", False),
        active=flags.get("active", False),
        payload_present=flags.get("payload", False),
        version=version,
    )


async def deploy_bus_watchdog(shell: PanelShell, local_dir: str, version: str) -> bool:
    """Return whether the bus watchdog code was replaced.

    *local_dir* is the integration payload's agent_payload/bus_watchdog/, which
    contains the brilliant_bus_watchdog/ package. Shipped as ONE gzipped
    tarball (see _deploy_watchdog_tarball); the current dir is moved aside
    (.bak) so a mid-swap failure stays recoverable.

    *version* is the bundled payload release (agent_payload/VERSION); it is
    stamped to {PANEL_BUS_WATCHDOG_DIR}/VERSION only AFTER the swap succeeds, so the marker always
    describes the tree that is actually live and a relay can converge on it.

    Result on panel: {PANEL_BUS_WATCHDOG_DIR}/brilliant_bus_watchdog/run.py + VERSION.
    """
    return await _deploy_watchdog_tarball(
        shell,
        local_dir,
        _BUS_WATCHDOG_STAGING_DIR,
        f"{_BUS_WATCHDOG_STAGING_DIR}.tar.gz",
        _bus_watchdog_swap_command(),
        f"{PANEL_BUS_WATCHDOG_DIR}/VERSION",
        version,
    )


async def _deploy_watchdog_tarball(
    shell: PanelShell,
    local_dir: str,
    staging_dir: str,
    staging_tarball: str,
    swap_command: str,
    version_file: str,
    version: str,
) -> bool:
    """Ship a watchdog payload as ONE gzipped tarball, extract, then swap.

    The 2026-09-10 guest-bath failure showed asyncssh's recursive put_dir stalls
    past the 120 s SFTP timeout on marginal Wi-Fi links (one round trip per
    file), so a watchdog redeploy could fail while the bridge update — one
    streamed tarball — succeeded in the same SSH session, silently leaving the
    VERSION marker converged but the running process stale. The watchdog
    payload is ~20 KB, so it gets the same treatment as deploy_payload: the
    tree is tarred off-loop in memory and streamed in one SFTP write. A failed
    transfer never triggers the swap, so it can never half-replace a working
    install.
    """
    component = (
        "wifi_watchdog"
        if version_file.startswith(PANEL_WIFI_WATCHDOG_DIR + "/")
        else "bus_watchdog"
    )
    payload_dir = str(Path(local_dir).parent)
    admission = await _guard_release(shell, component, payload_dir)
    if not admission.changes[component]:
        return False
    _require_code_change_allowed(admission, component)
    if version != admission.candidate[component].version:
        raise PanelOpError("release_candidate_changed")
    loop = asyncio.get_running_loop()
    archive = await loop.run_in_executor(None, _build_watchdog_archive, local_dir)
    await shell.run(f"rm -rf {staging_dir} {staging_tarball}")
    await shell.put_bytes(archive, staging_tarball, 0o600)
    await _checked(
        shell,
        " && ".join(
            [
                f"mkdir -p {staging_dir}",
                f"tar xzf {staging_tarball} -C {staging_dir}",
                f"rm -f {staging_tarball}",
            ]
        ),
    )
    await _revalidate_release(shell, admission, payload_dir)
    await _checked(shell, swap_command)
    await shell.put_bytes(version.encode(), version_file, 0o644)
    admission.pending.add(component)
    incumbent = admission.incumbent[component]
    if incumbent is None or incumbent.layout == "legacy_fixed":
        await _complete_identity(shell, admission, component)
    return True


def _build_watchdog_archive(local_dir: str) -> bytes:
    """Build the watchdog payload tarball off-loop; reuses the payload normalizer."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        archive.add(local_dir, arcname=".", filter=_normalize_payload_member)
    return buffer.getvalue()


def _bus_watchdog_swap_command() -> str:
    """Move-aside swap for the bus watchdog directory.

    Ensures the parent /var/brilliant-mqtt exists (bridge already creates it, but
    the watchdog may be deployed standalone), moves the current install aside to
    .bak, puts the staged dir in place, then drops the backup.  A single failed
    mv leaves a restorable .bak rather than a missing install.
    """
    return " && ".join(
        [
            f"mkdir -p {PANEL_VAR_DIR}",
            f"rm -rf {PANEL_BUS_WATCHDOG_DIR}.bak",
            f"{{ [ -e {PANEL_BUS_WATCHDOG_DIR} ] && "
            f"mv {PANEL_BUS_WATCHDOG_DIR} {PANEL_BUS_WATCHDOG_DIR}.bak; true; }}",
            f"mv {_BUS_WATCHDOG_STAGING_DIR} {PANEL_BUS_WATCHDOG_DIR}",
            f"rm -rf {PANEL_BUS_WATCHDOG_DIR}.bak",
        ]
    )


async def ensure_bus_watchdog_unit(shell: PanelShell, unit_content: str) -> None:
    """Write the bus watchdog unit to /etc and a staged OTA-proof copy, then reload.

    The watchdog has no env file of its own; the systemd unit uses
    EnvironmentFile=-/etc/brilliant-mqtt.env (optional, shared with the bridge).
    """
    admission = await _guard_release(shell, "bus_watchdog")
    if _keeps_incumbent(admission, "bus_watchdog"):
        await _ensure_preserved_unit(shell, admission, "bus_watchdog", None)
        return
    if not admission.changes["bus_watchdog"]:
        await _ensure_preserved_unit(shell, admission, "bus_watchdog", unit_content)
        return
    _require_candidate_code(admission, "bus_watchdog")
    await _checked(shell, f"mkdir -p {PANEL_BUS_WATCHDOG_DIR}")
    unit_bytes = unit_content.encode()
    await shell.put_bytes(unit_bytes, PANEL_BUS_WATCHDOG_UNIT_FILE, 0o644)
    await shell.put_bytes(unit_bytes, _BUS_WATCHDOG_STAGED_UNIT, 0o644)
    await _checked(shell, "systemctl daemon-reload")
    if "bus_watchdog" in admission.pending:
        await _complete_identity(shell, admission, "bus_watchdog")


async def enable_bus_watchdog(shell: PanelShell) -> None:
    await _checked(shell, f"systemctl enable --now {BUS_WATCHDOG_SERVICE_NAME}")


async def restart_bus_watchdog(shell: PanelShell) -> None:
    """Restart the running watchdog so freshly deployed code is actually loaded."""
    await _checked(shell, f"systemctl restart {BUS_WATCHDOG_SERVICE_NAME}")


async def uninstall_bus_watchdog(shell: PanelShell) -> None:
    """Stop + disable + remove everything the bus watchdog owns on the panel.

    Removes the unit file, the code directory (+ staging sibling), and the
    watchdog's persistent log/state files that live as siblings to the bridge's
    PANEL_VAR_DIR.  PANEL_VAR_DIR itself is NOT removed — it belongs to the bridge.
    """
    await shell.run(f"systemctl disable --now {BUS_WATCHDOG_SERVICE_NAME} 2>/dev/null || true")
    await _checked(shell, f"rm -f {PANEL_BUS_WATCHDOG_UNIT_FILE}")
    await _checked(shell, f"rm -rf {PANEL_BUS_WATCHDOG_DIR} {_BUS_WATCHDOG_STAGING_DIR}")
    await _checked(shell, f"rm -f {_BUS_WATCHDOG_LOG_FILE} {_BUS_WATCHDOG_STATE_FILE}")
    await _checked(shell, "systemctl daemon-reload")


# ---------------------------------------------------------------------------
# diyHue CA-recovery hook recipes
# ---------------------------------------------------------------------------

_HUE_CA_STAGING_DIR = f"{PANEL_HUE_CA_DIR}.staging"
# Staged OTA-proof unit copies, mirroring _BUS_WATCHDOG_STAGED_UNIT. Two units (the
# hook is a periodic oneshot: a .service the timer activates + the .timer itself).
_HUE_CA_STAGED_SERVICE = f"{PANEL_HUE_CA_DIR}/{os.path.basename(PANEL_HUE_CA_SERVICE_UNIT_FILE)}"
_HUE_CA_STAGED_TIMER = f"{PANEL_HUE_CA_DIR}/{os.path.basename(PANEL_HUE_CA_TIMER_UNIT_FILE)}"

HUE_CA_INSPECT_COMMAND = (
    f"test -f {PANEL_HUE_CA_DIR}/brilliant_hue_ca/run.py && echo payload=1 || echo payload=0"
)


@dataclass(frozen=True)
class HueCaState:
    """Parsed result of one inspect_hue_ca() probe."""

    payload_present: bool  # run.py entrypoint present inside PANEL_HUE_CA_DIR


async def inspect_hue_ca(shell: PanelShell) -> HueCaState:
    """Probe diyHue CA-recovery hook install state in one shell round-trip."""
    result = await shell.run(HUE_CA_INSPECT_COMMAND)
    flags: dict[str, bool] = {}
    for line in result.stdout.splitlines():
        key, sep, value = line.partition("=")
        if sep and key == "payload":
            flags[key] = value == "1"
    return HueCaState(payload_present=flags.get("payload", False))


async def deploy_hue_ca(shell: PanelShell, local_dir: str, ca_pem: str) -> None:
    """Upload local_dir (contains brilliant_hue_ca/), swap into place, write the CA.

    *local_dir* is the integration payload's agent_payload/hue_ca/, which contains
    the brilliant_hue_ca/ package. Stage+swap via put_dir so a failed transfer never
    half-replaces a working install; the current dir is moved aside (.bak) so a
    mid-swap failure stays recoverable. The operator's CA PEM is written LAST, after
    the swap succeeds, to its own top-level path (PANEL_HUE_CA_CERT_FILE, outside
    PANEL_HUE_CA_DIR) so a failed code swap never leaves a stale/half-written CA.

    Result on panel: {PANEL_HUE_CA_DIR}/brilliant_hue_ca/run.py + PANEL_HUE_CA_CERT_FILE.
    """
    await shell.run(f"rm -rf {_HUE_CA_STAGING_DIR}")
    await shell.put_dir(local_dir, _HUE_CA_STAGING_DIR)
    await _checked(shell, _hue_ca_swap_command())
    await _checked(shell, f"mkdir -p {os.path.dirname(PANEL_HUE_CA_CERT_FILE)}")
    await shell.put_bytes(ca_pem.encode(), PANEL_HUE_CA_CERT_FILE, 0o644)


def _hue_ca_swap_command() -> str:
    """Move-aside swap for the hue-ca recovery hook directory.

    Ensures the parent /var/brilliant-mqtt exists (bridge already creates it, but
    the hook may be deployed standalone), moves the current install aside to .bak,
    puts the staged dir in place, then drops the backup. A single failed mv leaves
    a restorable .bak rather than a missing install.
    """
    return " && ".join(
        [
            f"mkdir -p {PANEL_VAR_DIR}",
            f"rm -rf {PANEL_HUE_CA_DIR}.bak",
            f"{{ [ -e {PANEL_HUE_CA_DIR} ] && "
            f"mv {PANEL_HUE_CA_DIR} {PANEL_HUE_CA_DIR}.bak; true; }}",
            f"mv {_HUE_CA_STAGING_DIR} {PANEL_HUE_CA_DIR}",
            f"rm -rf {PANEL_HUE_CA_DIR}.bak",
        ]
    )


async def ensure_hue_ca_units(shell: PanelShell, service_content: str, timer_content: str) -> None:
    """Write the hue-ca service+timer to /etc and staged OTA-proof copies, then reload.

    The hook has no env file of its own — the oneshot service execs the deployed
    run.py directly, which reads PANEL_HUE_CA_CERT_FILE itself. Both units are
    staged under PANEL_HUE_CA_DIR (like _BUS_WATCHDOG_STAGED_UNIT) so a firmware
    OTA that wipes /etc leaves a restorable copy in the OTA-proof /var tree.
    """
    await _checked(shell, f"mkdir -p {PANEL_HUE_CA_DIR}")
    service_bytes = service_content.encode()
    timer_bytes = timer_content.encode()
    await shell.put_bytes(service_bytes, PANEL_HUE_CA_SERVICE_UNIT_FILE, 0o644)
    await shell.put_bytes(timer_bytes, PANEL_HUE_CA_TIMER_UNIT_FILE, 0o644)
    await shell.put_bytes(service_bytes, _HUE_CA_STAGED_SERVICE, 0o644)
    await shell.put_bytes(timer_bytes, _HUE_CA_STAGED_TIMER, 0o644)
    await _checked(shell, "systemctl daemon-reload")


async def enable_hue_ca(shell: PanelShell) -> None:
    """Enable + start the TIMER (not the oneshot service — the timer activates it)."""
    await _checked(shell, f"systemctl enable --now {HUE_CA_TIMER_NAME}")


async def uninstall_hue_ca(shell: PanelShell) -> None:
    """Stop + disable + remove everything the hue-ca recovery hook owns on the panel.

    Removes both unit files, the code directory (+ staging sibling), and the
    operator's injected CA cert. PANEL_VAR_DIR itself is NOT removed — it belongs
    to the bridge.
    """
    await shell.run(f"systemctl disable --now {HUE_CA_TIMER_NAME} 2>/dev/null || true")
    await _checked(shell, f"rm -f {PANEL_HUE_CA_SERVICE_UNIT_FILE} {PANEL_HUE_CA_TIMER_UNIT_FILE}")
    await _checked(shell, f"rm -rf {PANEL_HUE_CA_DIR} {_HUE_CA_STAGING_DIR}")
    await _checked(shell, f"rm -f {PANEL_HUE_CA_CERT_FILE}")
    await _checked(shell, "systemctl daemon-reload")
