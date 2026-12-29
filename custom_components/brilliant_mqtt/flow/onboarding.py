"""Shared panel connect/confirm/provision steps for initial and Add panel."""

from __future__ import annotations

import asyncio
import json
import logging
import re
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime
from functools import wraps
from types import MappingProxyType
from typing import Any, cast

import asyncssh
from homeassistant.config_entries import ConfigEntry, ConfigSubentry
from homeassistant.const import CONF_NAME
from homeassistant.core import callback
from homeassistant.data_entry_flow import FlowResultType, UnknownFlow
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.event import async_call_later

from .. import panel_ops
from ..add_panel_status import clear_add_panel_failure, record_add_panel_failure
from ..const import (
    CONF_ALLOW_AARCH64,
    CONF_COMPONENTS,
    CONF_FEATURE_OVERRIDES,
    CONF_HOST,
    CONF_IDENTITY_FINGERPRINT,
    CONF_MANAGEMENT_ID,
    CONF_MESH_PRIORITY,
    CONF_PANEL,
    CONF_PROVISIONING_TRANSACTION_ID,
    CONF_ROOT_PASSWORD,
    CONF_SSH_HOST_KEY,
    CONF_SSH_USERNAME,
    DOMAIN,
    SUBENTRY_TYPE_PANEL,
)
from ..entry_data import FleetConfig, PanelConfig
from ..panel_inspection import PanelCompatibilityError, PanelFacts
from ..panel_provisioner import (
    PanelInstallRequest,
    PanelProvisioner,
    PanelProvisioningError,
    ProvisionedPanel,
    ProvisioningProgress,
    ProvisioningProgressStage,
)
from ..provisioning_journal import (
    PROVISIONING_ERROR_CODES,
    ProvisioningPhase,
    ProvisioningRecord,
    RetainedRollback,
    _redact_text,
)
from ..shell import HostIdentity, PanelIdentityError
from . import gateway
from .schemas import (
    FlowInputError,
    allocate_mesh_priority,
    allocate_panel_slug,
    experimental_aarch64_schema,
    normalize_experimental_aarch64_input,
    normalize_panel_connect_input,
    normalize_panel_name,
    panel_confirm_schema,
    panel_connect_form_source,
    panel_connect_schema,
    panel_discard_unactivated_schema,
    panel_finalize_retained_schema,
    panel_reattach_schema,
    panel_recover_journal_schema,
)
from .support import (
    _CORE_COMPONENTS,
    _PANEL_ONBOARDING_DOCUMENTATION_URL,
    _PROVISIONING_STAGE_ORDER,
    PROVISIONING_STARTED_CONTEXT,
    _duplicate_panel,
    _DuplicatePanel,
    _facts_placeholders,
    _fleet_storage_issue_id,
    _FlowFailure,
    _FlowSurface,
    _OnboardingAbort,
    _OnboardingResult,
    _panel_failure,
    _panel_subentries,
    _provisioned_matches_request,
    _provisioning_failure,
    _suggested_panel_name,
)

_LOGGER = logging.getLogger(__name__)
_RELEASE_OVERRIDE_LABEL = " Release override binding (only after identity refusal): "


def _release_override_notice(refusal: Mapping[str, object] | None) -> str:
    """Show the override label only with a binding to review (Refs #226)."""
    if not refusal:
        return ""
    return _RELEASE_OVERRIDE_LABEL + json.dumps(dict(refusal))


PANEL_ADD_IDLE_TIMEOUT_SECONDS = 15 * 60


def _inspection_failure(error: Exception) -> _FlowFailure:
    """Report the same safe Add panel errors before and after pilot consent."""
    if isinstance(error, asyncssh.HostKeyNotVerifiable):
        return _panel_failure("host_key_changed", stage="panel_ssh")
    if isinstance(error, asyncssh.PermissionDenied):
        return _panel_failure("panel_authentication_failed", stage="panel_ssh")
    if isinstance(error, PanelIdentityError):
        return _panel_failure(error.code, stage="panel_identity")
    if isinstance(error, PanelProvisioningError):
        return _provisioning_failure(error)
    if isinstance(error, PanelCompatibilityError):
        return _panel_failure(error.code, stage="panel_inspection")
    if isinstance(error, (OSError, asyncssh.Error)):
        return _panel_failure("cannot_connect", stage="panel_ssh")
    return _panel_failure("inspection_failed", stage="panel_inspection")


def _serialize_confirmation[Step: Callable[..., Awaitable[_OnboardingResult]]](
    step: Step,
) -> Step:
    """Let one submission own the step while other clients read its form."""

    @wraps(step)
    async def _step(
        self: _PanelOnboardingMixin, user_input: dict[str, Any] | None = None
    ) -> _OnboardingResult:
        if user_input is None or self._submitted_operation_task is not None:
            return await step(self, None)
        owner = asyncio.current_task()
        assert owner is not None
        self._submitted_operation_task = owner
        result: _OnboardingResult | None = None
        try:
            result = await step(self, user_input)
            return result
        finally:
            if self._submitted_operation_task is owner:
                self._submitted_operation_task = None
                if self._provision_task is None:
                    self._clear_submitted_operation()
                    if result is not None and result["type"] is FlowResultType.FORM:
                        self._arm_preprovision_idle_timeout()

    return cast(Step, _step)


class _PanelOnboardingMixin:
    """Shared panel connect/confirm/progress state for initial and Add panel."""

    _panel_host: str | None
    _panel_root_password: str | None
    _panel_ssh_username: str
    _panel_identity: HostIdentity | None
    _panel_facts: PanelFacts | None
    _panel_name: str | None
    _panel_slug: str | None
    _panel_priority: int | None
    _panel_failure: _FlowFailure | None
    _panel_source: dict[str, object]
    _provision_task: asyncio.Task[ProvisionedPanel] | None
    _provisioned: ProvisionedPanel | None
    _provisioner: PanelProvisioner | None
    _install_request: PanelInstallRequest | None
    _provision_fleet: FleetConfig | None
    _recovery_task: asyncio.Task[bool] | None
    _onboarding_committed: bool
    _release_override: Mapping[str, object] | None
    _identity_refusal: Mapping[str, object] | None
    _retained_finalize: RetainedRollback | None
    _retained_reattach: RetainedRollback | None
    _unactivated_discard: RetainedRollback | None
    _journal_recover: ProvisioningRecord | None
    _aarch64_opt_in_required: bool
    _allow_aarch64: bool

    def _init_panel_onboarding(self) -> None:
        self._panel_host = None
        self._panel_root_password = None
        self._panel_ssh_username = "root"
        self._panel_identity = None
        self._panel_facts = None
        self._panel_name = None
        self._panel_slug = None
        self._panel_priority = None
        self._panel_failure = None
        self._panel_source = {}
        self._provision_task = None
        self._provisioned = None
        self._provisioner = None
        self._install_request = None
        self._provision_fleet = None
        self._recovery_task = None
        self._onboarding_committed = False
        self._release_override = None
        self._identity_refusal = None
        self._retained_finalize = None
        self._retained_reattach = None
        self._unactivated_discard = None
        self._journal_recover = None
        self._aarch64_opt_in_required = False
        self._allow_aarch64 = False
        self._idle_unsub: Callable[[], None] | None = None
        self._submitted_operation_task: asyncio.Task[Any] | None = None

    def _provisioning_started(self) -> bool:
        context = cast(_FlowSurface, self).context
        return (
            CONF_PROVISIONING_TRANSACTION_ID in context
            or context.get(PROVISIONING_STARTED_CONTEXT) is True
        )

    def _mark_submitted_operation(self) -> None:
        """Own the flow before its first await so an idle abort cannot race it."""
        self._cancel_idle_timeout()
        cast(dict[str, Any], cast(_FlowSurface, self).context)[PROVISIONING_STARTED_CONTEXT] = True

    def _clear_submitted_operation(self) -> None:
        """Return a pre-provision form to idle after a submission does not start."""
        context = cast(dict[str, Any], cast(_FlowSurface, self).context)
        if CONF_PROVISIONING_TRANSACTION_ID not in context:
            context.pop(PROVISIONING_STARTED_CONTEXT, None)

    def _submitted_operation_owned(self) -> bool:
        """True only for the submitting task while HA still owns this flow."""
        if (
            self._submitted_operation_task is not asyncio.current_task()
            or not self._provisioning_started()
        ):
            return False
        flow = cast(_FlowSurface, self)
        flow_id = getattr(self, "flow_id", None)
        if not isinstance(flow_id, str) or not flow_id:
            return False
        try:
            flow.hass.config_entries.subentries.async_get(flow_id)
        except UnknownFlow:
            return False
        return True

    def _cancel_idle_timeout(self) -> None:
        unsub = self._idle_unsub
        self._idle_unsub = None
        if unsub is not None:
            unsub()

    def _arm_preprovision_idle_timeout(self) -> None:
        """Abort this Add panel flow if naming or confirm stays idle."""
        self._cancel_idle_timeout()
        if self._submitted_operation_task is not None or self._provisioning_started():
            return
        flow = cast(_FlowSurface, self)
        flow_id = getattr(self, "flow_id", None)
        if not isinstance(flow_id, str) or not flow_id:
            return
        if not any(
            item["flow_id"] == flow_id
            for item in flow.hass.config_entries.subentries.async_progress(
                include_uninitialized=True
            )
        ):
            return

        @callback
        def _expire(_now: datetime) -> None:
            self._idle_unsub = None
            if self._provisioning_started():
                return
            try:
                flow.hass.config_entries.subentries.async_abort(flow_id)
            except UnknownFlow:
                return

        self._idle_unsub = async_call_later(
            flow.hass,
            PANEL_ADD_IDLE_TIMEOUT_SECONDS,
            _expire,
        )

    def _onboarding_parent_entry(self) -> ConfigEntry[Any] | None:
        raise NotImplementedError

    def _onboarding_fleet(self) -> FleetConfig:
        raise NotImplementedError

    def _onboarding_state_abort(
        self,
        *,
        before_create: bool,
    ) -> _OnboardingAbort | None:
        raise NotImplementedError

    def _finish_panel_onboarding(
        self,
        provisioned: ProvisionedPanel,
    ) -> _OnboardingResult:
        raise NotImplementedError

    def _finish_panel_reattach(self, panel: ConfigSubentry) -> _OnboardingResult:
        raise NotImplementedError

    def _abort_onboarding(self, abort: _OnboardingAbort) -> _OnboardingResult:
        flow = cast(_FlowSurface, self)
        record_add_panel_failure(flow.hass, abort.reason)
        cast(dict[str, Any], flow.context).pop(
            CONF_PROVISIONING_TRANSACTION_ID,
            None,
        )
        return flow.async_abort(
            reason=abort.reason,
            description_placeholders=abort.description_placeholders,
        )

    async def _async_run_recovery(self, provisioner: PanelProvisioner) -> bool:
        """Convert background recovery errors to one redacted completion state."""
        try:
            await provisioner.async_recover()
        except asyncio.CancelledError:
            raise
        except Exception:
            _LOGGER.error("Panel onboarding recovery failed; manual recovery may be required")
            return False
        return True

    def _ensure_recovery_task(self) -> asyncio.Task[bool] | None:
        if self._recovery_task is not None:
            return self._recovery_task
        provisioner = self._provisioner
        if provisioner is None:
            return None
        flow = cast(_FlowSurface, self)
        self._recovery_task = flow.hass.async_create_task(
            self._async_run_recovery(provisioner),
            "brilliant-mqtt-panel-recovery",
        )
        return self._recovery_task

    async def _async_wait_for_recovery(self) -> bool:
        """Drain one shared recovery task and preserve caller cancellation."""
        task = self._ensure_recovery_task()
        if task is None:
            return False
        cancellation: asyncio.CancelledError | None = None
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError as error:
                if cancellation is None:
                    cancellation = error
        if cancellation is not None:
            try:
                task.result()
            except BaseException:
                pass
            raise cancellation
        return task.result()

    async def _async_compensate_onboarding_abort(
        self,
        abort: _OnboardingAbort,
    ) -> _OnboardingResult:
        """Rollback an installed-but-uncommitted panel before aborting its flow."""
        flow = cast(_FlowSurface, self)
        record_add_panel_failure(flow.hass, abort.reason)
        cast(dict[str, Any], flow.context).pop(
            CONF_PROVISIONING_TRANSACTION_ID,
            None,
        )
        if await self._async_wait_for_recovery():
            return flow.async_abort(
                reason=abort.reason,
                description_placeholders=abort.description_placeholders,
            )
        return flow.async_abort(
            reason="recovery_failed",
            description_placeholders={
                "documentation_slug": "panel-recovery-failed",
                "stage": "recovery",
            },
        )

    def _remove_panel_onboarding(self) -> None:
        """Schedule settlement when HA removes a marked flow before commit."""
        self._cancel_idle_timeout()
        context = cast(dict[str, Any], cast(_FlowSurface, self).context)
        task = self._provision_task
        if (
            context.pop(PROVISIONING_STARTED_CONTEXT, None) is True
            and CONF_PROVISIONING_TRANSACTION_ID not in context
            and task is not None
            and not task.done()
        ):
            task.cancel()
        if (
            self._retained_finalize is not None
            or self._journal_recover is not None
            or self._unactivated_discard is not None
            or self._retained_reattach is not None
        ):
            self._retained_finalize = None
            self._retained_reattach = None
            self._unactivated_discard = None
            self._journal_recover = None
            self._panel_root_password = None
        if (
            context.pop(CONF_PROVISIONING_TRANSACTION_ID, None) is not None
            and not self._onboarding_committed
        ):
            self._ensure_recovery_task()

    async def _async_accept_panel_connection(
        self,
        user_input: Mapping[str, object],
    ) -> tuple[dict[str, str], _FlowFailure | None, _DuplicatePanel | None]:
        self._panel_source = panel_connect_form_source(user_input)
        try:
            normalized = normalize_panel_connect_input(user_input)
        except FlowInputError as error:
            return dict(error.errors), None, None

        host = normalized[CONF_HOST]
        root_password = normalized[CONF_ROOT_PASSWORD]
        self._panel_host = host
        self._panel_root_password = root_password
        self._panel_ssh_username = normalized[CONF_SSH_USERNAME]
        self._retained_finalize = None
        self._retained_reattach = None
        self._unactivated_discard = None
        self._journal_recover = None
        self._panel_facts = None
        self._aarch64_opt_in_required = False
        self._allow_aarch64 = False
        try:
            identity = await gateway.async_fetch_host_identity(host)
            hass = cast(_FlowSurface, self).hass
            # #214: an interrupted ownerless onboarding journal for this exact pinned
            # identity is settled by compensating rollback before anything else.
            journal_record = await gateway.async_ownerless_journal_candidate(hass, host, identity)
            unactivated = (
                None
                if journal_record is not None
                else await gateway.async_ownerless_unactivated_candidate(hass, host, identity)
            )
            reattach = await gateway.async_ownerless_reattach_candidate(
                hass, self._onboarding_parent_entry(), host, identity
            )
            retained = (
                None
                if journal_record is not None or unactivated is not None or reattach is not None
                else await gateway.async_ownerless_recovery_candidate(hass, host, identity)
            )
            duplicate = _duplicate_panel(
                self._onboarding_parent_entry(),
                identity.fingerprint,
            )
            if duplicate is not None:
                return {}, None, duplicate
            # Preserve pinned recovery authority across the architecture opt-in step.
            self._retained_finalize = retained
            self._retained_reattach = reattach
            self._unactivated_discard = unactivated
            self._journal_recover = journal_record
            facts = await gateway._async_inspect_candidate(
                cast(_FlowSurface, self).hass,
                host,
                root_password,
                identity,
            )
        except asyncio.CancelledError:
            self._panel_root_password = None
            raise
        except Exception as error:
            if (
                isinstance(error, PanelCompatibilityError)
                and error.code == "unsupported_architecture"
                and error.architecture == "aarch64"
            ):
                self._panel_identity = identity
                self._aarch64_opt_in_required = True
                return {}, None, None
            self._panel_root_password = None
            return {}, _inspection_failure(error), None

        self._panel_identity = identity
        self._panel_facts = facts
        self._panel_failure = None
        return {}, None, None

    async def async_step_panel_connect(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> _OnboardingResult:
        flow = cast(_FlowSurface, self)
        errors: dict[str, str] = {}
        failure = self._panel_failure
        if user_input is not None:
            errors, failure, duplicate = await self._async_accept_panel_connection(user_input)
            if duplicate is not None:
                return flow.async_abort(
                    reason="already_configured",
                    description_placeholders={
                        "subentry_id": duplicate.subentry_id,
                        "panel_name": duplicate.title,
                    },
                )
            if not errors and failure is None:
                if self._aarch64_opt_in_required:
                    return await self.async_step_experimental_aarch64()
                if self._journal_recover is not None:
                    return await self.async_step_panel_recover_journal()
                if self._unactivated_discard is not None:
                    return await self.async_step_panel_discard_unactivated()
                if self._retained_reattach is not None:
                    return await self.async_step_panel_reattach()
                if self._retained_finalize is not None:
                    return await self.async_step_panel_finalize_retained()
                return await self.async_step_panel_confirm()
            self._panel_failure = failure

        self._arm_preprovision_idle_timeout()
        return flow.async_show_form(
            step_id="panel_connect",
            data_schema=panel_connect_schema(self._panel_source),
            errors=errors or ({"base": failure.code} if failure is not None else {}),
            description_placeholders=(
                failure.placeholders()
                if failure is not None
                else {"documentation_url": _PANEL_ONBOARDING_DOCUMENTATION_URL}
            ),
        )

    @_serialize_confirmation
    async def async_step_experimental_aarch64(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> _OnboardingResult:
        """Admit an aarch64/i350 panel only after an explicit, default-off opt-in."""
        flow = cast(_FlowSurface, self)
        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                normalize_experimental_aarch64_input(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                host = self._panel_host
                root_password = self._panel_root_password
                identity = self._panel_identity
                if host is None or root_password is None or identity is None:
                    return flow.async_abort(reason="cannot_connect")
                try:
                    facts = await gateway._async_inspect_candidate(
                        flow.hass,
                        host,
                        root_password,
                        identity,
                        allow_aarch64=True,
                    )
                except asyncio.CancelledError:
                    self._panel_root_password = None
                    raise
                except Exception as error:
                    self._panel_root_password = None
                    self._panel_identity = None
                    self._aarch64_opt_in_required = False
                    self._panel_failure = _inspection_failure(error)
                    return await self.async_step_panel_connect()
                self._allow_aarch64 = True
                self._aarch64_opt_in_required = False
                self._panel_facts = facts
                self._panel_failure = None
                if self._journal_recover is not None:
                    return await self.async_step_panel_recover_journal()
                if self._unactivated_discard is not None:
                    return await self.async_step_panel_discard_unactivated()
                if self._retained_reattach is not None:
                    return await self.async_step_panel_reattach()
                if self._retained_finalize is not None:
                    return await self.async_step_panel_finalize_retained()
                return await self.async_step_panel_confirm()

        self._arm_preprovision_idle_timeout()
        return flow.async_show_form(
            step_id="experimental_aarch64",
            data_schema=experimental_aarch64_schema(),
            errors=errors,
            description_placeholders={"documentation_url": _PANEL_ONBOARDING_DOCUMENTATION_URL},
        )

    @_serialize_confirmation
    async def async_step_panel_discard_unactivated(
        self, user_input: dict[str, Any] | None = None
    ) -> _OnboardingResult:
        """Drop a proven unactivated baseline with no remaining execution journal."""
        flow = cast(_FlowSurface, self)
        retained = self._unactivated_discard
        identity, host, password = self._panel_identity, self._panel_host, self._panel_root_password
        if retained is None or identity is None or host is None or password is None:
            return flow.async_abort(reason="invalid_flow_state")
        errors: dict[str, str] = {}
        if user_input is not None:
            if user_input.get("confirm_discard") is not True:
                errors["base"] = "confirmation_required"
            else:
                self._mark_submitted_operation()
                if not self._submitted_operation_owned():
                    return flow.async_abort(reason="invalid_flow_state")
                try:
                    if self._onboarding_parent_entry() is None:
                        return flow.async_abort(reason="invalid_parent")
                    provisioner = gateway._get_panel_provisioner(
                        flow.hass, expected_identity=identity
                    )
                    if not self._submitted_operation_owned():
                        return flow.async_abort(reason="invalid_flow_state")
                    await provisioner.async_discard_unactivated_ownerless_baseline(
                        retained, host, password, identity
                    )
                except asyncio.CancelledError:
                    self._unactivated_discard = None
                    self._panel_root_password = None
                    raise
                except PanelProvisioningError as error:
                    self._unactivated_discard = None
                    self._panel_root_password = None
                    self._panel_failure = _provisioning_failure(error)
                    return await self.async_step_panel_connect()
                except Exception as error:
                    self._unactivated_discard = None
                    secrets = (
                        password,
                        host,
                        identity.public_key,
                        identity.fingerprint,
                        retained.record.panel_request.root_password,
                        retained.record.panel_request.host,
                        retained.record.panel_request.public_key,
                        retained.record.panel_request.fingerprint,
                    )
                    reason = _redact_text(
                        f"{type(error).__name__}: {error}",
                        tuple(item for item in secrets if item),
                    )
                    reason = " ".join(
                        "".join(char if char.isprintable() else " " for char in reason).split()
                    )[:180]
                    redacted = RuntimeError(reason or type(error).__name__)
                    redacted.__traceback__ = error.__traceback__
                    _LOGGER.warning(
                        "Unactivated baseline discard failed unexpectedly: %s",
                        redacted,
                        exc_info=(type(redacted), redacted, redacted.__traceback__),
                    )
                    self._panel_root_password = None
                    self._panel_failure = _panel_failure(
                        "unactivated_baseline_not_proven",
                        stage="recovery",
                        storage_reason=reason or type(error).__name__,
                    )
                    return await self.async_step_panel_connect()
                if not self._submitted_operation_owned():
                    return flow.async_abort(reason="invalid_flow_state")
                self._unactivated_discard = None
                return await self.async_step_panel_confirm()
        self._arm_preprovision_idle_timeout()
        return flow.async_show_form(
            step_id="panel_discard_unactivated",
            data_schema=panel_discard_unactivated_schema(),
            errors=errors,
            description_placeholders={
                "transaction": str(retained.record.transaction_id),
                "panel": retained.record.panel_request.slug,
                "host": retained.record.panel_request.host,
                "fingerprint": retained.record.panel_request.fingerprint,
            },
        )

    @_serialize_confirmation
    async def async_step_panel_recover_journal(
        self, user_input: dict[str, Any] | None = None
    ) -> _OnboardingResult:
        """Roll back one interrupted ownerless onboarding with fresh pinned authority."""
        flow = cast(_FlowSurface, self)
        record = self._journal_recover
        identity, host, password = self._panel_identity, self._panel_host, self._panel_root_password
        if record is None or identity is None or host is None or password is None:
            return flow.async_abort(reason="invalid_flow_state")
        errors: dict[str, str] = {}
        if user_input is not None:
            if user_input.get("confirm_recover") is not True:
                errors["base"] = "confirmation_required"
            else:
                self._mark_submitted_operation()
                if not self._submitted_operation_owned():
                    return flow.async_abort(reason="invalid_flow_state")
                try:
                    if self._onboarding_parent_entry() is None:
                        return flow.async_abort(reason="invalid_parent")
                    provisioner = gateway._get_panel_provisioner(
                        flow.hass, expected_identity=identity
                    )
                    if not self._submitted_operation_owned():
                        return flow.async_abort(reason="invalid_flow_state")
                    await provisioner.async_recover_ownerless_journal(
                        record, host, password, identity
                    )
                    if not self._submitted_operation_owned():
                        return flow.async_abort(reason="invalid_flow_state")
                    # Staged cleanup removes only the inactive candidate. Its
                    # armed capture still needs separate proof and consent.
                    staged = record.phase is ProvisioningPhase.STAGED
                    select = (
                        gateway.async_ownerless_unactivated_candidate
                        if staged
                        else gateway.async_ownerless_recovery_candidate
                    )
                    retained = await select(flow.hass, host, identity)
                    if retained is None or not retained.matches_onboarding(record):
                        raise PanelProvisioningError("ownerless_recovery_unavailable")
                except asyncio.CancelledError:
                    self._journal_recover = None
                    self._panel_root_password = None
                    raise
                except PanelProvisioningError as error:
                    self._journal_recover = None
                    self._panel_root_password = None
                    self._panel_failure = _provisioning_failure(error)
                    return await self.async_step_panel_connect()
                except Exception:
                    self._journal_recover = None
                    self._panel_root_password = None
                    self._panel_failure = _panel_failure("recovery_failed", stage="recovery")
                    return await self.async_step_panel_connect()
                if not self._submitted_operation_owned():
                    return flow.async_abort(reason="invalid_flow_state")
                self._journal_recover = None
                if staged:
                    self._unactivated_discard = retained
                    return await self.async_step_panel_discard_unactivated()
                self._retained_finalize = retained
                return await self.async_step_panel_finalize_retained()
        self._arm_preprovision_idle_timeout()
        return flow.async_show_form(
            step_id="panel_recover_journal",
            data_schema=panel_recover_journal_schema(),
            errors=errors,
            description_placeholders={
                "transaction": str(record.transaction_id),
                "panel": record.panel_request.slug,
                "phase": record.phase.value,
                "last_error": (
                    "none"
                    if record.last_error is None
                    else record.last_error.code
                    if record.last_error.code in PROVISIONING_ERROR_CODES
                    else "unknown"
                ),
                "fingerprint": identity.fingerprint,
                "host": host,
            },
        )

    @_serialize_confirmation
    async def async_step_panel_finalize_retained(
        self, user_input: dict[str, Any] | None = None
    ) -> _OnboardingResult:
        flow = cast(_FlowSurface, self)
        retained = self._retained_finalize
        identity, host, password = self._panel_identity, self._panel_host, self._panel_root_password
        if retained is None or identity is None or host is None or password is None:
            return flow.async_abort(reason="invalid_flow_state")
        errors: dict[str, str] = {}
        if user_input is not None:
            if user_input.get("confirm_finalize") is not True:
                errors["base"] = "confirmation_required"
            else:
                self._mark_submitted_operation()
                if not self._submitted_operation_owned():
                    return flow.async_abort(reason="invalid_flow_state")
                try:
                    if self._onboarding_parent_entry() is None:
                        return flow.async_abort(reason="invalid_parent")
                    provisioner = gateway._get_panel_provisioner(
                        flow.hass, expected_identity=identity
                    )
                    if not self._submitted_operation_owned():
                        return flow.async_abort(reason="invalid_flow_state")
                    await provisioner.async_finalize_ownerless_restored(
                        retained, host, password, identity
                    )
                except asyncio.CancelledError:
                    self._retained_finalize = None
                    self._panel_root_password = None
                    raise
                except PanelProvisioningError as error:
                    self._retained_finalize = None
                    self._panel_root_password = None
                    self._panel_failure = _provisioning_failure(error)
                    return await self.async_step_panel_connect()
                except Exception:
                    self._retained_finalize = None
                    self._panel_root_password = None
                    self._panel_failure = _panel_failure(
                        "ownerless_finalize_reauthentication_required", stage="recovery"
                    )
                    return await self.async_step_panel_connect()
                if not self._submitted_operation_owned():
                    return flow.async_abort(reason="invalid_flow_state")
                self._retained_finalize = None
                return await self.async_step_panel_confirm()
        self._arm_preprovision_idle_timeout()
        return flow.async_show_form(
            step_id="panel_finalize_retained",
            data_schema=panel_finalize_retained_schema(),
            errors=errors,
            description_placeholders={
                "transaction": str(retained.record.transaction_id),
                "fingerprint": identity.fingerprint,
                "host": host,
            },
        )

    @_serialize_confirmation
    async def async_step_panel_reattach(
        self, user_input: dict[str, Any] | None = None
    ) -> _OnboardingResult:
        """Give the running install of a removed panel its owner back (#226)."""
        flow = cast(_FlowSurface, self)
        retained = self._retained_reattach
        identity, host, password = self._panel_identity, self._panel_host, self._panel_root_password
        if retained is None or identity is None or host is None or password is None:
            return flow.async_abort(reason="invalid_flow_state")
        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                self._panel_name = normalize_panel_name(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                if user_input.get("confirm_reattach") is not True:
                    errors["base"] = "confirmation_required"
            if not errors:
                self._mark_submitted_operation()
                try:
                    panel = await self._async_reattached_panel(retained, host, password, identity)
                except asyncio.CancelledError:
                    self._retained_reattach = None
                    self._panel_root_password = None
                    raise
                except Exception as error:
                    self._retained_reattach = None
                    self._panel_root_password = None
                    self._panel_failure = _inspection_failure(error)
                    return await self.async_step_panel_connect()
                if not self._submitted_operation_owned():
                    return flow.async_abort(reason="invalid_flow_state")
                clear_add_panel_failure(flow.hass)
                return self._finish_panel_reattach(panel)
        self._arm_preprovision_idle_timeout()
        return flow.async_show_form(
            step_id="panel_reattach",
            data_schema=panel_reattach_schema(
                self._panel_name or retained.record.panel_request.slug.replace("-", " ").title()
            ),
            errors=errors,
            description_placeholders={
                "transaction": str(retained.record.transaction_id),
                "panel": retained.record.panel_request.slug,
                "fingerprint": identity.fingerprint,
                "host": host,
            },
        )

    async def _async_reattached_panel(
        self, retained: RetainedRollback, host: str, password: str, identity: HostIdentity
    ) -> ConfigSubentry:
        """Prove that the panel still runs the retained install, and describe it."""
        hass = cast(_FlowSurface, self).hass
        request = retained.record.panel_request
        env = await gateway.async_read_installed_env(hass, host, password, identity)
        parent = self._onboarding_parent_entry()
        # No await after this one: the checks below must match what is created.
        current = await gateway.async_ownerless_reattach_candidate(hass, parent, host, identity)
        if (
            parent is None
            or parent is not self._onboarding_parent_entry()
            or current != retained
            or env.get(panel_ops.ENV_DEPLOYMENT_ID) != retained.record.transaction_id.hex
            or env.get(panel_ops.ENV_PANEL) != request.slug
            or _duplicate_panel(parent, identity.fingerprint) is not None
        ):
            raise PanelProvisioningError("ownerless_recovery_unavailable")
        others = _panel_subentries(parent)
        if any(panel.data.get(CONF_PANEL) == request.slug for panel in others):
            raise PanelProvisioningError("ownerless_recovery_unavailable")
        used = {panel.data.get(CONF_MESH_PRIORITY) for panel in others}
        # Like the agent itself, take a missing priority as 0: never publish the mesh.
        installed = env.get(panel_ops.ENV_MESH_PRIORITY, "0")
        priority = int(installed) if re.fullmatch("[0-9]{1,2}", installed) else None
        if priority is None or (priority > 0 and priority in used):
            priority = allocate_mesh_priority(item for item in used if type(item) is int)
        data = {
            CONF_IDENTITY_FINGERPRINT: identity.fingerprint,
            CONF_SSH_HOST_KEY: identity.public_key,
            CONF_HOST: host,
            CONF_SSH_USERNAME: self._panel_ssh_username,
            CONF_ROOT_PASSWORD: password,
            CONF_NAME: self._panel_name,
            CONF_PANEL: request.slug,
            CONF_MANAGEMENT_ID: identity.fingerprint,
            CONF_COMPONENTS: {
                component: component in request.selected_components
                for component in _CORE_COMPONENTS
            },
            CONF_FEATURE_OVERRIDES: {},
            CONF_MESH_PRIORITY: priority,
            **({CONF_ALLOW_AARCH64: True} if self._allow_aarch64 else {}),
        }
        panel = ConfigSubentry(
            data=MappingProxyType(data),
            subentry_type=SUBENTRY_TYPE_PANEL,
            title=str(self._panel_name),
            unique_id=identity.fingerprint,
        )
        PanelConfig.from_subentry(panel)
        return panel

    @_serialize_confirmation
    async def async_step_panel_confirm(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> _OnboardingResult:
        flow = cast(_FlowSurface, self)
        if self._panel_failure is not None and self._panel_failure.code == "release_unchanged":
            return flow.async_abort(reason="release_unchanged")
        identity = self._panel_identity
        facts = self._panel_facts
        if identity is None or facts is None:
            return flow.async_abort(reason="invalid_flow_state")

        errors: dict[str, str] = {}
        if user_input is not None:
            if abort := self._onboarding_state_abort(before_create=False):
                return self._abort_onboarding(abort)
            try:
                name = normalize_panel_name(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                self._panel_name = name
                parent = self._onboarding_parent_entry()
                if parent is None:
                    return flow.async_abort(reason="invalid_parent")
                self._mark_submitted_operation()
                if not self._submitted_operation_owned():
                    return flow.async_abort(reason="invalid_flow_state")
                try:
                    await gateway._async_wait_config_entry_persisted(flow.hass, parent)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    self._panel_failure = _panel_failure(
                        "config_entry_storage_unavailable",
                        stage="storage",
                    )
                else:
                    if not self._submitted_operation_owned():
                        return flow.async_abort(reason="invalid_flow_state")
                    ir.async_delete_issue(
                        flow.hass,
                        DOMAIN,
                        _fleet_storage_issue_id(parent.entry_id),
                    )
                    if abort := self._onboarding_state_abort(before_create=False):
                        return self._abort_onboarding(abort)
                    try:
                        fleet = self._onboarding_fleet()
                        subentries = _panel_subentries(parent)
                        slug = allocate_panel_slug(
                            name,
                            (
                                str(subentry.data[CONF_PANEL])
                                for subentry in subentries
                                if isinstance(subentry.data.get(CONF_PANEL), str)
                            ),
                        )
                        priority = allocate_mesh_priority(
                            (
                                int(subentry.data[CONF_MESH_PRIORITY])
                                for subentry in subentries
                                if type(subentry.data.get(CONF_MESH_PRIORITY)) is int
                            ),
                        )
                    except FlowInputError as error:
                        errors = dict(error.errors)
                    else:
                        assert self._panel_host is not None
                        assert self._panel_root_password is not None
                        self._panel_slug = slug
                        self._panel_priority = priority
                        self._provision_fleet = fleet
                        self._recovery_task = None
                        self._install_request = PanelInstallRequest(
                            host=self._panel_host,
                            ssh_username=self._panel_ssh_username,
                            root_password=self._panel_root_password,
                            display_name=name,
                            slug=slug,
                            mesh_priority=priority,
                            selected_components=_CORE_COMPONENTS,
                            feature_overrides=MappingProxyType({}),
                            allow_aarch64=self._allow_aarch64,
                        )
                        self._provisioner = gateway._get_panel_provisioner(
                            flow.hass,
                            expected_identity=identity,
                        )
                        self._provisioned = None
                        self._panel_failure = None
                        override = user_input.get("release_override")
                        self._release_override = (
                            dict(override) if isinstance(override, dict) else None
                        )
                        if not self._submitted_operation_owned():
                            return flow.async_abort(reason="invalid_flow_state")
                        self._cancel_idle_timeout()
                        cast(dict[str, Any], flow.context)[PROVISIONING_STARTED_CONTEXT] = True
                        self._provision_task = flow.hass.async_create_task(
                            self._async_provision(),
                            "brilliant-mqtt-panel-provision",
                        )
                        return await self.async_step_panel_provision()

        failure = self._panel_failure
        suggested_name = self._panel_name or _suggested_panel_name(facts)
        self._arm_preprovision_idle_timeout()
        return flow.async_show_form(
            step_id="panel_confirm",
            data_schema=panel_confirm_schema(
                suggested_name, allow_override=self._identity_refusal is not None
            ),
            errors=errors or ({"base": failure.code} if failure is not None else {}),
            description_placeholders={
                **_facts_placeholders(facts),
                "release_override_notice": _release_override_notice(self._identity_refusal),
                **(
                    failure.placeholders()
                    if failure is not None
                    else {"documentation_url": _PANEL_ONBOARDING_DOCUMENTATION_URL}
                ),
            },
        )

    async def _async_report_provisioning_progress(
        self,
        update: ProvisioningProgress,
    ) -> None:
        if not isinstance(update, ProvisioningProgress):
            raise ValueError("invalid_provisioning_progress")
        if update.stage is ProvisioningProgressStage.STAGING:
            if update.transaction_id is None:
                raise ValueError("invalid_provisioning_progress")
            await gateway._async_verify_staged_progress(
                cast(_FlowSurface, self).hass,
                update,
            )
            context = cast(dict[str, Any], cast(_FlowSurface, self).context)
            transaction = str(update.transaction_id)
            existing = context.get(CONF_PROVISIONING_TRANSACTION_ID)
            if existing not in {None, transaction}:
                raise ValueError("invalid_provisioning_progress")
            context[CONF_PROVISIONING_TRANSACTION_ID] = transaction
        index = _PROVISIONING_STAGE_ORDER.index(update.stage)
        cast(_FlowSurface, self).async_update_progress(
            index / max(1, len(_PROVISIONING_STAGE_ORDER) - 1)
        )

    async def _async_provision(self) -> ProvisionedPanel:
        provisioner = self._provisioner
        request = self._install_request
        identity = self._panel_identity
        fleet = self._provision_fleet
        if provisioner is None or request is None or identity is None or fleet is None:
            raise PanelProvisioningError("invalid_provisioning_dependency")
        provisioned = await provisioner.async_install(
            request,
            fleet,
            self._async_report_provisioning_progress,
            **({"release_override": self._release_override} if self._release_override else {}),
        )
        context = cast(dict[str, Any], cast(_FlowSurface, self).context)
        context[CONF_PROVISIONING_TRANSACTION_ID] = str(provisioned.transaction_id)
        try:
            if not _provisioned_matches_request(provisioned, request, identity):
                raise PanelProvisioningError("invalid_provisioning_dependency")
            await provisioner.async_mark_pending_config_commit(provisioned.transaction_id)
        except asyncio.CancelledError:
            context.pop(CONF_PROVISIONING_TRANSACTION_ID, None)
            await self._async_wait_for_recovery()
            raise
        except Exception:
            context.pop(CONF_PROVISIONING_TRANSACTION_ID, None)
            if not await self._async_wait_for_recovery():
                raise PanelProvisioningError("recovery_failed") from None
            raise
        return provisioned

    async def async_step_panel_provision(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> _OnboardingResult:
        del user_input
        flow = cast(_FlowSurface, self)
        task = self._provision_task
        if task is None:
            return flow.async_abort(reason="invalid_flow_state")
        if not task.done():
            return flow.async_show_progress(
                step_id="panel_provision",
                progress_action="panel_provision",
                progress_task=task,
            )

        next_step = "panel_confirm"
        try:
            self._provisioned = task.result()
        except asyncio.CancelledError:
            raise
        except PanelProvisioningError as error:
            record_add_panel_failure(flow.hass, error.code, error.service_state, error.probe_detail)
            if error.code in {"journal_failed", "baseline_retained_finalize_first"}:
                # Reconnecting re-runs retained/journal lookup before another capture.
                next_step = "panel_connect"
            self._release_override = None
            self._identity_refusal = error.release_override
            self._panel_failure = _provisioning_failure(error)
            context = cast(dict[str, Any], flow.context)
            context.pop(CONF_PROVISIONING_TRANSACTION_ID, None)
            context.pop(PROVISIONING_STARTED_CONTEXT, None)
        except Exception:
            record_add_panel_failure(flow.hass, "provisioning_failed")
            self._panel_failure = _panel_failure(
                "provisioning_failed",
                stage="provisioning",
            )
            context = cast(dict[str, Any], flow.context)
            context.pop(CONF_PROVISIONING_TRANSACTION_ID, None)
            context.pop(PROVISIONING_STARTED_CONTEXT, None)
        finally:
            self._provision_task = None

        if self._provisioned is None:
            return flow.async_show_progress_done(next_step_id=next_step)
        return flow.async_show_progress_done(next_step_id="panel_create")

    async def async_step_panel_create(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> _OnboardingResult:
        del user_input
        if self._provisioned is None:
            return cast(_FlowSurface, self).async_abort(reason="invalid_flow_state")
        if abort := self._onboarding_state_abort(before_create=True):
            return await self._async_compensate_onboarding_abort(abort)
        result = self._finish_panel_onboarding(self._provisioned)
        if result["type"] is FlowResultType.CREATE_ENTRY:
            self._onboarding_committed = True
            clear_add_panel_failure(cast(_FlowSurface, self).hass)
        return result
