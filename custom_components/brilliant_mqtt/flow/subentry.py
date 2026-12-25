"""Add panel and day-two panel actions as a fleet subentry flow."""

from __future__ import annotations

import asyncio
import logging
from typing import Any, cast

import asyncssh
import voluptuous as vol
from homeassistant.config_entries import (
    ConfigEntry,
    ConfigEntryState,
    ConfigSubentry,
    ConfigSubentryFlow,
    SubentryFlowResult,
    UnknownEntry,
    UnknownSubEntry,
)
from homeassistant.const import CONF_NAME
from homeassistant.core import callback

from .. import _fleet_lock
from ..components import REGISTRY, optional
from ..const import (
    COMPONENT_BUS_WATCHDOG,
    COMPONENT_HUE_CA,
    COMPONENT_VOICE,
    COMPONENT_WIFI_WATCHDOG,
    CONF_FEATURE_OVERRIDES,
    CONF_HOST,
    CONF_HOT_POLL_SECONDS,
    CONF_MESH_PRIORITY,
    CONF_PANEL,
    CONF_RESYNC_SECONDS,
    CONF_ROOT_PASSWORD,
    CONF_SCENE_PANEL,
    CONF_VOICE_HA_HOST,
    CONF_VOICE_WAKE_WORD,
    DEFAULT_VOICE_WAKE_WORD,
    SUBENTRY_TYPE_PANEL,
)
from ..entry_data import (
    EntryDataError,
    FleetConfig,
    FleetPanelStore,
    PanelConfig,
    effective_hue_ca_cert,
)
from ..manager import ComponentSelectionChanged, _HostKeyChanged
from ..migration_coordinator import migration_blocks_entry_writes
from ..panel_inspection import PanelCompatibilityError, PanelFacts
from ..panel_ops import ReleaseCodeChangeRefused
from ..panel_provisioner import PanelProvisioningError, ProvisionedPanel
from ..shell import HostIdentity, PanelIdentityError
from . import gateway
from .onboarding import _PanelOnboardingMixin
from .schemas import (
    FlowInputError,
    normalize_panel_address_input,
    normalize_panel_feature_overrides_input,
    normalize_panel_rebind_input,
    normalize_panel_rename_input,
    normalize_panel_ssh_credentials_input,
    panel_address_schema,
    panel_connect_form_source,
    panel_feature_overrides_schema,
    panel_rebind_schema,
    panel_rename_schema,
    panel_ssh_credentials_schema,
)
from .support import (
    _duplicate_panel,
    _facts_placeholders,
    _FlowFailure,
    _is_exact_fleet_parent,
    _OnboardingAbort,
    _panel_failure,
    _panel_subentries,
)

_LOGGER = logging.getLogger(__name__)

# Only local recipes with reviewed, explicit disclosure. Never automatically
# make a new registry entry (or the legacy voice download) actionable here.
_LOCAL_COMPONENTS = {
    COMPONENT_WIFI_WATCHDOG: (
        "Recovers lost Wi-Fi by reconnecting, restarting networking and, as a last "
        "resort, rebooting the panel. Removal deletes the watchdog logs and state."
    ),
    COMPONENT_BUS_WATCHDOG: (
        "Can reboot the panel after a prolonged message bus outage. "
        "Removal deletes the watchdog logs and state."
    ),
    COMPONENT_HUE_CA: (
        "A timer adds your configured public diyHue CA to the panel's Hue trust bundle "
        "after firmware updates. Removal deletes the timer, helper and its copy of the "
        "certificate. It does not revoke trust already added to the bundle."
    ),
}


class PanelSubentryFlow(ConfigSubentryFlow, _PanelOnboardingMixin):
    """Add one panel while inheriting the exact parent fleet configuration."""

    def __init__(self) -> None:
        self._init_panel_onboarding()
        self._reconfigure_expected: PanelConfig | None = None
        self._component_id: str | None = None
        self._component_ca: str | None = None
        self._component_task: asyncio.Task[str] | None = None
        self._reconfigure_host: str | None = None
        self._rebind_identity: HostIdentity | None = None
        self._rebind_facts: PanelFacts | None = None
        self._rebind_password: str | None = None

    @callback
    def async_remove(self) -> None:
        """Settle an uncommitted panel when Home Assistant removes this flow."""
        self._remove_panel_onboarding()
        super().async_remove()

    def _onboarding_parent_entry(self) -> ConfigEntry[Any] | None:
        try:
            entry = self._get_entry()
        except UnknownEntry:
            return None
        return entry if _is_exact_fleet_parent(entry) else None

    def _onboarding_fleet(self) -> FleetConfig:
        entry = self._onboarding_parent_entry()
        if entry is None:
            raise PanelProvisioningError("invalid_provisioning_dependency")
        return FleetConfig.from_entry(entry)

    def _onboarding_state_abort(
        self,
        *,
        before_create: bool,
    ) -> _OnboardingAbort | None:
        entry = self._onboarding_parent_entry()
        if entry is None:
            return _OnboardingAbort(reason="invalid_parent")
        try:
            current_fleet = FleetConfig.from_entry(entry)
        except EntryDataError:
            return _OnboardingAbort(reason="invalid_parent")

        if before_create:
            if self._provision_fleet is None:
                return _OnboardingAbort(reason="invalid_flow_state")
            if current_fleet != self._provision_fleet:
                return _OnboardingAbort(reason="parent_changed")

        identity = self._panel_identity
        if identity is not None and (duplicate := _duplicate_panel(entry, identity.fingerprint)):
            return _OnboardingAbort(
                reason="already_configured",
                description_placeholders={
                    "subentry_id": duplicate.subentry_id,
                    "panel_name": duplicate.title,
                },
            )

        if not before_create:
            return None
        request = self._install_request
        if request is None:
            return _OnboardingAbort(reason="invalid_flow_state")
        for subentry in _panel_subentries(entry):
            if subentry.data.get(CONF_PANEL) == request.slug:
                return _OnboardingAbort(
                    reason="panel_slug_conflict",
                    description_placeholders={
                        "panel": request.slug,
                        "subentry_id": subentry.subentry_id,
                    },
                )
            if subentry.data.get(CONF_MESH_PRIORITY) == request.mesh_priority:
                return _OnboardingAbort(
                    reason="mesh_priority_conflict",
                    description_placeholders={
                        "mesh_priority": str(request.mesh_priority),
                        "subentry_id": subentry.subentry_id,
                    },
                )
        return None

    def _finish_panel_onboarding(
        self,
        provisioned: ProvisionedPanel,
    ) -> SubentryFlowResult:
        return self.async_create_entry(
            title=str(provisioned.panel_data[CONF_NAME]),
            data=provisioned.panel_data.as_dict(),
            unique_id=provisioned.identity.fingerprint,
        )

    def _finish_panel_reattach(self, panel: ConfigSubentry) -> SubentryFlowResult:
        """Add the panel here, because the fleet may need its ID as the scene owner.

        A fleet doesn't load if its scene owner is missing. A new install hands that
        over through its journal, but this one has none.
        """
        entry = self._get_entry()
        entries = self.hass.config_entries
        entries.async_add_subentry(entry, panel)
        if entry.data[CONF_SCENE_PANEL] not in entry.subentries:
            entries.async_update_entry(
                entry, data={**entry.data, CONF_SCENE_PANEL: panel.subentry_id}
            )
        if entry.state is not ConfigEntryState.NOT_LOADED:
            # Only a full setup creates the panel's entities.
            entries.async_schedule_reload(entry.entry_id)
        return self.async_abort(
            reason="panel_reattached", description_placeholders={"panel_name": panel.title}
        )

    async def async_step_user(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> SubentryFlowResult:
        """Collect only panel address/password for an exact fleet parent."""
        if migration_blocks_entry_writes(self.hass):
            return self.async_abort(reason="migration_in_progress")
        if self._onboarding_parent_entry() is None:
            return self.async_abort(reason="invalid_parent")
        return cast(
            SubentryFlowResult,
            await self.async_step_panel_connect(user_input),
        )

    async def async_step_reconfigure(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> SubentryFlowResult:
        """Expose focused day-two actions for one exact panel subentry."""
        del user_input
        if migration_blocks_entry_writes(self.hass):
            return self.async_abort(reason="migration_in_progress")
        if self._reconfigure_target() is None:
            return self.async_abort(reason="invalid_parent")
        return self.async_show_menu(
            step_id="reconfigure",
            menu_options=(
                "rename",
                "address",
                "repair_credentials",
                "components",
                "overrides",
                "rebind",
            ),
        )

    def _reconfigure_target(
        self,
    ) -> tuple[ConfigEntry[Any], ConfigSubentry, PanelConfig] | None:
        """Return one exact, validated same-fleet reconfigure target."""
        entry = self._onboarding_parent_entry()
        if entry is None:
            return None
        try:
            subentry = self._get_reconfigure_subentry()
        except (UnknownEntry, UnknownSubEntry):
            return None
        if subentry.subentry_type != SUBENTRY_TYPE_PANEL:
            return None
        try:
            panel = PanelConfig.from_subentry(subentry)
        except EntryDataError:
            return None
        return entry, subentry, panel

    def _capture_or_compare_reconfigure(
        self,
        current: PanelConfig,
    ) -> bool:
        """Capture the form snapshot once and reject concurrent panel changes."""
        if self._reconfigure_expected is None:
            self._reconfigure_expected = current
            return True
        return self._reconfigure_expected == current

    async def _async_verify_existing_panel(
        self,
        current: PanelConfig,
        *,
        host: str,
        root_password: str,
    ) -> _FlowFailure | None:
        """Prove the pinned identity before offering a password to the candidate."""
        try:
            identity = await gateway.async_fetch_host_identity(host)
        except asyncio.CancelledError:
            raise
        except PanelIdentityError as error:
            return _panel_failure(error.code, stage="panel_identity")
        except (OSError, asyncssh.Error):
            return _panel_failure("cannot_connect", stage="panel_identity")
        except Exception:
            return _panel_failure("inspection_failed", stage="panel_identity")

        if (
            identity.fingerprint != current.identity_fingerprint
            or identity.public_key != current.ssh_host_key
        ):
            return _panel_failure(
                "panel_identity_mismatch",
                stage="panel_identity",
            )
        try:
            await gateway._async_inspect_candidate(
                self.hass,
                host,
                root_password,
                identity,
                allow_aarch64=current.allow_aarch64,
            )
        except asyncio.CancelledError:
            raise
        except asyncssh.HostKeyNotVerifiable:
            return _panel_failure("host_key_changed", stage="panel_ssh")
        except asyncssh.PermissionDenied:
            return _panel_failure(
                "panel_authentication_failed",
                stage="panel_ssh",
            )
        except PanelIdentityError as error:
            return _panel_failure(error.code, stage="panel_identity")
        except PanelCompatibilityError as error:
            return _panel_failure(error.code, stage="panel_inspection")
        except (OSError, asyncssh.Error):
            return _panel_failure("cannot_connect", stage="panel_ssh")
        except Exception:
            return _panel_failure("inspection_failed", stage="panel_inspection")
        return None

    async def async_step_rename(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> SubentryFlowResult:
        """Change only the human-facing panel title and name."""
        target = self._reconfigure_target()
        if target is None:
            return self.async_abort(reason="invalid_parent")
        entry, subentry, current = target
        if not self._capture_or_compare_reconfigure(current):
            return self.async_abort(reason="parent_changed")
        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                normalized = normalize_panel_rename_input(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                target = self._reconfigure_target()
                if target is None:
                    return self.async_abort(reason="invalid_parent")
                entry, subentry, current = target
                if not self._capture_or_compare_reconfigure(current):
                    return self.async_abort(reason="parent_changed")
                name = normalized[CONF_NAME]
                return self.async_update_and_abort(
                    entry,
                    subentry,
                    title=name,
                    data={**subentry.data, CONF_NAME: name},
                )
        return self.async_show_form(
            step_id="rename",
            data_schema=panel_rename_schema(subentry.data),
            errors=errors,
        )

    async def async_step_address(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> SubentryFlowResult:
        """Move a panel address only after its existing identity is proven."""
        target = self._reconfigure_target()
        if target is None:
            return self.async_abort(reason="invalid_parent")
        entry, subentry, current = target
        if not self._capture_or_compare_reconfigure(current):
            return self.async_abort(reason="parent_changed")
        errors: dict[str, str] = {}
        failure: _FlowFailure | None = None
        if user_input is not None:
            try:
                normalized = normalize_panel_address_input(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                host = normalized[CONF_HOST]
                self._reconfigure_host = host
                failure = await self._async_verify_existing_panel(
                    current,
                    host=host,
                    root_password=current.root_password,
                )
                if failure is None:
                    target = self._reconfigure_target()
                    if target is None:
                        return self.async_abort(reason="invalid_parent")
                    entry, subentry, latest = target
                    if not self._capture_or_compare_reconfigure(latest):
                        return self.async_abort(reason="parent_changed")
                    return self.async_update_and_abort(
                        entry,
                        subentry,
                        data={**subentry.data, CONF_HOST: host},
                    )
        source = {CONF_HOST: self._reconfigure_host or current.host}
        return self.async_show_form(
            step_id="address",
            data_schema=panel_address_schema(source),
            errors=errors or ({"base": failure.code} if failure is not None else {}),
            description_placeholders=(failure.placeholders() if failure is not None else None),
        )

    async def async_step_repair_credentials(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> SubentryFlowResult:
        """Replace the root credential only after re-proving pinned identity."""
        target = self._reconfigure_target()
        if target is None:
            return self.async_abort(reason="invalid_parent")
        entry, subentry, current = target
        if not self._capture_or_compare_reconfigure(current):
            return self.async_abort(reason="parent_changed")
        errors: dict[str, str] = {}
        failure: _FlowFailure | None = None
        if user_input is not None:
            try:
                normalized = normalize_panel_ssh_credentials_input(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                password = normalized[CONF_ROOT_PASSWORD]
                host = normalized.get(CONF_HOST, current.host)
                failure = await self._async_verify_existing_panel(
                    current,
                    host=host,
                    root_password=password,
                )
                if failure is None:
                    target = self._reconfigure_target()
                    if target is None:
                        return self.async_abort(reason="invalid_parent")
                    entry, subentry, latest = target
                    if not self._capture_or_compare_reconfigure(latest):
                        return self.async_abort(reason="parent_changed")
                    return self.async_update_and_abort(
                        entry,
                        subentry,
                        data={
                            **subentry.data,
                            CONF_HOST: host,
                            CONF_ROOT_PASSWORD: password,
                        },
                    )
        return self.async_show_form(
            step_id="repair_credentials",
            data_schema=panel_ssh_credentials_schema(),
            errors=errors or ({"base": failure.code} if failure is not None else {}),
            description_placeholders=(failure.placeholders() if failure is not None else None),
        )

    async def async_step_overrides(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> SubentryFlowResult:
        """Update only allowlisted panel feature values."""
        target = self._reconfigure_target()
        if target is None:
            return self.async_abort(reason="invalid_parent")
        entry, subentry, current = target
        if not self._capture_or_compare_reconfigure(current):
            return self.async_abort(reason="parent_changed")
        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                normalized = normalize_panel_feature_overrides_input(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                async with _fleet_lock(self.hass):
                    target = self._reconfigure_target()
                    if target is None:
                        return self.async_abort(reason="invalid_parent")
                    entry, subentry, latest = target
                    if not self._capture_or_compare_reconfigure(latest):
                        return self.async_abort(reason="parent_changed")

                    current_wake_word = latest.feature_overrides.get(
                        CONF_VOICE_WAKE_WORD,
                        DEFAULT_VOICE_WAKE_WORD,
                    )
                    current_ha_host = latest.feature_overrides.get(
                        CONF_VOICE_HA_HOST,
                        "",
                    )
                    # Compare the EFFECTIVE CA (override, else fleet default): an
                    # override cleared to inherit an identical fleet CA changes nothing
                    # on the panel, while a blank override on an inheriting panel
                    # replacing the fleet CA does.
                    try:
                        fleet_hue_ca = FleetConfig.from_entry(entry).hue_ca_cert
                    except EntryDataError:
                        return self.async_abort(reason="invalid_parent")
                    current_hue_ca = effective_hue_ca_cert(
                        latest.feature_overrides,
                        fleet_hue_ca,
                    )
                    voice_changed = (
                        normalized[CONF_VOICE_WAKE_WORD] != current_wake_word
                        or normalized[CONF_VOICE_HA_HOST] != current_ha_host
                    )
                    hue_ca_changed = (
                        effective_hue_ca_cert(normalized, fleet_hue_ca) != current_hue_ca
                    )
                    if (latest.components.get(COMPONENT_VOICE) is True and voice_changed) or (
                        latest.components.get(COMPONENT_HUE_CA) is True and hue_ca_changed
                    ):
                        return self.async_abort(
                            reason="feature_override_change_requires_agent_rollout",
                        )

                    cadence_values = {
                        key: normalized.pop(key)
                        for key in (CONF_HOT_POLL_SECONDS, CONF_RESYNC_SECONDS)
                        if key in normalized
                    }
                    overrides = {
                        **latest.feature_overrides,
                        **normalized,
                    }
                    updated_data = {
                        **subentry.data,
                        CONF_FEATURE_OVERRIDES: overrides,
                    }
                    for key in (CONF_HOT_POLL_SECONDS, CONF_RESYNC_SECONDS):
                        if key in cadence_values:
                            updated_data[key] = cadence_values[key]
                        else:
                            updated_data.pop(key, None)
                    if updated_data == subentry.data:
                        return self.async_abort(reason="reconfigure_successful")
                    return self.async_update_and_abort(
                        entry,
                        subentry,
                        data=updated_data,
                    )
        return self.async_show_form(
            step_id="overrides",
            data_schema=panel_feature_overrides_schema(
                {
                    **current.feature_overrides,
                    **(
                        {CONF_HOT_POLL_SECONDS: current.hot_poll_seconds}
                        if current.hot_poll_seconds is not None
                        else {}
                    ),
                    **(
                        {CONF_RESYNC_SECONDS: current.resync_seconds}
                        if current.resync_seconds is not None
                        else {}
                    ),
                },
            ),
            errors=errors,
        )

    async def async_step_components(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> SubentryFlowResult:
        """Browse the local registry without connecting to the panel."""
        target = self._reconfigure_target()
        if target is None:
            return self.async_abort(reason="invalid_parent")
        entry, _, panel = target
        if not self._capture_or_compare_reconfigure(panel):
            return self.async_abort(reason="parent_changed")
        choices = {
            item.id: f"{item.label} ({'selected' if panel.components.get(item.id) else 'off'})"
            for item in optional()
            if item.id in _LOCAL_COMPONENTS
        }
        if user_input is None:
            return self.async_show_form(
                step_id="components",
                data_schema=vol.Schema({vol.Required("component"): vol.In(choices)}),
                description_placeholders={
                    "panel": panel.panel,
                    "voice": "selected" if panel.components.get(COMPONENT_VOICE) else "off",
                },
            )
        component_id = user_input.get("component")
        if (
            set(user_input) != {"component"}
            or not isinstance(component_id, str)
            or component_id not in choices
        ):
            return self.async_abort(reason="invalid_flow_state")
        if component_id == COMPONENT_HUE_CA and not panel.components.get(component_id):
            try:
                self._component_ca = effective_hue_ca_cert(
                    panel.feature_overrides, FleetConfig.from_entry(entry).hue_ca_cert
                )
            except EntryDataError:
                return self.async_abort(reason="invalid_parent")
            if not self._component_ca:
                return self.async_abort(reason="component_ca_missing")
        self._component_id = component_id
        return await self.async_step_component_confirm()

    async def async_step_component_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> SubentryFlowResult:
        """Bind one explicit install or removal to the reviewed panel snapshot."""
        component_id = self._component_id
        panel = self._reconfigure_expected
        if panel is None or component_id is None or self._component_task is not None:
            return self.async_abort(reason="invalid_flow_state")
        install = not panel.components.get(component_id)
        if (
            user_input is not None
            and set(user_input) == {"confirm"}
            and user_input["confirm"] is True
        ):
            self._component_task = self.hass.async_create_task(
                self._async_apply_component(panel, component_id, install),
                "brilliant-mqtt-component-change",
                eager_start=False,
            )
            return await self.async_step_component_progress()
        return self.async_show_form(
            step_id="component_confirm",
            data_schema=vol.Schema({vol.Required("confirm", default=False): bool}),
            description_placeholders={
                "panel": panel.panel,
                "component": REGISTRY[component_id].label,
                "action": "Install" if install else "Remove",
                "details": _LOCAL_COMPONENTS[component_id],
            },
            errors={"confirm": "confirmation_required"} if user_input is not None else {},
        )

    async def _async_apply_component(
        self, panel: PanelConfig, component_id: str, install: bool
    ) -> str:
        from ..fleet_manager import FleetManager

        target = self._reconfigure_target()
        if target is None or target[2] != panel:
            return "parent_changed"
        entry, subentry, _ = target
        candidate = getattr(entry, "runtime_data", None)
        if not isinstance(candidate, FleetManager):
            return "runtime_unavailable"
        runtime = candidate
        panel_id = subentry.subentry_id
        manager = runtime.panels.get(panel_id)
        if manager is None or panel_id not in runtime.runtime_owned_panel_ids:
            return "runtime_unavailable"

        def authorized() -> bool:
            # Called under the same SSH lock used by switches and CA edits.
            # HA cancels the progress task when the flow closes. Withdraw
            # queued work, while letting the manager settle any started write.
            if self._component_task is None or self._component_task.cancelling():
                return False
            current = self._reconfigure_target()
            store = manager.store
            return (
                current is not None
                and current[0] is entry
                and current[1] is subentry
                and current[2] == panel
                and not migration_blocks_entry_writes(self.hass)
                and getattr(entry, "runtime_data", None) is runtime
                and runtime.panels.get(panel_id) is manager
                and panel_id in runtime.runtime_owned_panel_ids
                and isinstance(store, FleetPanelStore)
                and store.entry is entry
                and store.subentry is subentry
                and (
                    self._component_ca is None
                    or self._component_ca
                    == effective_hue_ca_cert(
                        panel.feature_overrides, FleetConfig.from_entry(entry).hue_ca_cert
                    )
                )
            )

        try:
            action = manager.async_install_component if install else manager.async_remove_component
            await action(component_id, authorized=authorized)
        except ComponentSelectionChanged:
            return "parent_changed"
        except _HostKeyChanged:
            return "component_identity_changed"
        except ReleaseCodeChangeRefused as error:
            if str(error) == "baseline_retained_finalize_first":
                return "component_baseline_retained"
            return "component_update_required"
        except Exception as error:
            _LOGGER.warning("Component operation failed (%s)", type(error).__name__)
            return "component_failed"
        return "reconfigure_successful"

    async def async_step_component_progress(
        self, user_input: dict[str, Any] | None = None
    ) -> SubentryFlowResult:
        task = self._component_task
        if task is None:
            return self.async_abort(reason="invalid_flow_state")
        if not task.done():
            return self.async_show_progress(
                step_id="component_progress", progress_action="component_change", progress_task=task
            )
        return self.async_show_progress_done(next_step_id="component_result")

    async def async_step_component_result(
        self, user_input: dict[str, Any] | None = None
    ) -> SubentryFlowResult:
        task = self._component_task
        if task is None or not task.done() or task.cancelled():
            return self.async_abort(reason="invalid_flow_state")
        return self.async_abort(reason=task.result())

    async def async_step_rebind(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> SubentryFlowResult:
        """Inspect a replacement identity without granting user identity authority."""
        target = self._reconfigure_target()
        if target is None:
            return self.async_abort(reason="invalid_parent")
        entry, subentry, current = target
        if not self._capture_or_compare_reconfigure(current):
            return self.async_abort(reason="parent_changed")

        errors: dict[str, str] = {}
        failure: _FlowFailure | None = None
        if user_input is not None:
            self._rebind_identity = None
            self._rebind_facts = None
            self._rebind_password = None
            preserved_host = panel_connect_form_source(user_input).get(CONF_HOST)
            self._reconfigure_host = preserved_host if isinstance(preserved_host, str) else None
            try:
                normalized = normalize_panel_rebind_input(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                host = normalized[CONF_HOST]
                password = normalized[CONF_ROOT_PASSWORD]
                self._reconfigure_host = host
                try:
                    identity = await gateway.async_fetch_host_identity(host)
                except asyncio.CancelledError:
                    raise
                except PanelIdentityError as error:
                    failure = _panel_failure(error.code, stage="panel_identity")
                except (OSError, asyncssh.Error):
                    failure = _panel_failure("cannot_connect", stage="panel_identity")
                except Exception:
                    failure = _panel_failure(
                        "inspection_failed",
                        stage="panel_identity",
                    )
                else:
                    if (
                        identity.fingerprint == current.identity_fingerprint
                        and identity.public_key == current.ssh_host_key
                    ):
                        failure = _panel_failure(
                            "rebind_identity_unchanged",
                            stage="panel_identity",
                        )
                    elif duplicate := _duplicate_panel(
                        entry,
                        identity.fingerprint,
                        exclude_subentry_id=subentry.subentry_id,
                    ):
                        return self.async_abort(
                            reason="already_configured",
                            description_placeholders={
                                "subentry_id": duplicate.subentry_id,
                                "panel_name": duplicate.title,
                            },
                        )
                    else:
                        try:
                            facts = await gateway._async_inspect_candidate(
                                self.hass,
                                host,
                                password,
                                identity,
                            )
                        except asyncio.CancelledError:
                            raise
                        except asyncssh.HostKeyNotVerifiable:
                            failure = _panel_failure(
                                "host_key_changed",
                                stage="panel_ssh",
                            )
                        except asyncssh.PermissionDenied:
                            failure = _panel_failure(
                                "panel_authentication_failed",
                                stage="panel_ssh",
                            )
                        except PanelIdentityError as error:
                            failure = _panel_failure(
                                error.code,
                                stage="panel_identity",
                            )
                        except PanelCompatibilityError as error:
                            failure = _panel_failure(
                                error.code,
                                stage="panel_inspection",
                            )
                        except (OSError, asyncssh.Error):
                            failure = _panel_failure(
                                "cannot_connect",
                                stage="panel_ssh",
                            )
                        except Exception:
                            failure = _panel_failure(
                                "inspection_failed",
                                stage="panel_inspection",
                            )
                        else:
                            target = self._reconfigure_target()
                            if target is None:
                                return self.async_abort(reason="invalid_parent")
                            _entry, _subentry, latest = target
                            if not self._capture_or_compare_reconfigure(latest):
                                return self.async_abort(reason="parent_changed")
                            self._rebind_identity = identity
                            self._rebind_facts = facts
                            self._rebind_password = password
                            return await self.async_step_rebind_confirm()

        source = {CONF_HOST: self._reconfigure_host or current.host}
        return self.async_show_form(
            step_id="rebind",
            data_schema=panel_rebind_schema(source),
            errors=errors or ({"base": failure.code} if failure is not None else {}),
            description_placeholders=(failure.placeholders() if failure is not None else None),
        )

    async def async_step_rebind_confirm(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> SubentryFlowResult:
        """Commit only an explicitly confirmed, rechecked replacement identity."""
        identity = self._rebind_identity
        facts = self._rebind_facts
        password = self._rebind_password
        host = self._reconfigure_host
        expected = self._reconfigure_expected
        if (
            identity is None
            or facts is None
            or password is None
            or host is None
            or expected is None
        ):
            return self.async_abort(reason="invalid_flow_state")

        errors: dict[str, str] = {}
        if user_input is not None:
            if set(user_input) != {"confirm"} or user_input.get("confirm") is not True:
                errors["confirm"] = "confirmation_required"
            else:
                target = self._reconfigure_target()
                if target is None:
                    return self.async_abort(reason="invalid_parent")
                entry, subentry, current = target
                if not self._capture_or_compare_reconfigure(current):
                    return self.async_abort(reason="parent_changed")
                try:
                    live_identity = await gateway.async_fetch_host_identity(host)
                except asyncio.CancelledError:
                    raise
                except (PanelIdentityError, OSError, asyncssh.Error):
                    errors["base"] = "cannot_connect"
                except Exception:
                    errors["base"] = "inspection_failed"
                else:
                    if live_identity != identity:
                        errors["base"] = "rebind_identity_changed"
                    elif duplicate := _duplicate_panel(
                        entry,
                        identity.fingerprint,
                        exclude_subentry_id=subentry.subentry_id,
                    ):
                        return self.async_abort(
                            reason="already_configured",
                            description_placeholders={
                                "subentry_id": duplicate.subentry_id,
                                "panel_name": duplicate.title,
                            },
                        )
                    if not errors:
                        from ..fleet_manager import (
                            ConfigEntryPersistenceError,
                            FleetManager,
                        )

                        runtime = entry.runtime_data
                        if not isinstance(runtime, FleetManager):
                            return self.async_abort(reason="runtime_unavailable")
                        try:
                            await runtime.async_rebind_panel(
                                subentry.subentry_id,
                                expected,
                                host=host,
                                root_password=password,
                                candidate=identity,
                            )
                        except asyncio.CancelledError:
                            raise
                        except ConfigEntryPersistenceError:
                            return self.async_abort(
                                reason="config_entry_storage_unavailable",
                            )
                        except EntryDataError as error:
                            code = str(error)
                            if code == "panel_snapshot_changed":
                                return self.async_abort(reason="parent_changed")
                            if code == "duplicate_panel_fingerprint":
                                duplicate = _duplicate_panel(
                                    entry,
                                    identity.fingerprint,
                                    exclude_subentry_id=subentry.subentry_id,
                                )
                                if duplicate is not None:
                                    return self.async_abort(
                                        reason="already_configured",
                                        description_placeholders={
                                            "subentry_id": duplicate.subentry_id,
                                            "panel_name": duplicate.title,
                                        },
                                    )
                                return self.async_abort(reason="parent_changed")
                            if code == "panel_rebind_unavailable":
                                return self.async_abort(reason="runtime_unavailable")
                            if code == "panel_rebind_blocked_by_panel_onboarding":
                                return self.async_abort(
                                    reason="rebind_blocked_by_panel_onboarding",
                                )
                            if code == "panel_rebind_identity_changed":
                                return self.async_abort(
                                    reason="rebind_identity_changed",
                                )
                            if code == "panel_rebind_identity_unreachable":
                                return self.async_abort(reason="cannot_connect")
                            return self.async_abort(reason="rebind_failed")
                        except Exception as error:
                            _LOGGER.error(
                                "Explicit panel rebind failed (%s)",
                                type(error).__name__,
                            )
                            return self.async_abort(reason="rebind_failed")
                        finally:
                            self._rebind_password = None
                        return self.async_abort(reason="reconfigure_successful")

        return self.async_show_form(
            step_id="rebind_confirm",
            data_schema=vol.Schema(
                {
                    vol.Required("confirm", default=False): bool,
                }
            ),
            errors=errors,
            description_placeholders={
                **_facts_placeholders(facts),
                "old_fingerprint": expected.identity_fingerprint,
                "new_fingerprint": identity.fingerprint,
            },
        )
