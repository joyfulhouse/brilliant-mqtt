"""Fleet-level and per-panel options flows."""

from __future__ import annotations

import asyncio
import copy
import json
from collections.abc import Mapping
from dataclasses import asdict
from typing import Any, cast

import voluptuous as vol
from homeassistant.config_entries import (
    ConfigEntry,
    ConfigFlowResult,
    OptionsFlow,
    UnknownEntry,
)
from homeassistant.core import callback
from homeassistant.data_entry_flow import UnknownFlow

from .. import _fleet_lock
from ..broker import BrokerKind, BrokerProfile
from ..const import (
    COMPONENT_HUE_CA,
    CONF_BROKER_KIND,
    CONF_HA_CONTROL_DOMAINS,
    CONF_HA_CONTROL_ENABLED,
    CONF_HA_CONTROL_LABEL,
    CONF_HUE_CA_CERT,
    CONF_MAX_MIRRORED_ENTITIES,
    CONF_MQTT_HOST,
    CONF_MQTT_PASSWORD,
    CONF_MQTT_PORT,
    CONF_MQTT_TLS_CA,
    CONF_MQTT_TLS_ENABLED,
    CONF_MQTT_USERNAME,
    CONF_ROOM_OVERRIDES,
    CONF_SCENE_ACTIONS,
    CONF_SCENE_PANEL,
    DEFAULT_AUTO_REPAIR,
    DEFAULT_OFFLINE_GRACE_MINUTES,
    DEFAULT_REPAIR_COOLDOWN_MINUTES,
    DEFAULT_TRUST_HOST_KEY_CHANGES,
    OPT_AUTO_REPAIR,
    OPT_OFFLINE_GRACE_MINUTES,
    OPT_PLUGINS_ENABLED,
    OPT_REPAIR_COOLDOWN_MINUTES,
    OPT_TRUST_HOST_KEY_CHANGES,
)
from ..entry_data import EntryDataError, FleetConfig, PanelConfig, effective_hue_ca_cert
from ..errors import OperationError
from ..fleet_manager import FleetManager
from ..migration_coordinator import migration_blocks_entry_writes
from ..plugin_catalog import configured_plugin_catalog
from ..plugin_dashboard import (
    ASSIGNMENTS,
    DashboardAssignment,
    assignment_for,
    dashboard_path,
    physical_panel,
)
from ..plugin_lifecycle import PluginError, PluginJournal, PluginOperation, choices, release_for
from ..plugin_manifest import parse_document
from ..plugin_registry import kiosk_clients
from . import gateway
from .schemas import (
    BROKER_MENU_OPTIONS,
    SECRET_UNCHANGED,
    FlowInputError,
    broker_abort_idle_panel_flow_schema,
    broker_form_source,
    broker_schema,
    fleet_control_schema,
    fleet_defaults_schema,
    fleet_hue_ca_schema,
    fleet_scenes_schema,
    normalize_broker_input,
    normalize_fleet_control_input,
    normalize_fleet_defaults_input,
    normalize_fleet_hue_ca_input,
    normalize_fleet_scenes_input,
)
from .support import (
    _MQTT_DOCUMENTATION_URL,
    _FlowFailure,
    _is_exact_fleet_parent,
    _operation_failure,
    _panel_failure,
    _panel_subentries,
    _same_entry_panel_add_flows,
)


class BrilliantMqttFleetOptionsFlow(OptionsFlow):
    """Focused settings owned once by the singleton fleet entry."""

    def __init__(self) -> None:
        self._broker_kind: BrokerKind | None = None
        self._broker_values: dict[str, object] = {}
        self._broker_source: dict[str, object] = {}
        self._broker_profile: BrokerProfile | None = None
        self._broker_expected_profile: BrokerProfile | None = None
        self._broker_failure: _FlowFailure | None = None
        self._broker_task: asyncio.Task[object] | None = None
        self._control_expected: dict[str, object] | None = None
        self._scenes_expected: tuple[object, ...] | None = None
        self._defaults_expected: dict[str, Any] | None = None
        self._hue_ca_expected: tuple[object, ...] | None = None
        self._plugin_options: dict[str, Any] | None = None
        self._dashboard_panels: dict[str, PanelConfig] = {}
        self._dashboard_panel: tuple[str, PanelConfig] | None = None
        self._plugin_panel: tuple[str, PanelConfig] | None = None
        self._plugin_operations: dict[str, PluginOperation] = {}
        self._plugin_selection: PluginOperation | None = None
        self._plugin_task: asyncio.Task[str] | None = None
        self._abort_idle_panel_flows = False
        self._offered_idle_panel_flow_ids: frozenset[str] = frozenset()

    def _exact_registered_entry(self) -> ConfigEntry[Any] | None:
        """Resolve the still-registered singleton owner for every commit boundary."""
        try:
            entry = self.config_entry
        except UnknownEntry:
            return None
        if self.hass.config_entries.async_get_entry(
            entry.entry_id
        ) is not entry or not _is_exact_fleet_parent(entry):
            return None
        return entry

    @staticmethod
    def _broker_transport_matches(
        values: Mapping[str, object],
        current: BrokerProfile,
    ) -> bool:
        """Compare runtime broker material while ignoring guidance-only kind."""
        try:
            comparable = BrokerProfile.from_mapping(
                {
                    **values,
                    CONF_BROKER_KIND: current.kind.value,
                }
            )
        except OperationError:
            return False
        return comparable == current

    async def async_step_init(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        del user_input
        if migration_blocks_entry_writes(self.hass):
            return self.async_abort(reason="migration_in_progress")
        if self._exact_registered_entry() is None:
            return self.async_abort(reason="invalid_parent")
        return self.async_show_menu(
            step_id="init",
            menu_options=(
                "broker",
                "ha_control",
                "scenes",
                "fleet_defaults",
                "hue_ca",
                "advanced",
            ),
        )

    async def async_step_broker(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Choose broker guidance without preferring away external brokers."""
        del user_input
        return self.async_show_menu(
            step_id="broker",
            menu_options=BROKER_MENU_OPTIONS,
        )

    async def async_step_official_mosquitto(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        del user_input
        self._broker_kind = BrokerKind.OFFICIAL_MOSQUITTO
        return await self.async_step_broker_profile()

    async def async_step_existing_broker(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        del user_input
        self._broker_kind = BrokerKind.EXISTING_BROKER
        return await self.async_step_broker_profile()

    async def async_step_broker_profile(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Normalize a masked profile before any validation or mutation."""
        kind = self._broker_kind
        entry = self._exact_registered_entry()
        if kind is None or entry is None:
            return self.async_abort(reason="invalid_parent")

        errors: dict[str, str] = {}
        if user_input is not None:
            self._broker_source = broker_form_source(user_input)
            try:
                current = FleetConfig.from_entry(entry).broker
                pending_password = self._broker_values.get(CONF_MQTT_PASSWORD)
                retained_password = (
                    pending_password
                    if isinstance(pending_password, str) and pending_password != SECRET_UNCHANGED
                    else str(entry.data[CONF_MQTT_PASSWORD])
                )
                values = normalize_broker_input(
                    kind,
                    user_input,
                    stored_password=retained_password,
                )
                candidate = BrokerProfile.from_mapping(values)
            except FlowInputError as error:
                errors = dict(error.errors)
            except (EntryDataError, OperationError):
                self._broker_failure = _panel_failure(
                    "invalid_broker_profile",
                    stage="broker_validation",
                )
            else:
                if entry.subentries and not self._broker_transport_matches(
                    values,
                    current,
                ):
                    return self.async_abort(
                        reason="broker_change_requires_guided_flow",
                    )
                self._broker_values = values
                self._broker_profile = candidate
                self._broker_expected_profile = current
                self._broker_failure = None
                # As in initial setup, HA must see SHOW_PROGRESS before an
                # immediate failure returns to the form with the same input.
                self._broker_task = self.hass.async_create_task(
                    gateway._broker_validator(self.hass).async_validate(candidate),
                    "brilliant-mqtt-options-broker-validation",
                    eager_start=False,
                )
                return await self.async_step_broker_validation()
            if errors:
                self._broker_failure = None

        source = self._broker_source or dict(entry.data)
        failure = self._broker_failure
        return self.async_show_form(
            step_id="broker_profile",
            data_schema=broker_schema(
                kind,
                source,
                reconfigure=True,
            ),
            errors=errors or ({"base": failure.code} if failure is not None else {}),
            description_placeholders=(
                failure.placeholders()
                if failure is not None
                else {"documentation_url": f"{_MQTT_DOCUMENTATION_URL}#mqtt-validation"}
            ),
        )

    async def async_step_broker_validation(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Validate before committing one empty-fleet profile update."""
        del user_input
        task = self._broker_task
        if task is None:
            return self.async_abort(reason="invalid_flow_state")
        if not task.done():
            return self.async_show_progress(
                step_id="broker_validation",
                progress_action="broker_validation",
                progress_task=task,
            )
        try:
            task.result()
        except asyncio.CancelledError:
            raise
        except OperationError as error:
            self._broker_failure = _operation_failure(error)
        except Exception:
            self._broker_failure = _panel_failure(
                "broker_validation_failed",
                stage="broker_validation",
            )
        finally:
            self._broker_task = None
        if self._broker_failure is not None:
            return self.async_show_progress_done(next_step_id="broker_profile")
        return self.async_show_progress_done(next_step_id="broker_commit")

    async def async_step_broker_commit(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Commit runtime broker material only outside panel provisioning."""
        del user_input
        entry = self._exact_registered_entry()
        if entry is None:
            return self.async_abort(reason="invalid_parent")
        candidate = self._broker_profile
        expected = self._broker_expected_profile
        if candidate is None or expected is None:
            return self.async_abort(reason="invalid_flow_state")
        try:
            current = FleetConfig.from_entry(entry).broker
        except EntryDataError:
            return self.async_abort(reason="invalid_parent")
        if current != expected:
            return self.async_abort(reason="parent_changed")

        runtime_change = not self._broker_transport_matches(
            self._broker_values,
            current,
        )
        if runtime_change:
            async with _fleet_lock(self.hass):
                entry = self._exact_registered_entry()
                if entry is None:
                    return self.async_abort(reason="invalid_parent")
                try:
                    current = FleetConfig.from_entry(entry).broker
                except EntryDataError:
                    return self.async_abort(reason="invalid_parent")
                if current != expected:
                    return self.async_abort(reason="parent_changed")
                if entry.subentries:
                    return self.async_abort(
                        reason="broker_change_requires_guided_flow",
                    )

                journal_status = await gateway._async_provisioning_journal_status(self.hass)

                # The journal read yields to HA. Re-resolve every storage invariant
                # and the active-flow registry afterward, then update synchronously
                # while the shared provisioning lock is still held.
                entry = self._exact_registered_entry()
                if entry is None:
                    return self.async_abort(reason="invalid_parent")
                try:
                    current = FleetConfig.from_entry(entry).broker
                except EntryDataError:
                    return self.async_abort(reason="invalid_parent")
                if current != expected:
                    return self.async_abort(reason="parent_changed")
                if entry.subentries:
                    return self.async_abort(
                        reason="broker_change_requires_guided_flow",
                    )
                if journal_status == "unreadable":
                    return self.async_abort(
                        reason="broker_change_blocked_by_journal_read_error",
                    )
                if journal_status == "active":
                    return self.async_abort(
                        reason="broker_change_blocked_by_active_journal",
                    )
                flows = _same_entry_panel_add_flows(self.hass, entry.entry_id)
                if any(not flow.verifiably_idle for flow in flows):
                    return self.async_abort(
                        reason="broker_change_blocked_by_add_panel_flow",
                    )
                current_flow_ids = frozenset(flow.flow_id for flow in flows)
                if flows and (
                    not self._abort_idle_panel_flows
                    or not current_flow_ids <= self._offered_idle_panel_flow_ids
                ):
                    self._abort_idle_panel_flows = False
                    self._offered_idle_panel_flow_ids = current_flow_ids
                    return self._show_idle_panel_flow_form()
                if flows:
                    for flow in flows:
                        if not flow.verifiably_idle:
                            return self.async_abort(
                                reason="broker_change_blocked_by_add_panel_flow",
                            )
                        try:
                            self.hass.config_entries.subentries.async_abort(flow.flow_id)
                        except UnknownFlow:
                            continue
                    self._abort_idle_panel_flows = False
                    journal_status = await gateway._async_provisioning_journal_status(self.hass)
                    entry = self._exact_registered_entry()
                    if entry is None:
                        return self.async_abort(reason="invalid_parent")
                    try:
                        current = FleetConfig.from_entry(entry).broker
                    except EntryDataError:
                        return self.async_abort(reason="invalid_parent")
                    if current != expected:
                        return self.async_abort(reason="parent_changed")
                    if entry.subentries:
                        return self.async_abort(
                            reason="broker_change_requires_guided_flow",
                        )
                    if journal_status == "unreadable":
                        return self.async_abort(
                            reason="broker_change_blocked_by_journal_read_error",
                        )
                    if journal_status == "active":
                        return self.async_abort(
                            reason="broker_change_blocked_by_active_journal",
                        )
                    if _same_entry_panel_add_flows(self.hass, entry.entry_id):
                        return self.async_abort(
                            reason="broker_change_blocked_by_add_panel_flow",
                        )
                self._update_broker_entry(entry)
        elif candidate != current:
            # BrokerKind is persisted guidance only and has no runtime transport
            # effect, so it cannot orphan an active or recoverable installation.
            self._update_broker_entry(entry)
        return self.async_abort(reason="reconfigure_successful")

    async def async_step_broker_abort_idle_panel_flow(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Abort a verifiably idle Add panel flow, then retry the broker commit."""
        if self._broker_profile is None or self._broker_expected_profile is None:
            return self.async_abort(reason="invalid_flow_state")
        if user_input is None:
            return self._show_idle_panel_flow_form()
        if user_input.get("confirm_abort_idle_panel_flow") is not True:
            return self.async_abort(reason="broker_change_blocked_by_add_panel_flow")
        self._abort_idle_panel_flows = True
        return await self.async_step_broker_commit()

    def _show_idle_panel_flow_form(self) -> ConfigFlowResult:
        return self.async_show_form(
            step_id="broker_abort_idle_panel_flow",
            data_schema=broker_abort_idle_panel_flow_schema(),
            description_placeholders={
                "documentation_url": f"{_MQTT_DOCUMENTATION_URL}#broker-host-for-panels",
            },
        )

    @callback
    def _update_broker_entry(self, entry: ConfigEntry[Any]) -> None:
        """Synchronously replace only the canonical broker profile fields."""
        updated = dict(entry.data)
        for key in (
            CONF_BROKER_KIND,
            CONF_MQTT_HOST,
            CONF_MQTT_PORT,
            CONF_MQTT_USERNAME,
            CONF_MQTT_PASSWORD,
            CONF_MQTT_TLS_ENABLED,
            CONF_MQTT_TLS_CA,
        ):
            updated.pop(key, None)
        updated.update(self._broker_values)
        self.hass.config_entries.async_update_entry(
            entry,
            data=updated,
        )

    def _fleet_config(self) -> FleetConfig | None:
        """Return the exact current fleet snapshot or fail closed."""
        entry = self._exact_registered_entry()
        if entry is None:
            return None
        try:
            return FleetConfig.from_entry(entry)
        except EntryDataError:
            return None

    def _control_snapshot(self) -> dict[str, object]:
        return {
            key: copy.deepcopy(self.config_entry.data.get(key))
            for key in (
                CONF_HA_CONTROL_ENABLED,
                CONF_HA_CONTROL_LABEL,
                CONF_ROOM_OVERRIDES,
                CONF_HA_CONTROL_DOMAINS,
                CONF_MAX_MIRRORED_ENTITIES,
            )
        }

    @staticmethod
    def _panel_topology(
        entry: ConfigEntry[Any],
    ) -> tuple[tuple[str, PanelConfig], ...] | None:
        panels: list[tuple[str, PanelConfig]] = []
        try:
            for subentry in _panel_subentries(entry):
                panels.append(
                    (
                        subentry.subentry_id,
                        PanelConfig.from_subentry(subentry),
                    )
                )
        except EntryDataError:
            return None
        return tuple(sorted(panels, key=lambda item: item[0]))

    def _scenes_snapshot(
        self,
        entry: ConfigEntry[Any],
    ) -> tuple[object, ...] | None:
        topology = self._panel_topology(entry)
        if topology is None:
            return None
        return (
            entry.data.get(CONF_SCENE_PANEL),
            copy.deepcopy(entry.data.get(CONF_SCENE_ACTIONS)),
            topology,
        )

    async def async_step_ha_control(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Update the five live HA-control globals on the fleet owner."""
        fleet = self._fleet_config()
        if fleet is None:
            return self.async_abort(reason="invalid_parent")
        current = self._control_snapshot()
        if self._control_expected is None:
            self._control_expected = current
        elif current != self._control_expected:
            return self.async_abort(reason="parent_changed")

        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                normalized = normalize_fleet_control_input(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                if (
                    self.config_entry.subentries
                    and normalized[CONF_HA_CONTROL_ENABLED] != fleet.ha_control_enabled
                ):
                    return self.async_abort(
                        reason="ha_control_change_requires_agent_rollout",
                    )
                latest = self._control_snapshot()
                if latest != self._control_expected:
                    return self.async_abort(reason="parent_changed")
                self.hass.config_entries.async_update_entry(
                    self.config_entry,
                    data={
                        **self.config_entry.data,
                        **normalized,
                    },
                )
                return self.async_abort(reason="reconfigure_successful")
        return self.async_show_form(
            step_id="ha_control",
            data_schema=fleet_control_schema(self.config_entry.data),
            errors=errors,
        )

    async def async_step_scenes(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Update scene ownership by subentry ID and actions by wire slug."""
        entry = self._exact_registered_entry()
        if entry is None:
            return self.async_abort(reason="invalid_parent")
        snapshot = self._scenes_snapshot(entry)
        if snapshot is None:
            return self.async_abort(reason="invalid_parent")
        if self._scenes_expected is None:
            if self._fleet_config() is None:
                return self.async_abort(reason="invalid_parent")
            self._scenes_expected = snapshot
        elif snapshot != self._scenes_expected:
            return self.async_abort(reason="parent_changed")

        topology = cast(tuple[tuple[str, PanelConfig], ...], snapshot[2])
        if not topology:
            return self.async_abort(reason="no_panels_configured")
        panel_ids = tuple(panel_id for panel_id, _panel in topology)
        panel_slugs = tuple(panel.panel for _panel_id, panel in topology)
        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                normalized = normalize_fleet_scenes_input(
                    user_input,
                    panel_subentry_ids=panel_ids,
                    panel_slugs=panel_slugs,
                )
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                if self._scenes_snapshot(entry) != self._scenes_expected:
                    return self.async_abort(reason="parent_changed")
                self.hass.config_entries.async_update_entry(
                    entry,
                    data={
                        **entry.data,
                        **normalized,
                    },
                )
                return self.async_abort(reason="reconfigure_successful")
        return self.async_show_form(
            step_id="scenes",
            data_schema=fleet_scenes_schema(
                entry.data,
                panel_subentry_ids=panel_ids,
            ),
            errors=errors,
        )

    async def async_step_fleet_defaults(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Persist the three fleet-wide resilience defaults in entry options."""
        if self._fleet_config() is None:
            return self.async_abort(reason="invalid_parent")
        current = dict(self.config_entry.options)
        if self._defaults_expected is None:
            self._defaults_expected = current
        elif current != self._defaults_expected:
            return self.async_abort(reason="parent_changed")
        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                normalized = normalize_fleet_defaults_input(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                if dict(self.config_entry.options) != self._defaults_expected:
                    return self.async_abort(reason="parent_changed")
                return self.async_create_entry(
                    title="",
                    data={**current, **normalized},
                )
        return self.async_show_form(
            step_id="fleet_defaults",
            data_schema=fleet_defaults_schema(self.config_entry.options),
            errors=errors,
        )

    def _hue_ca_snapshot(
        self,
        entry: ConfigEntry[Any],
    ) -> tuple[object, ...] | None:
        topology = self._panel_topology(entry)
        if topology is None:
            return None
        return (entry.data.get(CONF_HUE_CA_CERT), topology)

    async def async_step_hue_ca(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Set the fleet diyHue CA inherited by panels without their own override."""
        entry = self._exact_registered_entry()
        if entry is None:
            return self.async_abort(reason="invalid_parent")
        fleet = self._fleet_config()
        snapshot = self._hue_ca_snapshot(entry)
        if fleet is None or snapshot is None:
            return self.async_abort(reason="invalid_parent")
        if self._hue_ca_expected is None:
            self._hue_ca_expected = snapshot
        elif snapshot != self._hue_ca_expected:
            return self.async_abort(reason="parent_changed")

        errors: dict[str, str] = {}
        if user_input is not None:
            try:
                candidate = normalize_fleet_hue_ca_input(user_input)
            except FlowInputError as error:
                errors = dict(error.errors)
            else:
                # The fleet-wide SSH lock serializes this with every component
                # install/removal (which persists its enabled flag before releasing
                # it), so the guard below sees settled panel state and no hue-ca
                # install can read the CA between the check and the update.
                async with _fleet_lock(self.hass):
                    return self._commit_fleet_hue_ca(candidate)
        return self.async_show_form(
            step_id="hue_ca",
            data_schema=fleet_hue_ca_schema(entry.data),
            errors=errors,
        )

    def _commit_fleet_hue_ca(self, candidate: str) -> ConfigFlowResult:
        """Re-read everything under the shared lock, guard, then update atomically."""
        entry = self._exact_registered_entry()
        if entry is None:
            return self.async_abort(reason="invalid_parent")
        try:
            fleet = FleetConfig.from_entry(entry)
        except EntryDataError:
            return self.async_abort(reason="invalid_parent")
        snapshot = self._hue_ca_snapshot(entry)
        if snapshot is None:
            return self.async_abort(reason="invalid_parent")
        if snapshot != self._hue_ca_expected:
            return self.async_abort(reason="parent_changed")
        topology = cast(tuple[tuple[str, PanelConfig], ...], snapshot[1])
        # Mirror the per-panel Overrides guard: an enabled hook whose effective CA
        # would change must be disabled and re-enabled so the panel's injected CA
        # never silently diverges from the stored one.
        if any(
            panel.components.get(COMPONENT_HUE_CA) is True
            and effective_hue_ca_cert(panel.feature_overrides, fleet.hue_ca_cert)
            != effective_hue_ca_cert(panel.feature_overrides, candidate)
            for _panel_id, panel in topology
        ):
            return self.async_abort(
                reason="fleet_hue_ca_change_requires_agent_rollout",
            )
        updated = dict(entry.data)
        if candidate:
            updated[CONF_HUE_CA_CERT] = candidate
        else:
            updated.pop(CONF_HUE_CA_CERT, None)
        if updated != entry.data:
            self.hass.config_entries.async_update_entry(entry, data=updated)
        return self.async_abort(reason="reconfigure_successful")

    async def async_step_advanced(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Expose advanced fleet operations without unsafe direct mutation."""
        del user_input
        if self._fleet_config() is None:
            return self.async_abort(reason="invalid_parent")
        return self.async_show_menu(
            step_id="advanced",
            menu_options=("mesh_priorities", "dashboard_panel", "plugins"),
        )

    async def async_step_dashboard_panel(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Select exactly one settled physical identity, even with plugins off."""
        entry = self._exact_registered_entry()
        if entry is None or migration_blocks_entry_writes(self.hass):
            return self.async_abort(reason="invalid_parent")
        if user_input is None:
            self._plugin_options = copy.deepcopy(dict(entry.options))
            self._dashboard_panels = {
                key: panel
                for key in entry.subentries
                if (panel := physical_panel(entry, key)) is not None
            }
            if not self._dashboard_panels:
                return self.async_abort(reason="dashboard_no_panels")
            labels = {
                key: f"{panel.name} ({panel.panel})"
                for key, panel in self._dashboard_panels.items()
            }
            return self.async_show_form(
                step_id="dashboard_panel",
                data_schema=vol.Schema({vol.Required("panel"): vol.In(labels)}),
            )
        key = user_input.get("panel")
        if not isinstance(key, str) or key not in self._dashboard_panels:
            return self.async_abort(reason="invalid_flow_state")
        self._dashboard_panel = (key, self._dashboard_panels[key])
        return await self.async_step_dashboard_assignment()

    async def async_step_dashboard_assignment(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Save a local render plan. No network operations or automatic activation."""
        entry = self._exact_registered_entry()
        if entry is None or not self._dashboard_panel:
            return self.async_abort(reason="invalid_parent")
        key, panel = self._dashboard_panel

        def unchanged() -> bool:
            return (
                self._exact_registered_entry() is entry
                and entry.options == self._plugin_options
                and physical_panel(entry, key) == panel
                and not migration_blocks_entry_writes(self.hass)
            )

        if not unchanged():
            return self.async_abort(reason="parent_changed")
        previous = assignment_for(entry, key)
        clients = kiosk_clients(configured_plugin_catalog(entry.options), panel)
        pins = {"none": "Plan only (no client selected)", **clients}
        selected = (
            previous.manifest_sha256 if previous and previous.manifest_sha256 in clients else "none"
        )
        errors: dict[str, str] = {}
        if user_input is not None:
            clear = user_input.get("clear") is True
            pin = user_input.get("client", selected)
            if not isinstance(pin, str) or pin not in pins:
                return self.async_abort(reason="invalid_flow_state")
            try:
                path = "" if clear else dashboard_path(user_input.get("path"))
            except ValueError:
                errors["path"] = "invalid_dashboard_path"
            else:
                async with _fleet_lock(self.hass):
                    try:
                        state = await PluginJournal(self.hass, panel.panel).load()
                    except PluginError:
                        return self.async_abort(reason="plugin_failed")
                    if not unchanged():
                        return self.async_abort(reason="parent_changed")
                    if (
                        state.pending
                        or state.cleanup_pending
                        or not state.bound_to(panel.identity_fingerprint)
                        or (
                            state.active
                            and (not previous or path != previous.path or pin == "none")
                        )
                    ):
                        return self.async_abort(reason="dashboard_disable_first")
                    stored = entry.options.get(ASSIGNMENTS, {})
                    if not isinstance(stored, Mapping):
                        return self.async_abort(reason="invalid_flow_state")
                    assignments = dict(stored)
                    if clear:
                        assignments.pop(key, None)
                    else:
                        assignments[key] = asdict(
                            DashboardAssignment(
                                panel.panel,
                                panel.identity_fingerprint,
                                path,
                                "" if pin == "none" else pin,
                            )
                        )
                    return self.async_create_entry(
                        title="", data={**entry.options, ASSIGNMENTS: assignments}
                    )
        return self.async_show_form(
            step_id="dashboard_assignment",
            description_placeholders={"panel": panel.panel},
            data_schema=vol.Schema(
                {
                    vol.Optional("path", default=previous.path if previous else ""): str,
                    vol.Optional("client", default=selected): vol.In(pins),
                    vol.Optional("clear", default=False): bool,
                }
            ),
            errors=errors,
        )

    async def async_step_plugins(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Opting in only exposes pinned selections; never start code from a toggle."""
        entry = self._exact_registered_entry()
        if entry is None or migration_blocks_entry_writes(self.hass):
            return self.async_abort(reason="invalid_parent")
        topology = self._panel_topology(entry)
        if topology is None:
            return self.async_abort(reason="invalid_parent")
        if self._plugin_options is None:
            self._plugin_options = dict(entry.options)
        if self._plugin_options != entry.options:
            return self.async_abort(reason="parent_changed")
        enabled = entry.options.get(OPT_PLUGINS_ENABLED) is True
        panels = dict(topology)
        if user_input is None:
            return self.async_show_form(
                step_id="plugins",
                data_schema=vol.Schema(
                    {
                        vol.Required(OPT_PLUGINS_ENABLED, default=enabled): bool,
                        vol.Optional("panel"): vol.In({key: panel.name for key, panel in topology}),
                    }
                ),
            )
        if user_input.get(OPT_PLUGINS_ENABLED) is not enabled:
            if type(user_input.get(OPT_PLUGINS_ENABLED)) is not bool:
                return self.async_abort(reason="invalid_flow_state")
            if enabled:
                async with _fleet_lock(self.hass):
                    try:
                        for panel in panels.values():
                            state = await PluginJournal(self.hass, panel.panel).load()
                            if state.pending or state.active:
                                return self.async_abort(reason="plugin_disable_first")
                    except PluginError:
                        return self.async_abort(reason="plugin_failed")
            if self._plugin_options != entry.options or self._panel_topology(entry) != topology:
                return self.async_abort(reason="parent_changed")
            return self.async_create_entry(
                title="", data={**entry.options, OPT_PLUGINS_ENABLED: not enabled}
            )
        key = user_input.get("panel")
        if not isinstance(key, str) or key not in panels:
            return self.async_abort(reason="plugin_select_panel")
        self._plugin_panel = (key, panels[key])
        return await self.async_step_plugin_action()

    async def async_step_plugin_action(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        entry = self._exact_registered_entry()
        if entry is None or not self._plugin_panel or entry.options != self._plugin_options:
            return self.async_abort(reason="parent_changed")
        if user_input is not None:
            token = user_input.get("action")
            if not isinstance(token, str) or token not in self._plugin_operations:
                return self.async_abort(reason="invalid_flow_state")
            self._plugin_selection = self._plugin_operations[token]
            return await self.async_step_plugin_confirm()
        panel_id, panel = self._plugin_panel
        try:
            state = await PluginJournal(self.hass, panel.panel).load()
        except PluginError:
            return self.async_abort(reason="plugin_failed")
        catalog = configured_plugin_catalog(entry.options)
        labels: dict[str, str] = {}
        dashboard = assignment_for(entry, panel_id)
        clients = kiosk_clients(catalog, panel)
        for operation in choices(catalog, state):
            release = release_for(catalog, operation.target)
            if (
                release
                and release.id == "ha_kiosk"
                and (
                    not dashboard
                    or dashboard.manifest_sha256 != operation.target
                    or operation.target not in clients
                )
            ):
                continue
            label = f"{release.id} {release.version}" if release else state.plugin_id
            token = f"{operation.action}:{operation.target}"
            labels[token] = f"{operation.action.title()} {label}"
            self._plugin_operations[token] = operation
        if not labels:
            return self.async_abort(reason="plugin_unavailable")
        return self.async_show_form(
            step_id="plugin_action",
            data_schema=vol.Schema({vol.Required("action"): vol.In(labels)}),
            description_placeholders={
                "panel": panel.name,
                "current": state.current_version or "-",
                "previous": state.previous_version or "-",
                "status": state.pending or ("active" if state.active else "stock"),
            },
        )

    async def async_step_plugin_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        entry = self._exact_registered_entry()
        operation = self._plugin_selection
        if (
            entry is None
            or not operation
            or not self._plugin_panel
            or self._plugin_task
            or self._plugin_panel not in (self._panel_topology(entry) or ())
            or entry.options != self._plugin_options
            or migration_blocks_entry_writes(self.hass)
        ):
            return self.async_abort(reason="parent_changed")
        panel_id, panel = self._plugin_panel
        catalog = configured_plugin_catalog(entry.options)
        if operation not in choices(catalog, operation.before):
            return self.async_abort(reason="parent_changed")
        release = release_for(catalog, operation.target)
        dashboard = None
        if release and release.id == "ha_kiosk":
            dashboard = assignment_for(entry, panel_id)
            if (
                not dashboard
                or dashboard.manifest_sha256 != operation.target
                or operation.target not in kiosk_clients(catalog, panel)
            ):
                return self.async_abort(reason="parent_changed")
        required = {"confirm": True}
        if dashboard:
            required["share_room"] = True
        if user_input == required and all(value is True for value in user_input.values()):
            manager = getattr(entry, "runtime_data", None)
            if not isinstance(manager, FleetManager):
                return self.async_abort(reason="invalid_parent")

            async def apply() -> str:
                try:
                    result = await manager.async_manage_plugin(
                        panel_id,
                        panel,
                        operation,
                        dashboard=dashboard,
                        room_consent=dashboard is not None,
                    )
                except PluginError:
                    return "plugin_failed"
                return "plugin_stock_restored" if result.recovered else "plugin_complete"

            self._plugin_task = self.hass.async_create_task(
                apply(), "brilliant-mqtt-plugin-operation", eager_start=False
            )
            return await self.async_step_plugin_progress()
        details = "Restore stock ownership before cleanup. Purge also removes preferences."
        if release:
            document = parse_document(release.raw)
            details = json.dumps(
                {
                    key: document[key]
                    for key in (
                        "id",
                        "publisher",
                        "version",
                        "compatibility",
                        "capabilities",
                        "replaces",
                        "conflicts",
                        "ownership",
                        "runtime",
                        "health_profile",
                    )
                },
                indent=2,
            )
            if dashboard:
                details += "\n" + json.dumps(dashboard.renderer_config(), indent=2)
        return self.async_show_form(
            step_id="plugin_confirm",
            data_schema=vol.Schema({vol.Required(key, default=False): bool for key in required}),
            description_placeholders={
                "panel": panel.panel,
                "action": operation.action,
                "plugin": release.id if release else operation.before.plugin_id,
                "pin": operation.target or "stock",
                "details": details,
            },
            errors={"confirm": "invalid_value"} if user_input is not None else {},
        )

    async def async_step_plugin_progress(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        task = self._plugin_task
        if task is None:
            return self.async_abort(reason="invalid_flow_state")
        if not task.done():
            return self.async_show_progress(
                step_id="plugin_progress", progress_action="plugin_change", progress_task=task
            )
        return self.async_show_progress_done(next_step_id="plugin_result")

    async def async_step_plugin_result(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        task = self._plugin_task
        if task is None or not task.done() or task.cancelled():
            return self.async_abort(reason="invalid_flow_state")
        return self.async_abort(reason=task.result())

    async def async_step_mesh_priorities(
        self,
        user_input: dict[str, Any] | None = None,
    ) -> ConfigFlowResult:
        """Defer mesh env mutation until it has a journaled agent rollout."""
        del user_input
        if self._fleet_config() is None:
            return self.async_abort(reason="invalid_parent")
        return self.async_abort(
            reason="mesh_priority_change_requires_agent_rollout",
        )


class BrilliantMqttOptionsFlow(OptionsFlow):
    """Per-panel behavior knobs; read live by the manager (no reload needed)."""

    async def async_step_init(self, user_input: dict[str, Any] | None = None) -> ConfigFlowResult:
        if migration_blocks_entry_writes(self.hass):
            # A legacy-to-fleet migration owns this entry right now.
            return self.async_abort(reason="migration_in_progress")
        if user_input is not None:
            return self.async_create_entry(data=user_input)
        opts = self.config_entry.options
        schema = vol.Schema(
            {
                vol.Required(
                    OPT_AUTO_REPAIR, default=opts.get(OPT_AUTO_REPAIR, DEFAULT_AUTO_REPAIR)
                ): bool,
                vol.Required(
                    OPT_OFFLINE_GRACE_MINUTES,
                    default=opts.get(OPT_OFFLINE_GRACE_MINUTES, DEFAULT_OFFLINE_GRACE_MINUTES),
                ): vol.All(vol.Coerce(int), vol.Range(min=2, max=120)),
                vol.Required(
                    OPT_REPAIR_COOLDOWN_MINUTES,
                    default=opts.get(OPT_REPAIR_COOLDOWN_MINUTES, DEFAULT_REPAIR_COOLDOWN_MINUTES),
                ): vol.All(vol.Coerce(int), vol.Range(min=5, max=1440)),
                vol.Required(
                    OPT_TRUST_HOST_KEY_CHANGES,
                    default=opts.get(OPT_TRUST_HOST_KEY_CHANGES, DEFAULT_TRUST_HOST_KEY_CHANGES),
                ): bool,
            }
        )
        return self.async_show_form(step_id="init", data_schema=schema)
