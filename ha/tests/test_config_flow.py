"""Fleet-first config flow and Add panel subentry flow contracts."""

from __future__ import annotations

import asyncio
import json
import threading
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from shutil import copyfile
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock, patch
from uuid import UUID

import asyncssh
import pytest
import voluptuous as vol
from homeassistant.components.http import ApiConfig
from homeassistant.config_entries import SOURCE_IGNORE, ConfigSubentry
from homeassistant.const import CONF_NAME
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.selector import TextSelector, TextSelectorType
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.brilliant_mqtt import _fleet_lock, config_flow, fleet_manager, panel_ops
from custom_components.brilliant_mqtt.broker import BrokerKind, BrokerProfile
from custom_components.brilliant_mqtt.components import REGISTRY
from custom_components.brilliant_mqtt.const import (
    COMPONENT_BRIDGE,
    COMPONENT_BUS_WATCHDOG,
    COMPONENT_HUE_CA,
    COMPONENT_VOICE,
    COMPONENT_WIFI_WATCHDOG,
    CONF_ALLOW_AARCH64,
    CONF_BROKER_KIND,
    CONF_COMPONENTS,
    CONF_ENTRY_KIND,
    CONF_FEATURE_OVERRIDES,
    CONF_HA_CONTROL_DOMAINS,
    CONF_HA_CONTROL_ENABLED,
    CONF_HA_CONTROL_LABEL,
    CONF_HOST,
    CONF_HOT_POLL_SECONDS,
    CONF_HUE_CA_CERT,
    CONF_IDENTITY_FINGERPRINT,
    CONF_MANAGEMENT_ID,
    CONF_MAX_MIRRORED_ENTITIES,
    CONF_MESH_PRIORITY,
    CONF_MQTT_HOST,
    CONF_MQTT_PASSWORD,
    CONF_MQTT_PORT,
    CONF_MQTT_TLS_CA,
    CONF_MQTT_TLS_ENABLED,
    CONF_MQTT_USERNAME,
    CONF_NEXT_MESH_PRIORITY,
    CONF_PANEL,
    CONF_PROVISIONING_TRANSACTION_ID,
    CONF_RESYNC_SECONDS,
    CONF_ROOM_OVERRIDES,
    CONF_ROOT_PASSWORD,
    CONF_SCENE_ACTIONS,
    CONF_SCENE_PANEL,
    CONF_SCHEMA_VERSION,
    CONF_SSH_HOST_KEY,
    CONF_SSH_USERNAME,
    CONF_VOICE_HA_HOST,
    CONF_VOICE_WAKE_WORD,
    CONFIG_ENTRY_VERSION,
    DEFAULT_HA_CONTROL_DOMAINS,
    DEFAULT_HA_CONTROL_ENABLED,
    DEFAULT_HA_CONTROL_LABEL,
    DEFAULT_MAX_MIRRORED_ENTITIES,
    DEFAULT_VOICE_WAKE_WORD,
    DOMAIN,
    ENTRY_KIND_FLEET,
    ENTRY_KIND_LEGACY_PENDING_CONSOLIDATION,
    FLEET_SCENE_OWNER_UNASSIGNED,
    FLEET_UNIQUE_ID,
    OPT_AUTO_REPAIR,
    OPT_OFFLINE_GRACE_MINUTES,
    OPT_REPAIR_COOLDOWN_MINUTES,
    PANEL_HUE_CA_CERT_FILE,
    SUBENTRY_TYPE_PANEL,
)
from custom_components.brilliant_mqtt.entry_data import (
    EntryDataError,
    FleetConfig,
    FleetPanelStore,
    PanelConfig,
    effective_hue_ca_cert,
)
from custom_components.brilliant_mqtt.errors import OperationError, OperationStage
from custom_components.brilliant_mqtt.fleet_manager import FleetManager
from custom_components.brilliant_mqtt.flow import gateway as flow_gateway
from custom_components.brilliant_mqtt.flow import support as flow_support
from custom_components.brilliant_mqtt.flow.schemas import (
    ADVANCED_SECTION,
    BROKER_MENU_OPTIONS,
    SECRET_UNCHANGED,
)
from custom_components.brilliant_mqtt.flow.support import PROVISIONING_STARTED_CONTEXT
from custom_components.brilliant_mqtt.manager import PanelManager
from custom_components.brilliant_mqtt.panel_health import PanelHealthEvidence
from custom_components.brilliant_mqtt.panel_inspection import (
    PanelCompatibilityError,
    PanelFacts,
)
from custom_components.brilliant_mqtt.panel_provisioner import (
    CanonicalPanelData,
    PanelInstallRequest,
    PanelProvisioningError,
    ProvisionedPanel,
    ProvisioningProgress,
)
from custom_components.brilliant_mqtt.provisioning_journal import (
    ProvisioningJournal,
    RetainedRollback,
)
from custom_components.brilliant_mqtt.shell import HostIdentity, PanelIdentityError, RunResult
from tests.cert_fixtures import (
    ca_pem,
    pem_block,
    private_key_pem,
    truncated_ca_pem,
    unicode_whitespace_variants,
)
from tests.fakes import FakeShell

_PUBLIC_KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIKIykuTed7zNwJwn20eCelcKcHKJ9c/pGFfvulRWazuC"
_FINGERPRINT = "SHA256:JfCon51dCgE/yWGkyroh3Ne+ONLMm6QmHMQnEoPSLx0"
_OTHER_PUBLIC_KEY = (
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIG/koBYdTnHujqIpcXlQkQqzGBoZJ6Y4rm22iGIdAu4B"
)
_OTHER_FINGERPRINT = "SHA256:8mIRtm2GlHfcML0pUZInHQk3nT+hlkTq4k2FGR/Y0KM"
_THIRD_PUBLIC_KEY = (
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIFLOqEG+HLFFAkvglS6WB0dqE/xuFTDmEIFTwEKMj6xI"
)
_THIRD_FINGERPRINT = "SHA256:HvSbMqGcnEU1+Bvnip8Qw0LRDo5dFR0SBrUmf8Haxzs"
_TRANSACTION_ID = UUID("12345678-1234-4abc-8def-1234567890ab")
_SETUP_ID = UUID("87654321-4321-4cba-8fed-ba0987654321")
_BROKER_PASSWORD = "SECRET-mqtt-password"
_ROOT_PASSWORD = "SECRET-root-password"
_CA_PEM = ca_pem("public-ca")

_BROKER_INPUT: dict[str, object] = {
    CONF_MQTT_HOST: "mqtt.iot.example",
    CONF_MQTT_PORT: 1883,
    CONF_MQTT_USERNAME: "brilliant-fleet",
    CONF_MQTT_PASSWORD: _BROKER_PASSWORD,
    ADVANCED_SECTION: {CONF_MQTT_TLS_ENABLED: False},
}
_TLS_BROKER_INPUT: dict[str, object] = {
    **_BROKER_INPUT,
    CONF_MQTT_PORT: 8883,
    ADVANCED_SECTION: {
        CONF_MQTT_TLS_ENABLED: True,
        CONF_MQTT_TLS_CA: _CA_PEM,
    },
}
_PANEL_INPUT = {
    CONF_HOST: "office.iot.example",
    CONF_ROOT_PASSWORD: _ROOT_PASSWORD,
}


@pytest.fixture(autouse=True)
def _close_leftover_subentry_flows(hass: HomeAssistant) -> Iterator[None]:
    """Drop Add panel flows so idle-timeout timers do not outlive a test."""
    yield
    from homeassistant.data_entry_flow import UnknownFlow

    for item in list(hass.config_entries.subentries.async_progress(include_uninitialized=True)):
        flow_id = item.get("flow_id")
        if not isinstance(flow_id, str):
            continue
        try:
            hass.config_entries.subentries.async_abort(flow_id)
        except UnknownFlow:
            continue


@pytest.fixture(autouse=True)
def _prove_config_entry_persistence(monkeypatch: pytest.MonkeyPatch) -> None:
    """HA's test Store is in-memory; focused fleet tests cover real disk polling."""
    monkeypatch.setattr(
        flow_gateway,
        "_async_wait_config_entry_persisted",
        AsyncMock(),
    )


def _identity(*, other: bool = False) -> HostIdentity:
    return HostIdentity(
        _OTHER_PUBLIC_KEY if other else _PUBLIC_KEY,
        _OTHER_FINGERPRINT if other else _FINGERPRINT,
    )


def _facts(identity: HostIdentity | None = None) -> PanelFacts:
    candidate = identity or _identity()
    return PanelFacts(
        fingerprint=candidate.fingerprint,
        hostname="office-panel",
        model="Brilliant Control Development Board",
        architecture="armv7l",
        firmware="v26.07.15.1",
        python_version="3.10.9",
        init_system="systemd 250",
        available_bytes=1_000_000_000,
        available_memory_bytes=128_000_000,
        installed_agent_version=None,
        active_services=(),
        conflicting_services=(),
    )


def _panel_data(
    request: PanelInstallRequest,
    identity: HostIdentity,
) -> CanonicalPanelData:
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
                CONF_COMPONENTS: {
                    COMPONENT_BRIDGE: True,
                    COMPONENT_WIFI_WATCHDOG: True,
                    COMPONENT_BUS_WATCHDOG: True,
                },
                CONF_FEATURE_OVERRIDES: {},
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
                CONF_PROVISIONING_TRANSACTION_ID: str(_TRANSACTION_ID),
            }
        )
    )


def _provisioned(
    request: PanelInstallRequest,
    identity: HostIdentity,
) -> ProvisionedPanel:
    return ProvisionedPanel(
        identity=identity,
        facts=_facts(identity),
        version="0.7.0",
        health=PanelHealthEvidence(
            panel=request.slug,
            agent_version="0.7.0",
            deployment_id=_TRANSACTION_ID.hex,
            state_topic=f"brilliant/{request.slug}/peripheral/state",
            discovery_topic=f"homeassistant/light/{request.slug}/config",
            device_identifier=f"brilliant_panel_{request.slug}",
        ),
        transaction_id=_TRANSACTION_ID,
        setup_id=_SETUP_ID,
        panel_data=_panel_data(request, identity),
    )


class _FakeValidator:
    def __init__(
        self,
        *,
        error: OperationError | None = None,
        gate: asyncio.Event | None = None,
    ) -> None:
        self.error = error
        self.gate = gate
        self.calls: list[BrokerProfile] = []

    async def async_validate(self, profile: BrokerProfile) -> object:
        self.calls.append(profile)
        if self.gate is not None:
            await self.gate.wait()
        if self.error is not None:
            raise self.error
        return object()


class _FakeProvisioner:
    def __init__(
        self,
        identity: HostIdentity,
        *,
        error: BaseException | None = None,
        gate: asyncio.Event | None = None,
        mark_error: Exception | None = None,
        mark_gate: asyncio.Event | None = None,
        recover_error: Exception | None = None,
        recover_gate: asyncio.Event | None = None,
        panel_data_overrides: Mapping[str, object] | None = None,
    ) -> None:
        self.identity = identity
        self.error = error
        self.gate = gate
        self.mark_error = mark_error
        self.mark_gate = mark_gate
        self.recover_error = recover_error
        self.recover_gate = recover_gate
        self.panel_data_overrides = panel_data_overrides
        self.recover_probe: Callable[[], bool] | None = None
        self.recover_calls = 0
        self.recover_probe_results: list[bool] = []
        self.mark_started = asyncio.Event()
        self.recover_started = asyncio.Event()
        self.install_calls: list[tuple[PanelInstallRequest, FleetConfig]] = []
        self.marked_transactions: list[UUID] = []
        self.overrides: list[Mapping[str, object] | None] = []

    async def async_install(
        self,
        request: PanelInstallRequest,
        fleet: FleetConfig,
        progress: Callable[[ProvisioningProgress], Awaitable[None]],
        *,
        release_override: Mapping[str, object] | None = None,
    ) -> ProvisionedPanel:
        del progress
        self.overrides.append(release_override)
        self.install_calls.append((request, fleet))
        if self.gate is not None:
            await self.gate.wait()
        if self.error is not None:
            raise self.error
        provisioned = _provisioned(request, self.identity)
        if self.panel_data_overrides is None:
            return provisioned
        panel_data = {
            **provisioned.panel_data.as_dict(),
            **self.panel_data_overrides,
        }
        return replace(
            provisioned,
            panel_data=CanonicalPanelData(MappingProxyType(panel_data)),
        )

    async def async_mark_pending_config_commit(self, transaction_id: UUID) -> None:
        self.marked_transactions.append(transaction_id)
        self.mark_started.set()
        if self.mark_gate is not None:
            await self.mark_gate.wait()
        if self.mark_error is not None:
            raise self.mark_error

    async def async_recover(self) -> None:
        self.recover_calls += 1
        self.recover_started.set()
        if self.recover_probe is not None:
            self.recover_probe_results.append(self.recover_probe())
        if self.recover_gate is not None:
            await self.recover_gate.wait()
        if self.recover_error is not None:
            raise self.recover_error


def _schema_keys(result: Mapping[str, Any]) -> set[str]:
    schema = result["data_schema"]
    assert isinstance(schema, vol.Schema)
    return {str(marker) for marker in schema.schema}


def _rendered_panel_confirm_description(result: Mapping[str, Any]) -> str:
    """Render panel_confirm copy the way the frontend substitutes placeholders."""
    strings_path = Path(__file__).parents[2] / "custom_components/brilliant_mqtt/strings.json"
    strings = json.loads(strings_path.read_text(encoding="utf-8"))
    template = strings["config_subentries"]["panel"]["step"]["panel_confirm"]["description"]
    assert isinstance(template, str)
    return template.format_map(dict(result["description_placeholders"]))


def _schema_defaults(result: Mapping[str, Any]) -> dict[str, object]:
    schema = result["data_schema"]
    assert isinstance(schema, vol.Schema)
    return {
        str(marker): marker.default()
        for marker in schema.schema
        if marker.default is not vol.UNDEFINED
    }


def _schema_suggested(result: Mapping[str, Any], key: str) -> object:
    """Return the suggested (redisplayed) value Home Assistant would prefill."""
    schema = result["data_schema"]
    assert isinstance(schema, vol.Schema)
    for marker in schema.schema:
        if str(marker) != key:
            continue
        description = getattr(marker, "description", None)
        return description.get("suggested_value") if isinstance(description, Mapping) else None
    raise AssertionError(f"missing schema field: {key}")


def _schema_validator(result: Mapping[str, Any], key: str) -> object:
    schema = result["data_schema"]
    assert isinstance(schema, vol.Schema)
    return next(validator for marker, validator in schema.schema.items() if str(marker) == key)


def _flow_transaction_is_cleared(flow: Any) -> bool:
    return CONF_PROVISIONING_TRANSACTION_ID not in cast(
        Mapping[str, Any],
        flow.context,
    )


@pytest.mark.parametrize(
    ("code", "documentation_slug"),
    (
        ("invalid_broker_profile", "mqtt-broker-profile"),
        ("broker_validation_failed", "mqtt-broker-validation-failed"),
    ),
)
def test_broker_fallback_failure_links_to_mqtt_guide(
    code: str,
    documentation_slug: str,
) -> None:
    placeholders = flow_support._panel_failure(
        code,
        stage="broker_validation",
    ).placeholders()

    assert placeholders == {
        "documentation_slug": documentation_slug,
        "documentation_url": (
            "https://github.com/joyfulhouse/brilliant-mqtt/blob/main/docs/"
            f"install/mqtt-broker.md#{documentation_slug}"
        ),
        "stage": "broker_validation",
        "storage_detail": "",
    }


def _fleet_data(
    *,
    kind: BrokerKind = BrokerKind.EXISTING_BROKER,
    scene_panel: str = "panel-office",
    next_mesh_priority: int = 2,
) -> dict[str, object]:
    return {
        CONF_ENTRY_KIND: ENTRY_KIND_FLEET,
        CONF_BROKER_KIND: kind.value,
        CONF_MQTT_HOST: "mqtt.iot.example",
        CONF_MQTT_PORT: 1883,
        CONF_MQTT_USERNAME: "brilliant-fleet",
        CONF_MQTT_PASSWORD: _BROKER_PASSWORD,
        CONF_MQTT_TLS_ENABLED: False,
        CONF_NEXT_MESH_PRIORITY: next_mesh_priority,
        CONF_HA_CONTROL_ENABLED: DEFAULT_HA_CONTROL_ENABLED,
        CONF_HA_CONTROL_LABEL: DEFAULT_HA_CONTROL_LABEL,
        CONF_ROOM_OVERRIDES: {},
        CONF_HA_CONTROL_DOMAINS: list(DEFAULT_HA_CONTROL_DOMAINS),
        CONF_MAX_MIRRORED_ENTITIES: DEFAULT_MAX_MIRRORED_ENTITIES,
        CONF_SCENE_PANEL: scene_panel,
        CONF_SCENE_ACTIONS: {},
        CONF_SCHEMA_VERSION: CONFIG_ENTRY_VERSION,
    }


def _subentry(
    *,
    slug: str = "office",
    fingerprint: str = _FINGERPRINT,
    public_key: str = _PUBLIC_KEY,
    priority: int = 1,
    subentry_id: str = "panel-office",
    management_id: str | None = None,
    hot_poll_seconds: int | None = None,
    resync_seconds: int | None = None,
) -> ConfigSubentry:
    return ConfigSubentry(
        data=MappingProxyType(
            {
                CONF_IDENTITY_FINGERPRINT: fingerprint,
                CONF_SSH_HOST_KEY: public_key,
                CONF_HOST: f"{slug}.iot.example",
                CONF_SSH_USERNAME: "root",
                CONF_ROOT_PASSWORD: f"{slug}-root-password",
                CONF_NAME: slug.title(),
                CONF_PANEL: slug,
                CONF_MANAGEMENT_ID: management_id or fingerprint,
                CONF_COMPONENTS: {
                    COMPONENT_BRIDGE: True,
                    COMPONENT_WIFI_WATCHDOG: True,
                    COMPONENT_BUS_WATCHDOG: True,
                },
                CONF_FEATURE_OVERRIDES: {},
                CONF_MESH_PRIORITY: priority,
                **(
                    {CONF_HOT_POLL_SECONDS: hot_poll_seconds}
                    if hot_poll_seconds is not None
                    else {}
                ),
                **({CONF_RESYNC_SECONDS: resync_seconds} if resync_seconds is not None else {}),
            }
        ),
        subentry_type=SUBENTRY_TYPE_PANEL,
        title=slug.title(),
        unique_id=fingerprint,
        subentry_id=subentry_id,
    )


def _fleet_entry(
    hass: HomeAssistant,
    *panels: ConfigSubentry,
    kind: BrokerKind = BrokerKind.EXISTING_BROKER,
) -> MockConfigEntry:
    scene_panel = panels[0].subentry_id if panels else FLEET_SCENE_OWNER_UNASSIGNED
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="Brilliant MQTT",
        unique_id=FLEET_UNIQUE_ID,
        version=CONFIG_ENTRY_VERSION,
        data=_fleet_data(
            kind=kind,
            scene_panel=scene_panel,
            next_mesh_priority=len(panels) + 1,
        ),
        subentries_data=[panel.as_dict() for panel in panels],
    )
    entry.add_to_hass(hass)
    return entry


def _legacy_entry(hass: HomeAssistant) -> MockConfigEntry:
    entry = MockConfigEntry(
        domain=DOMAIN,
        title="Legacy Brilliant panel",
        version=CONFIG_ENTRY_VERSION,
        data={
            **_fleet_data(),
            CONF_ENTRY_KIND: ENTRY_KIND_LEGACY_PENDING_CONSOLIDATION,
            CONF_HOST: "office.iot.example",
            CONF_ROOT_PASSWORD: _ROOT_PASSWORD,
            CONF_SSH_HOST_KEY: _PUBLIC_KEY,
            CONF_PANEL: "office",
            CONF_MESH_PRIORITY: 1,
            CONF_SCENE_PANEL: "office",
            CONF_COMPONENTS: {
                COMPONENT_BRIDGE: True,
                COMPONENT_WIFI_WATCHDOG: True,
                COMPONENT_BUS_WATCHDOG: True,
            },
        },
    )
    entry.add_to_hass(hass)
    return entry


async def _start_broker_form(
    hass: HomeAssistant,
    kind: BrokerKind,
) -> dict[str, Any]:
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "user"},
    )
    assert result["type"] is FlowResultType.MENU
    return cast(
        dict[str, Any],
        await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {"next_step_id": kind.value},
        ),
    )


async def _start_fleet_broker_options(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    kind: BrokerKind = BrokerKind.EXISTING_BROKER,
) -> dict[str, Any]:
    result = await hass.config_entries.options.async_init(entry.entry_id)
    result = await hass.config_entries.options.async_configure(
        result["flow_id"],
        {"next_step_id": "broker"},
    )
    assert result["type"] is FlowResultType.MENU
    assert tuple(cast(Iterable[str], result["menu_options"])) == BROKER_MENU_OPTIONS
    return cast(
        dict[str, Any],
        await hass.config_entries.options.async_configure(
            result["flow_id"],
            {"next_step_id": kind.value},
        ),
    )


async def _prepare_fleet_broker_commit(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    *,
    kind: BrokerKind = BrokerKind.EXISTING_BROKER,
    broker_input: dict[str, object] | None = None,
) -> str:
    """Leave one validated fleet broker options flow at its commit boundary."""
    form = await _start_fleet_broker_options(hass, entry, kind)
    validator = _FakeValidator(gate=asyncio.Event())
    submitted = broker_input or {
        **_BROKER_INPUT,
        CONF_MQTT_HOST: "replacement-broker.iot.example",
        CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
    }
    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            submitted,
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    assert validator.gate is not None
    validator.gate.set()
    await _wait_progress_done(hass.config_entries.options, form["flow_id"])
    return cast(str, form["flow_id"])


async def _start_fleet_options_step(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    step_id: str,
) -> dict[str, Any]:
    result = await hass.config_entries.options.async_init(entry.entry_id)
    assert result["type"] is FlowResultType.MENU
    return cast(
        dict[str, Any],
        await hass.config_entries.options.async_configure(
            result["flow_id"],
            {"next_step_id": step_id},
        ),
    )


async def _start_panel_reconfigure_step(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    panel: ConfigSubentry,
    step_id: str,
) -> dict[str, Any]:
    result = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={
            "source": "reconfigure",
            "subentry_id": panel.subentry_id,
        },
    )
    assert result["type"] is FlowResultType.MENU
    return cast(
        dict[str, Any],
        await hass.config_entries.subentries.async_configure(
            result["flow_id"],
            {"next_step_id": step_id},
        ),
    )


async def _submit_broker_create(
    hass: HomeAssistant,
    result: Mapping[str, Any],
    validator: _FakeValidator,
    *,
    broker_input: dict[str, object] | None = None,
    features_input: dict[str, object] | None = None,
) -> dict[str, Any]:
    if validator.gate is None:
        validator.gate = asyncio.Event()
    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.flow.async_configure(
            result["flow_id"],
            broker_input or _BROKER_INPUT,
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    validator.gate.set()
    created = await _drain_progress(hass.config_entries.flow, result["flow_id"])
    if created["type"] is FlowResultType.FORM and created["step_id"] == "fleet_features":
        created = cast(
            dict[str, Any],
            await hass.config_entries.flow.async_configure(
                result["flow_id"],
                features_input or {},
            ),
        )
    return created


async def _submit_broker(
    hass: HomeAssistant,
    result: Mapping[str, Any],
    validator: _FakeValidator,
    *,
    broker_input: dict[str, object] | None = None,
) -> dict[str, Any]:
    """Create the durable fleet and follow HA's chained first-panel subentry flow."""
    created = await _submit_broker_create(
        hass,
        result,
        validator,
        broker_input=broker_input,
    )
    if created["type"] is not FlowResultType.CREATE_ENTRY:
        return created
    _flow_type, flow_id = created["next_flow"]
    return cast(
        dict[str, Any],
        hass.config_entries.subentries.async_get(flow_id),
    )


async def _drain_progress(manager: Any, flow_id: str) -> dict[str, Any]:
    """Finish one HA progress callback without draining unrelated background work."""
    await _wait_progress_done(manager, flow_id)
    return cast(dict[str, Any], await manager.async_configure(flow_id))


async def _wait_progress_done(manager: Any, flow_id: str) -> None:
    """Wait for HA's one-shot progress callback, leaving its next step unconsumed."""
    flow = manager._progress[flow_id]
    task = flow.async_get_progress_task()
    assert task is not None
    done, _pending = await asyncio.wait({task}, timeout=1)
    assert task in done

    async with asyncio.timeout(1):
        while True:
            flow = manager._progress.get(flow_id)
            assert flow is not None
            current = flow.cur_step
            if current is not None and current["type"] is FlowResultType.SHOW_PROGRESS_DONE:
                break
            await asyncio.sleep(0)


async def _start_initial_confirm(
    hass: HomeAssistant,
    *,
    identity: HostIdentity | None = None,
) -> dict[str, Any]:
    candidate = identity or _identity()
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    panel_connect = await _submit_broker(hass, broker, _FakeValidator())
    assert panel_connect["step_id"] == "panel_connect"
    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            return_value=candidate,
        ),
        patch.object(
            flow_gateway,
            "_async_inspect_candidate",
            return_value=_facts(candidate),
        ),
    ):
        return cast(
            dict[str, Any],
            await hass.config_entries.subentries.async_configure(
                panel_connect["flow_id"],
                _PANEL_INPUT,
            ),
        )


async def _start_subentry_confirm(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    *,
    identity: HostIdentity | None = None,
) -> dict[str, Any]:
    candidate = identity or _identity(other=True)
    result = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={"source": "user"},
    )
    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            return_value=candidate,
        ),
        patch.object(
            flow_gateway,
            "_async_inspect_candidate",
            return_value=_facts(candidate),
        ),
    ):
        return cast(
            dict[str, Any],
            await hass.config_entries.subentries.async_configure(
                result["flow_id"],
                _PANEL_INPUT,
            ),
        )


async def test_user_menu_offers_recommended_and_existing_brokers_equally(
    hass: HomeAssistant,
) -> None:
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "user"},
    )

    assert result["type"] is FlowResultType.MENU
    assert result["step_id"] == "user"
    assert tuple(cast(Iterable[str], result["menu_options"])) == BROKER_MENU_OPTIONS


async def test_setup_and_options_reject_addon_internal_broker_host(
    hass: HomeAssistant,
) -> None:
    """Panels cannot resolve Home Assistant's internal add-on DNS name."""
    setup = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    rejected = await hass.config_entries.flow.async_configure(
        setup["flow_id"],
        {**_BROKER_INPUT, CONF_MQTT_HOST: "core-mosquitto"},
    )

    assert rejected["type"] is FlowResultType.FORM
    assert rejected["step_id"] == "broker"
    assert rejected["errors"] == {CONF_MQTT_HOST: "broker_host_not_panel_reachable"}
    placeholders = rejected["description_placeholders"]
    assert placeholders is not None
    description = placeholders["documentation_url"]
    assert isinstance(description, str) and description

    entry = _fleet_entry(hass)
    options = await _start_fleet_broker_options(hass, entry)
    options_rejected = await hass.config_entries.options.async_configure(
        options["flow_id"],
        {
            **_BROKER_INPUT,
            CONF_MQTT_HOST: "127.0.0.1",
            CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
        },
    )

    assert options_rejected["type"] is FlowResultType.FORM
    assert options_rejected["step_id"] == "broker_profile"
    assert options_rejected["errors"] == {CONF_MQTT_HOST: "broker_host_not_panel_reachable"}
    assert entry.data[CONF_MQTT_HOST] == "mqtt.iot.example"


async def test_official_broker_prefills_editable_local_host_and_port(
    hass: HomeAssistant,
) -> None:
    initial = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "user"},
    )
    assert initial["type"] is FlowResultType.MENU
    hass.config.api = ApiConfig(
        local_ip="192.0.2.10",
        host="0.0.0.0",
        port=8123,
        use_ssl=False,
    )
    result = cast(
        dict[str, Any],
        await hass.config_entries.flow.async_configure(
            initial["flow_id"],
            {"next_step_id": BrokerKind.OFFICIAL_MOSQUITTO.value},
        ),
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "broker"
    assert _schema_keys(result) == {
        CONF_MQTT_HOST,
        CONF_MQTT_PORT,
        CONF_MQTT_USERNAME,
        CONF_MQTT_PASSWORD,
        ADVANCED_SECTION,
    }
    defaults = _schema_defaults(result)
    assert defaults[CONF_MQTT_HOST] == "192.0.2.10"
    assert defaults[CONF_MQTT_PORT] == 1883
    validated = result["data_schema"](
        {
            **_BROKER_INPUT,
            CONF_MQTT_HOST: "broker-for-panels.example",
            CONF_MQTT_PORT: 2883,
        }
    )
    assert validated[CONF_MQTT_HOST] == "broker-for-panels.example"
    assert validated[CONF_MQTT_PORT] == 2883


async def test_existing_broker_has_normal_fields_and_shared_advanced_tls(
    hass: HomeAssistant,
) -> None:
    result = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)

    assert _schema_keys(result) == {
        CONF_MQTT_HOST,
        CONF_MQTT_PORT,
        CONF_MQTT_USERNAME,
        CONF_MQTT_PASSWORD,
        ADVANCED_SECTION,
    }
    validated = result["data_schema"](_TLS_BROKER_INPUT)
    assert validated[ADVANCED_SECTION] == {
        CONF_MQTT_TLS_ENABLED: True,
        CONF_MQTT_TLS_CA: _CA_PEM,
    }
    assert result["description_placeholders"]["documentation_url"].endswith(
        "/docs/install/mqtt-broker.md#mqtt-validation"
    )


@pytest.mark.parametrize(
    "kind",
    (BrokerKind.OFFICIAL_MOSQUITTO, BrokerKind.EXISTING_BROKER),
)
async def test_both_broker_choices_use_the_same_normalized_validator(
    hass: HomeAssistant,
    kind: BrokerKind,
) -> None:
    broker = await _start_broker_form(hass, kind)
    validator = _FakeValidator()

    panel_connect = await _submit_broker(
        hass,
        broker,
        validator,
        broker_input=_TLS_BROKER_INPUT,
    )

    assert panel_connect["step_id"] == "panel_connect"
    assert len(validator.calls) == 1
    profile = validator.calls[0]
    assert profile.kind is kind
    assert profile.host == "mqtt.iot.example"
    assert profile.port == 8883
    assert profile.tls_enabled is True
    assert profile.has_custom_ca is True


@pytest.mark.parametrize(
    ("code", "stage", "docs_slug"),
    (
        (
            "ha_mqtt_unavailable",
            OperationStage.HA_MQTT_READY,
            "mqtt-validation",
        ),
        (
            "unsupported_discovery_prefix",
            OperationStage.HA_MQTT_READY,
            "mqtt-discovery-prefix",
        ),
    ),
)
async def test_broker_readiness_failure_preserves_only_nonsecret_input(
    hass: HomeAssistant,
    code: str,
    stage: OperationStage,
    docs_slug: str,
) -> None:
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    validator = _FakeValidator(error=OperationError.for_code(stage, code))

    result = await _submit_broker(
        hass,
        broker,
        validator,
        broker_input=_BROKER_INPUT,
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "broker"
    assert result["errors"] == {"base": code}
    assert result["description_placeholders"]["documentation_slug"] == docs_slug
    assert result["description_placeholders"]["documentation_url"].endswith(
        f"/docs/install/mqtt-broker.md#{docs_slug}"
    )
    defaults = _schema_defaults(result)
    assert defaults[CONF_MQTT_HOST] == "mqtt.iot.example"
    assert defaults[CONF_MQTT_PORT] == 1883
    assert defaults[CONF_MQTT_USERNAME] == "brilliant-fleet"
    assert _BROKER_PASSWORD not in repr(result)
    assert not hass.config_entries.async_entries(DOMAIN)


async def test_broker_field_error_preserves_only_valid_nonsecret_input(
    hass: HomeAssistant,
) -> None:
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    submitted_password = "SECRET-invalid-form-broker-password\n"

    result = await hass.config_entries.flow.async_configure(
        broker["flow_id"],
        {
            **_TLS_BROKER_INPUT,
            CONF_MQTT_PASSWORD: submitted_password,
        },
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "broker"
    assert result["errors"] == {CONF_MQTT_PASSWORD: "invalid_value"}
    defaults = _schema_defaults(result)
    assert defaults[CONF_MQTT_HOST] == "mqtt.iot.example"
    assert defaults[CONF_MQTT_PORT] == 8883
    assert defaults[CONF_MQTT_USERNAME] == "brilliant-fleet"
    assert defaults[ADVANCED_SECTION] == {
        CONF_MQTT_TLS_ENABLED: True,
        CONF_MQTT_TLS_CA: _CA_PEM,
    }
    assert submitted_password not in repr(result)
    assert CONF_MQTT_PASSWORD not in defaults
    assert not hass.config_entries.async_entries(DOMAIN)


async def test_broker_field_error_clears_stale_validation_failure_help(
    hass: HomeAssistant,
) -> None:
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    failure = await _submit_broker(
        hass,
        broker,
        _FakeValidator(
            error=OperationError.for_code(
                OperationStage.HA_MQTT_READY,
                "unsupported_discovery_prefix",
            )
        ),
    )
    assert failure["errors"] == {"base": "unsupported_discovery_prefix"}

    result = await hass.config_entries.flow.async_configure(
        failure["flow_id"],
        {
            **_BROKER_INPUT,
            CONF_MQTT_PASSWORD: "SECRET-invalid-retry-password\n",
        },
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {CONF_MQTT_PASSWORD: "invalid_value"}
    assert result["description_placeholders"] == {
        "documentation_url": (
            "https://github.com/joyfulhouse/brilliant-mqtt/blob/main/"
            "docs/install/mqtt-broker.md#mqtt-validation"
        )
    }


@pytest.mark.parametrize("kind", list(BrokerKind))
@pytest.mark.parametrize("options", [False, True], ids=["setup", "options"])
async def test_immediate_mqtt_failure_does_not_replay_broker_submission(
    hass: HomeAssistant,
    kind: BrokerKind,
    options: bool,
) -> None:
    """Missing HA MQTT fails before the validator's first suspension."""
    if options:
        form = await _start_fleet_broker_options(hass, _fleet_entry(hass), kind)
    else:
        form = await _start_broker_form(hass, kind)
    manager = hass.config_entries.options if options else hass.config_entries.flow

    # Stop a synchronous retry before it can starve even an asyncio timeout.
    with patch.object(
        flow_gateway,
        "_broker_validator",
        side_effect=[flow_gateway._broker_validator(hass), AssertionError("broker form replayed")],
    ) as factory:
        progress = await manager.async_configure(form["flow_id"], _BROKER_INPUT)
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        result = await _drain_progress(manager, form["flow_id"])

    factory.assert_called_once_with(hass)
    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == form["step_id"]
    assert result["errors"] == {"base": "ha_mqtt_unavailable"}
    assert _BROKER_PASSWORD not in repr(result)


async def test_broker_progress_task_cannot_be_double_submitted(
    hass: HomeAssistant,
) -> None:
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    gate = asyncio.Event()
    validator = _FakeValidator(gate=gate)
    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        first = await hass.config_entries.flow.async_configure(
            broker["flow_id"],
            _BROKER_INPUT,
        )
        second = await hass.config_entries.flow.async_configure(
            broker["flow_id"],
            _BROKER_INPUT,
        )

    assert first["type"] is FlowResultType.SHOW_PROGRESS
    assert second["type"] is FlowResultType.SHOW_PROGRESS
    gate.set()
    result = await _drain_progress(hass.config_entries.flow, broker["flow_id"])
    assert len(validator.calls) == 1
    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "fleet_features"
    result = cast(
        dict[str, Any],
        await hass.config_entries.flow.async_configure(broker["flow_id"], {}),
    )
    assert result["type"] is FlowResultType.CREATE_ENTRY
    _flow_type, flow_id = result["next_flow"]
    assert hass.config_entries.subentries.async_get(flow_id)["step_id"] == "panel_connect"


async def test_broker_validation_creates_durable_empty_fleet_and_chains_first_panel(
    hass: HomeAssistant,
) -> None:
    """The fleet owner exists before the first panel flow can touch a controller."""
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    identity_fetch = AsyncMock()
    persistence_calls: list[str] = []

    async def setup_entry(_hass: HomeAssistant, entry: Any) -> bool:
        entry.runtime_data = AsyncMock()
        return True

    async def prove_persistence(
        _hass: HomeAssistant,
        entry: Any,
        *,
        subentry_id: str | None = None,
    ) -> None:
        assert subentry_id is None
        assert entry.subentries == {}
        persistence_calls.append(entry.entry_id)

    with (
        patch(
            "custom_components.brilliant_mqtt.async_setup_entry",
            new=AsyncMock(side_effect=setup_entry),
        ),
        patch.object(
            flow_gateway,
            "_async_wait_config_entry_persisted",
            side_effect=prove_persistence,
        ),
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            identity_fetch,
        ),
    ):
        result = await _submit_broker_create(hass, broker, _FakeValidator())

    assert result["type"] is FlowResultType.CREATE_ENTRY
    entry = result["result"]
    assert entry.unique_id == FLEET_UNIQUE_ID
    assert entry.data[CONF_ENTRY_KIND] == ENTRY_KIND_FLEET
    assert entry.data[CONF_NEXT_MESH_PRIORITY] == 1
    assert entry.data[CONF_HA_CONTROL_ENABLED] is False
    assert entry.data[CONF_SCENE_PANEL] == "__unassigned__"
    assert entry.subentries == {}
    assert persistence_calls == [entry.entry_id]
    assert result["next_flow"][0].value == "config_subentries_flow"
    subentry_flow = hass.config_entries.subentries.async_get(result["next_flow"][1])
    assert subentry_flow["step_id"] == "panel_connect"
    identity_fetch.assert_not_awaited()


async def test_initial_flow_collects_ha_control_on_its_own_features_step(
    hass: HomeAssistant,
) -> None:
    """Broker credentials and fleet features are separate pre-panel steps."""
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    assert CONF_HA_CONTROL_ENABLED not in _schema_keys(broker)

    created = await _submit_broker_create(
        hass,
        broker,
        _FakeValidator(),
        features_input={CONF_HA_CONTROL_ENABLED: True},
    )

    assert created["type"] is FlowResultType.CREATE_ENTRY
    entry = created["result"]
    assert entry.data[CONF_HA_CONTROL_ENABLED] is True
    _flow_type, flow_id = created["next_flow"]
    assert hass.config_entries.subentries.async_get(flow_id)["step_id"] == "panel_connect"


async def test_initial_features_step_defaults_ha_control_off(
    hass: HomeAssistant,
) -> None:
    """Submitting the features step with defaults keeps HA control disabled."""
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)

    created = await _submit_broker_create(hass, broker, _FakeValidator())

    assert created["type"] is FlowResultType.CREATE_ENTRY
    assert created["result"].data[CONF_HA_CONTROL_ENABLED] is False


async def test_created_fleet_mutation_blocks_persistence_and_first_panel_chain(
    hass: HomeAssistant,
) -> None:
    """A create/callback race cannot turn a mutated owner into onboarding authority."""
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    original = config_flow.BrilliantMqttConfigFlow.async_on_create_entry
    persisted = AsyncMock()
    start_subentry = AsyncMock(
        return_value={
            "type": FlowResultType.ABORT,
            "reason": "test-blocked",
        }
    )

    async def mutate_before_callback(
        flow: config_flow.BrilliantMqttConfigFlow,
        result: Any,
    ) -> Any:
        entry = result["result"]
        assert hass.config_entries.async_update_entry(
            entry,
            data={**entry.data, CONF_NEXT_MESH_PRIORITY: 2},
        )
        return await original(flow, result)

    with (
        patch.object(
            config_flow.BrilliantMqttConfigFlow,
            "async_on_create_entry",
            new=mutate_before_callback,
        ),
        patch.object(
            flow_gateway,
            "_async_wait_config_entry_persisted",
            persisted,
        ),
        patch.object(
            hass.config_entries.subentries,
            "async_init",
            start_subentry,
        ),
    ):
        result = await _submit_broker_create(hass, broker, _FakeValidator())

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert "next_flow" not in result
    persisted.assert_not_awaited()
    start_subentry.assert_not_awaited()
    entry = result["result"]
    issue = ir.async_get(hass).async_get_issue(
        DOMAIN,
        f"fleet_storage_{entry.entry_id}",
    )
    assert issue is not None
    assert issue.translation_placeholders == {
        "panel": "Brilliant MQTT fleet",
        "reason": (
            "Home Assistant could not confirm the Brilliant MQTT fleet in durable storage. "
            "Retry Add panel after storage is available."
        ),
    }


async def test_unproven_fleet_storage_keeps_empty_entry_and_one_redacted_repair(
    hass: HomeAssistant,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failed durability proof never starts panel work or exposes raw disk errors."""
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    secret = "SECRET-storage-backend-detail"
    start_subentry = AsyncMock()

    with (
        patch.object(
            flow_gateway,
            "_async_wait_config_entry_persisted",
            side_effect=OSError(secret),
        ),
        patch.object(
            hass.config_entries.subentries,
            "async_init",
            start_subentry,
        ),
    ):
        result = await _submit_broker_create(hass, broker, _FakeValidator())

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert "next_flow" not in result
    entry = result["result"]
    assert entry.subentries == {}
    start_subentry.assert_not_awaited()
    issue = ir.async_get(hass).async_get_issue(
        DOMAIN,
        f"fleet_storage_{entry.entry_id}",
    )
    assert issue is not None
    assert issue.translation_key == "needs_attention"
    assert issue.translation_placeholders == {
        "panel": "Brilliant MQTT fleet",
        "reason": (
            "Home Assistant could not confirm the Brilliant MQTT fleet in durable storage. "
            "Retry Add panel after storage is available."
        ),
    }
    assert secret not in repr(issue)
    assert secret not in caplog.text

    confirm = await _start_subentry_confirm(hass, entry)
    provisioner = _FakeProvisioner(_identity(), gate=asyncio.Event())
    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Office"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        assert (
            ir.async_get(hass).async_get_issue(
                DOMAIN,
                f"fleet_storage_{entry.entry_id}",
            )
            is None
        )
        hass.config_entries.subentries.async_abort(confirm["flow_id"])
        await hass.async_block_till_done()


async def test_panel_confirm_storage_failure_is_fixed_redacted_and_write_free(
    hass: HomeAssistant,
) -> None:
    """Exact parent persistence is required before provisioner or panel writes."""
    entry = _fleet_entry(hass)
    confirm = await _start_subentry_confirm(hass, entry)
    get_provisioner = AsyncMock()
    secret = "SECRET-storage-read-error"

    with (
        patch.object(
            flow_gateway,
            "_async_wait_config_entry_persisted",
            side_effect=OSError(secret),
        ),
        patch.object(
            flow_gateway,
            "_get_panel_provisioner",
            get_provisioner,
        ),
    ):
        result = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Office"},
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_confirm"
    assert result["errors"] == {"base": "config_entry_storage_unavailable"}
    placeholders = result["description_placeholders"]
    assert placeholders is not None
    assert placeholders["stage"] == "storage"
    assert secret not in repr(result)
    assert entry.subentries == {}
    get_provisioner.assert_not_called()


async def test_panel_connect_fetches_identity_before_password_authentication(
    hass: HomeAssistant,
) -> None:
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    panel_connect = await _submit_broker(hass, broker, _FakeValidator())
    events: list[str] = []
    shell: Any = AsyncMock()
    shell.pinned_host_key.return_value = _PUBLIC_KEY

    async def fetch(host: str, port: int = 22) -> HostIdentity:
        del host, port
        events.append("identity")
        return _identity()

    def shell_factory(host: str, password: str, pinned_key: str) -> Any:
        assert host == "office.iot.example"
        assert password == _ROOT_PASSWORD
        assert pinned_key == _PUBLIC_KEY
        events.append("authenticated_shell")
        return shell

    async def inspect(
        candidate_shell: Any,
        identity: HostIdentity,
        *,
        allow_aarch64: bool = False,
    ) -> PanelFacts:
        assert candidate_shell is shell
        assert allow_aarch64 is False
        assert identity == _identity()
        events.append("inspection")
        return _facts(identity)

    with (
        patch.object(flow_gateway, "async_fetch_host_identity", side_effect=fetch),
        patch.object(flow_gateway, "FleetAsyncsshShell", side_effect=shell_factory),
        patch.object(flow_gateway, "async_inspect_panel", side_effect=inspect),
    ):
        result = await hass.config_entries.subentries.async_configure(
            panel_connect["flow_id"],
            _PANEL_INPUT,
        )

    assert events == ["identity", "authenticated_shell", "inspection"]
    shell.connect.assert_awaited_once_with()
    shell.close.assert_awaited_once_with()
    assert result["step_id"] == "panel_confirm"


async def test_panel_inspection_preserves_cancellation_while_closing(
    hass: HomeAssistant,
) -> None:
    shell: Any = AsyncMock()
    close_started = asyncio.Event()
    release_close = asyncio.Event()
    close_finished = asyncio.Event()

    async def close() -> None:
        close_started.set()
        await release_close.wait()
        close_finished.set()

    shell.close.side_effect = close
    with (
        patch.object(flow_gateway, "FleetAsyncsshShell", return_value=shell),
        patch.object(
            flow_gateway,
            "async_inspect_panel",
            side_effect=OSError("inspection failed"),
        ),
    ):
        task = asyncio.create_task(
            flow_gateway._async_inspect_candidate(
                hass,
                "office.iot.example",
                _ROOT_PASSWORD,
                _identity(),
            )
        )
        await asyncio.wait_for(close_started.wait(), timeout=1)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        assert not close_finished.is_set()
        release_close.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert close_finished.is_set()


async def test_panel_confirm_shows_allowlisted_facts_and_only_name_is_editable(
    hass: HomeAssistant,
) -> None:
    result = await _start_initial_confirm(hass)

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_confirm"
    assert _schema_keys(result) == {CONF_NAME}
    assert _schema_defaults(result)[CONF_NAME] == "Office Panel"
    assert result["description_placeholders"] == {
        "release_override_notice": "",
        "fingerprint": _FINGERPRINT,
        "hostname": "office-panel",
        "model": "Brilliant Control Development Board",
        "architecture": "armv7l",
        "firmware": "v26.07.15.1",
        "python_version": "3.10.9",
        "init_system": "systemd 250",
        "available_bytes": "1000000000",
        "available_memory_bytes": "128000000",
        "installed_agent_version": "not_installed",
        "active_services": "none",
        "conflicting_services": "none",
        "documentation_url": (
            "https://github.com/joyfulhouse/brilliant-mqtt/blob/main/"
            "docs/ha-integration.md#panel-onboarding-errors"
        ),
    }
    # Refs #226: without an identity refusal there is no binding to show, so the
    # copy must not end in an empty "Release override binding ...:" label.
    rendered = _rendered_panel_confirm_description(result)
    assert "override" not in rendered.casefold()
    documentation_url = result["description_placeholders"]["documentation_url"]
    assert rendered.endswith(f"[Open troubleshooting]({documentation_url})")
    assert _ROOT_PASSWORD not in repr(result)
    assert _BROKER_PASSWORD not in repr(result)


@pytest.mark.parametrize(
    "panel_override",
    (
        {
            CONF_COMPONENTS: {
                COMPONENT_BRIDGE: True,
                COMPONENT_WIFI_WATCHDOG: False,
                COMPONENT_BUS_WATCHDOG: True,
            }
        },
        {CONF_FEATURE_OVERRIDES: {"unexpected": True}},
    ),
    ids=("components", "feature-overrides"),
)
def test_canonical_handoff_rejects_component_or_override_mismatch(
    panel_override: dict[str, object],
) -> None:
    identity = _identity()
    request = PanelInstallRequest(
        host="office.iot.example",
        ssh_username="root",
        root_password=_ROOT_PASSWORD,
        display_name="Office",
        slug="office",
        mesh_priority=1,
        selected_components=(
            COMPONENT_BRIDGE,
            COMPONENT_WIFI_WATCHDOG,
            COMPONENT_BUS_WATCHDOG,
        ),
        feature_overrides=MappingProxyType({}),
    )
    provisioned = _provisioned(request, identity)
    assert flow_support._provisioned_matches_request(
        provisioned,
        request,
        identity,
    )
    mismatched_data = {**provisioned.panel_data.as_dict(), **panel_override}
    mismatched = replace(
        provisioned,
        panel_data=CanonicalPanelData(MappingProxyType(mismatched_data)),
    )

    assert not flow_support._provisioned_matches_request(
        mismatched,
        request,
        identity,
    )


@pytest.mark.parametrize(
    "panel_override",
    (
        {CONF_HOT_POLL_SECONDS: 6},
        {CONF_RESYNC_SECONDS: 901},
    ),
    ids=("hot-poll", "resync"),
)
def test_canonical_handoff_requires_exact_agent_cadences(
    panel_override: dict[str, object],
) -> None:
    identity = _identity()
    request = PanelInstallRequest(
        host="office.iot.example",
        ssh_username="root",
        root_password=_ROOT_PASSWORD,
        display_name="Office",
        slug="office",
        mesh_priority=1,
        selected_components=(
            COMPONENT_BRIDGE,
            COMPONENT_WIFI_WATCHDOG,
            COMPONENT_BUS_WATCHDOG,
        ),
        feature_overrides=MappingProxyType({}),
        hot_poll_seconds=5,
        resync_seconds=900,
    )
    provisioned = _provisioned(request, identity)

    assert flow_support._provisioned_matches_request(
        provisioned,
        request,
        identity,
    )

    mismatched = replace(
        provisioned,
        panel_data=CanonicalPanelData(
            MappingProxyType(
                {
                    **provisioned.panel_data.as_dict(),
                    **panel_override,
                }
            )
        ),
    )
    assert not flow_support._provisioned_matches_request(
        mismatched,
        request,
        identity,
    )


async def test_panel_connect_error_is_redacted_and_creates_nothing(
    hass: HomeAssistant,
) -> None:
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    panel_connect = await _submit_broker(hass, broker, _FakeValidator())

    with patch.object(
        flow_gateway,
        "async_fetch_host_identity",
        side_effect=OSError(_ROOT_PASSWORD),
    ):
        result = await hass.config_entries.subentries.async_configure(
            panel_connect["flow_id"],
            _PANEL_INPUT,
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_connect"
    assert result["errors"] == {"base": "cannot_connect"}
    assert _ROOT_PASSWORD not in repr(result)
    assert _BROKER_PASSWORD not in repr(result)
    entries = hass.config_entries.async_entries(DOMAIN)
    assert len(entries) == 1
    assert entries[0].subentries == {}


async def test_panel_field_error_preserves_only_valid_host(
    hass: HomeAssistant,
) -> None:
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    panel_connect = await _submit_broker(hass, broker, _FakeValidator())
    submitted_password = "SECRET-invalid-panel-password\n"

    result = await hass.config_entries.subentries.async_configure(
        panel_connect["flow_id"],
        {
            CONF_HOST: "office.iot.example",
            CONF_ROOT_PASSWORD: submitted_password,
        },
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_connect"
    assert result["errors"] == {CONF_ROOT_PASSWORD: "invalid_value"}
    assert _schema_defaults(result) == {CONF_HOST: "office.iot.example"}
    assert submitted_password not in repr(result)
    assert CONF_ROOT_PASSWORD not in _schema_defaults(result)
    entries = hass.config_entries.async_entries(DOMAIN)
    assert len(entries) == 1
    assert entries[0].subentries == {}


async def test_panel_identity_error_uses_translated_stable_code(
    hass: HomeAssistant,
) -> None:
    """Identity-first connection failures retain their actionable code."""
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    panel_connect = await _submit_broker(hass, broker, _FakeValidator())

    with patch.object(
        flow_gateway,
        "async_fetch_host_identity",
        side_effect=PanelIdentityError("host_unreachable"),
    ):
        result = await hass.config_entries.subentries.async_configure(
            panel_connect["flow_id"],
            _PANEL_INPUT,
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_connect"
    assert result["errors"] == {"base": "host_unreachable"}
    placeholders = result["description_placeholders"]
    assert placeholders is not None
    assert placeholders["documentation_slug"] == "panel-host-unreachable"
    assert placeholders["documentation_url"].endswith(
        "/docs/ha-integration.md#panel-onboarding-errors"
    )
    assert _ROOT_PASSWORD not in repr(result)


async def test_panel_compatibility_error_uses_stable_code_without_secret(
    hass: HomeAssistant,
) -> None:
    broker = await _start_broker_form(hass, BrokerKind.EXISTING_BROKER)
    panel_connect = await _submit_broker(hass, broker, _FakeValidator())

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            return_value=_identity(),
        ),
        patch.object(
            flow_gateway,
            "_async_inspect_candidate",
            side_effect=PanelCompatibilityError("insufficient_memory"),
        ),
    ):
        result = await hass.config_entries.subentries.async_configure(
            panel_connect["flow_id"],
            _PANEL_INPUT,
        )

    assert result["errors"] == {"base": "insufficient_memory"}
    placeholders = result["description_placeholders"]
    assert placeholders is not None
    assert placeholders["documentation_slug"] == "panel-insufficient-memory"
    assert _ROOT_PASSWORD not in repr(result)


async def test_first_panel_progress_cannot_double_submit_and_creates_subentry(
    hass: HomeAssistant,
) -> None:
    confirm = await _start_initial_confirm(hass)
    gate = asyncio.Event()
    mark_gate = asyncio.Event()
    provisioner = _FakeProvisioner(
        _identity(),
        gate=gate,
        mark_gate=mark_gate,
    )
    captured: list[dict[str, Any]] = []
    original_finish = hass.config_entries.subentries.async_finish_flow

    async def capture_finish(
        flow: Any,
        result: Any,
    ) -> Any:
        captured.append(dict(result))
        return await original_finish(flow, result)

    with (
        patch.object(
            flow_gateway,
            "_get_panel_provisioner",
            return_value=provisioner,
        ) as get_provisioner,
        patch.object(
            hass.config_entries.subentries,
            "async_finish_flow",
            side_effect=capture_finish,
        ),
    ):
        first = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Office"},
        )
        second = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Ignored duplicate submission"},
        )
        assert first["type"] is FlowResultType.SHOW_PROGRESS
        assert second["type"] is FlowResultType.SHOW_PROGRESS
        assert len(provisioner.install_calls) == 1

        gate.set()
        await asyncio.wait_for(provisioner.mark_started.wait(), timeout=1)
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        context = cast(Mapping[str, Any], active_flow.context)
        assert context[CONF_PROVISIONING_TRANSACTION_ID] == str(_TRANSACTION_ID)
        mark_gate.set()
        await _drain_progress(hass.config_entries.subentries, confirm["flow_id"])
        await hass.async_block_till_done()

    get_provisioner.assert_called_once_with(
        hass,
        expected_identity=_identity(),
    )
    assert provisioner.marked_transactions == [_TRANSACTION_ID]
    assert provisioner.recover_calls == 0
    assert provisioner.recover_probe_results == []
    create_result = next(
        result for result in captured if result["type"] is FlowResultType.CREATE_ENTRY
    )
    assert create_result["title"] == "Office"
    assert create_result["unique_id"] == _FINGERPRINT
    assert create_result["data"][CONF_PROVISIONING_TRANSACTION_ID] == str(_TRANSACTION_ID)
    entries = hass.config_entries.async_entries(DOMAIN)
    assert len(entries) == 1
    assert entries[0].data[CONF_NEXT_MESH_PRIORITY] == 1
    assert entries[0].data[CONF_SCENE_PANEL] == "__unassigned__"
    assert len(entries[0].subentries) == 1


async def test_unactivated_discard_logs_unexpected_errors_without_secrets(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    retained = replace(
        await _restored_ownerless_record(hass),
        state="armed",
        recovery_deployment_id=None,
    )
    monkeypatch.setattr(
        ProvisioningJournal, "async_retained_records", AsyncMock(return_value=(retained,))
    )
    entry = _fleet_entry(hass)
    result = await _start_subentry_confirm(hass, entry, identity=_identity())
    assert result["step_id"] == "panel_discard_unactivated"
    caplog.set_level("WARNING")
    provisioner = SimpleNamespace(
        async_discard_unactivated_ownerless_baseline=AsyncMock(
            side_effect=RuntimeError(f"discard crashed {_ROOT_PASSWORD}")
        )
    )

    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        failed = await hass.config_entries.subentries.async_configure(
            result["flow_id"],
            {"confirm_discard": True},
        )

    assert failed["type"] is FlowResultType.FORM
    assert failed["step_id"] == "panel_connect"
    assert failed["errors"] == {"base": "unactivated_baseline_not_proven"}
    placeholders = failed["description_placeholders"]
    assert isinstance(placeholders, Mapping)
    detail = placeholders["storage_detail"]
    assert "RuntimeError" in detail
    assert _ROOT_PASSWORD not in detail
    assert _ROOT_PASSWORD not in caplog.text
    assert "Traceback" in caplog.text
    assert "Unactivated baseline discard failed unexpectedly" in caplog.text


@pytest.mark.parametrize("code", ("journal_failed", "baseline_retained_finalize_first"))
async def test_journal_failure_routes_retry_through_retained_recovery(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    code: str,
) -> None:
    confirm = await _start_initial_confirm(hass)
    reason = "OSError: disk-[redacted]"
    provisioner = _FakeProvisioner(
        _identity(),
        error=PanelProvisioningError(code, storage_reason=reason),
        gate=asyncio.Event(),
    )

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        result = cast(
            dict[str, Any],
            await hass.config_entries.subentries.async_configure(
                confirm["flow_id"],
                {CONF_NAME: "Office"},
            ),
        )
        assert result["type"] is FlowResultType.SHOW_PROGRESS
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_connect"
    assert result["errors"] == {"base": code}
    assert result["description_placeholders"]["storage_detail"] == f" Storage reported: {reason}"
    assert _ROOT_PASSWORD not in repr(result)
    retained = replace(
        await _restored_ownerless_record(hass), state="armed", recovery_deployment_id=None
    )
    monkeypatch.setattr(
        ProvisioningJournal, "async_retained_records", AsyncMock(return_value=(retained,))
    )
    with (
        patch.object(flow_gateway, "async_fetch_host_identity", return_value=_identity()),
        patch.object(flow_gateway, "_async_inspect_candidate", return_value=_facts(_identity())),
    ):
        retry = await hass.config_entries.subentries.async_configure(
            result["flow_id"], _PANEL_INPUT
        )
    assert retry["step_id"] == "panel_discard_unactivated"
    assert len(provisioner.install_calls) == 1


async def test_first_panel_provision_failure_returns_to_confirm_without_secret_leak(
    hass: HomeAssistant,
) -> None:
    confirm = await _start_initial_confirm(hass)
    provisioner = _FakeProvisioner(
        _identity(),
        error=PanelProvisioningError("stage_failed"),
        gate=asyncio.Event(),
    )

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        result = cast(
            dict[str, Any],
            await hass.config_entries.subentries.async_configure(
                confirm["flow_id"],
                {CONF_NAME: "Office"},
            ),
        )
        assert result["type"] is FlowResultType.SHOW_PROGRESS
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_confirm"
    assert result["errors"] == {"base": "stage_failed"}
    assert result["description_placeholders"]["documentation_slug"] == ("panel-stage-failed")
    assert result["description_placeholders"]["storage_detail"] == ""
    assert _ROOT_PASSWORD not in repr(result)
    assert _BROKER_PASSWORD not in repr(result)
    entries = hass.config_entries.async_entries(DOMAIN)
    assert len(entries) == 1
    assert entries[0].subentries == {}


async def test_add_panel_refusal_is_recorded_for_diagnostics(
    hass: HomeAssistant,
) -> None:
    """#226: the last Add-panel refusal, with its unsettled unit, reaches diagnostics."""
    from custom_components.brilliant_mqtt.add_panel_status import (
        AddPanelFailure,
        last_add_panel_failure,
    )
    from custom_components.brilliant_mqtt.panel_ops import UnsettledService

    service = UnsettledService("bridge", "activating", "auto-restart")
    confirm = await _start_initial_confirm(hass)
    provisioner = _FakeProvisioner(
        _identity(),
        error=PanelProvisioningError("snapshot_probe_failed", service_state=service),
        gate=asyncio.Event(),
    )
    assert last_add_panel_failure(hass) is None

    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        result = cast(
            dict[str, Any],
            await hass.config_entries.subentries.async_configure(
                confirm["flow_id"], {CONF_NAME: "Office"}
            ),
        )
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(hass.config_entries.subentries, confirm["flow_id"])

    assert result["errors"] == {"base": "snapshot_probe_failed"}
    assert last_add_panel_failure(hass) == AddPanelFailure("snapshot_probe_failed", service)


async def test_add_panel_refusal_records_snapshot_probe_detail_for_diagnostics(
    hass: HomeAssistant,
) -> None:
    """#406: fresh onboarding refusal preserves bounded snapshot probe detail."""
    from custom_components.brilliant_mqtt.add_panel_status import (
        AddPanelFailure,
        last_add_panel_failure,
    )
    from custom_components.brilliant_mqtt.panel_ops import SnapshotProbeDetail

    detail = SnapshotProbeDetail(step="layout", exit_status=45, reason="systemctl_show_failed")
    confirm = await _start_initial_confirm(hass)
    provisioner = _FakeProvisioner(
        _identity(),
        error=PanelProvisioningError("snapshot_probe_failed", probe_detail=detail),
        gate=asyncio.Event(),
    )

    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        await hass.config_entries.subentries.async_configure(
            confirm["flow_id"], {CONF_NAME: "Office"}
        )
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(hass.config_entries.subentries, confirm["flow_id"])

    assert result["errors"] == {"base": "snapshot_probe_failed"}
    assert last_add_panel_failure(hass) == AddPanelFailure("snapshot_probe_failed", None, detail)


@pytest.mark.parametrize("unchanged", [False, True])
async def test_onboarding_identity_outcome_requires_explicit_override(
    hass: HomeAssistant,
    unchanged: bool,
) -> None:
    confirm = await _start_initial_confirm(hass)
    binding = {"panel": "office", "transaction": "c" * 32, "incumbent": {}, "candidate": {}}
    provisioner = _FakeProvisioner(
        _identity(),
        gate=asyncio.Event(),
        error=PanelProvisioningError(
            "release_unchanged" if unchanged else "release_identity_blocked",
            release_override=None if unchanged else binding,
        ),
    )
    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        await hass.config_entries.subentries.async_configure(
            confirm["flow_id"], {CONF_NAME: "Office"}
        )
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(hass.config_entries.subentries, confirm["flow_id"])
        if unchanged:
            assert result["type"] is FlowResultType.ABORT
            assert result["reason"] == "release_unchanged"
            assert provisioner.marked_transactions == []
        else:
            assert "release_override" in _schema_keys(result)
            notice = result["description_placeholders"]["release_override_notice"]
            label = " Release override binding (only after identity refusal): "
            assert notice.startswith(label)
            assert json.loads(notice.removeprefix(label)) == binding
            assert _rendered_panel_confirm_description(result).endswith(notice)
            assert provisioner.overrides == [None]
            provisioner.error = None
            provisioner.gate.clear()
            await hass.config_entries.subentries.async_configure(
                confirm["flow_id"],
                {CONF_NAME: "Office", "release_override": binding},
            )
            provisioner.gate.set()
            await _drain_progress(hass.config_entries.subentries, confirm["flow_id"])
            assert provisioner.overrides == [None, binding]


async def test_first_panel_mark_pending_failure_clears_flow_transaction(
    hass: HomeAssistant,
) -> None:
    confirm = await _start_initial_confirm(hass)
    provisioner = _FakeProvisioner(
        _identity(),
        gate=asyncio.Event(),
        mark_error=OSError(_ROOT_PASSWORD),
    )

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Office"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        provisioner.recover_probe = lambda: _flow_transaction_is_cleared(active_flow)
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_confirm"
    assert result["errors"] == {"base": "provisioning_failed"}
    assert CONF_PROVISIONING_TRANSACTION_ID not in active_flow.context
    assert provisioner.recover_calls == 1
    assert provisioner.recover_probe_results == [True]
    assert _ROOT_PASSWORD not in repr(result)
    entries = hass.config_entries.async_entries(DOMAIN)
    assert len(entries) == 1
    assert entries[0].subentries == {}


async def test_mark_pending_cancellation_drains_recovery_then_propagates(
    hass: HomeAssistant,
) -> None:
    confirm = await _start_initial_confirm(hass)
    recover_gate = asyncio.Event()
    provisioner = _FakeProvisioner(
        _identity(),
        gate=asyncio.Event(),
        mark_gate=asyncio.Event(),
        recover_gate=recover_gate,
    )

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Office"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        task = active_flow.async_get_progress_task()
        assert task is not None
        provisioner.recover_probe = lambda: _flow_transaction_is_cleared(active_flow)
        assert provisioner.gate is not None
        provisioner.gate.set()
        await asyncio.wait_for(provisioner.mark_started.wait(), timeout=1)

        task.cancel()
        await asyncio.wait_for(provisioner.recover_started.wait(), timeout=1)
        assert not task.done()
        hass.config_entries.subentries.async_abort(confirm["flow_id"])
        recover_gate.set()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert provisioner.recover_calls == 1
    assert provisioner.recover_probe_results == [True]
    entries = hass.config_entries.async_entries(DOMAIN)
    assert len(entries) == 1
    assert entries[0].subentries == {}


async def test_mismatched_provisioner_result_is_recovered_before_retry(
    hass: HomeAssistant,
) -> None:
    confirm = await _start_initial_confirm(hass)
    provisioner = _FakeProvisioner(
        _identity(),
        gate=asyncio.Event(),
        panel_data_overrides={
            CONF_COMPONENTS: {
                COMPONENT_BRIDGE: True,
                COMPONENT_WIFI_WATCHDOG: False,
                COMPONENT_BUS_WATCHDOG: True,
            }
        },
    )

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Office"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        provisioner.recover_probe = lambda: _flow_transaction_is_cleared(active_flow)
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_confirm"
    assert result["errors"] == {"base": "invalid_provisioning_dependency"}
    assert provisioner.marked_transactions == []
    assert provisioner.recover_calls == 1
    assert provisioner.recover_probe_results == [True]
    entries = hass.config_entries.async_entries(DOMAIN)
    assert len(entries) == 1
    assert entries[0].subentries == {}


async def test_existing_fleet_aborts_new_initial_flow(hass: HomeAssistant) -> None:
    _fleet_entry(hass, _subentry())

    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "user"},
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "already_configured"


async def test_ignored_fleet_entry_still_allows_manual_onboarding(
    hass: HomeAssistant,
) -> None:
    """Core's _abort_if_unique_id_configured deliberately lets a manual user
    flow proceed past an ignored entry — ignoring a fleet must not brick
    onboarding forever."""
    MockConfigEntry(
        domain=DOMAIN,
        unique_id=FLEET_UNIQUE_ID,
        source=SOURCE_IGNORE,
    ).add_to_hass(hass)

    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "user"},
    )

    assert result["type"] is FlowResultType.MENU


async def test_legacy_entry_aborts_competing_fleet_creation(
    hass: HomeAssistant,
) -> None:
    MockConfigEntry(
        domain=DOMAIN,
        version=CONFIG_ENTRY_VERSION,
        data={CONF_ENTRY_KIND: ENTRY_KIND_LEGACY_PENDING_CONSOLIDATION},
    ).add_to_hass(hass)

    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "user"},
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "legacy_migration_required"


def test_subentry_type_is_supported_only_by_exact_fleet_parent(
    hass: HomeAssistant,
) -> None:
    fleet = MockConfigEntry(
        domain=DOMAIN,
        unique_id=FLEET_UNIQUE_ID,
        version=CONFIG_ENTRY_VERSION,
        data=_fleet_data(),
    )
    wrong_identity = MockConfigEntry(
        domain=DOMAIN,
        unique_id="not-the-fleet",
        version=CONFIG_ENTRY_VERSION,
        data=_fleet_data(),
    )
    legacy = MockConfigEntry(
        domain=DOMAIN,
        version=CONFIG_ENTRY_VERSION,
        data={CONF_ENTRY_KIND: ENTRY_KIND_LEGACY_PENDING_CONSOLIDATION},
    )

    assert config_flow.BrilliantMqttConfigFlow.async_get_supported_subentry_types(fleet) == {
        SUBENTRY_TYPE_PANEL: config_flow.PanelSubentryFlow
    }
    assert config_flow.BrilliantMqttConfigFlow.async_get_supported_subentry_types(legacy) == {}
    assert (
        config_flow.BrilliantMqttConfigFlow.async_get_supported_subentry_types(wrong_identity) == {}
    )


async def test_add_panel_inherits_fleet_and_creates_panel_only_subentry(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    candidate = _identity(other=True)
    confirm = await _start_subentry_confirm(hass, entry, identity=candidate)
    mark_gate = asyncio.Event()
    provisioner = _FakeProvisioner(
        candidate,
        gate=asyncio.Event(),
        mark_gate=mark_gate,
    )

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ) as get_provisioner:
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Kitchen"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        assert provisioner.gate is not None
        provisioner.gate.set()
        await asyncio.wait_for(provisioner.mark_started.wait(), timeout=1)
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        context = cast(Mapping[str, Any], active_flow.context)
        assert context[CONF_PROVISIONING_TRANSACTION_ID] == str(_TRANSACTION_ID)
        mark_gate.set()
        await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )
        await hass.async_block_till_done()

    get_provisioner.assert_called_once_with(
        hass,
        expected_identity=candidate,
    )
    assert len(provisioner.install_calls) == 1
    request, fleet = provisioner.install_calls[0]
    assert request.slug == "kitchen"
    assert request.mesh_priority == 2
    assert request.ssh_username == "root"
    assert request.selected_components == (
        COMPONENT_BRIDGE,
        COMPONENT_WIFI_WATCHDOG,
        COMPONENT_BUS_WATCHDOG,
    )
    assert fleet.broker.kind is BrokerKind.EXISTING_BROKER
    assert provisioner.marked_transactions == [_TRANSACTION_ID]
    assert provisioner.recover_calls == 0
    assert provisioner.recover_probe_results == []

    created = [
        panel for panel in entry.subentries.values() if panel.unique_id == _OTHER_FINGERPRINT
    ]
    assert len(created) == 1
    panel = created[0]
    assert panel.title == "Kitchen"
    assert set(panel.data) == {
        CONF_IDENTITY_FINGERPRINT,
        CONF_SSH_HOST_KEY,
        CONF_HOST,
        CONF_SSH_USERNAME,
        CONF_ROOT_PASSWORD,
        CONF_NAME,
        CONF_PANEL,
        CONF_MANAGEMENT_ID,
        CONF_COMPONENTS,
        CONF_FEATURE_OVERRIDES,
        CONF_MESH_PRIORITY,
        CONF_PROVISIONING_TRANSACTION_ID,
    }
    assert not {
        CONF_BROKER_KIND,
        CONF_MQTT_HOST,
        CONF_MQTT_PORT,
        CONF_MQTT_USERNAME,
        CONF_MQTT_PASSWORD,
        CONF_MQTT_TLS_ENABLED,
        CONF_MQTT_TLS_CA,
        CONF_HA_CONTROL_ENABLED,
        CONF_SCENE_PANEL,
    }.intersection(panel.data)


async def test_add_panel_allocates_first_available_slug_and_priority(
    hass: HomeAssistant,
) -> None:
    office = _subentry()
    office_2 = _subentry(
        slug="office-2",
        fingerprint="SHA256:persisted-office-2",
        public_key=_OTHER_PUBLIC_KEY,
        priority=3,
        subentry_id="panel-office-2",
    )
    entry = _fleet_entry(hass, office, office_2)
    third_identity = _identity(other=True)
    confirm = await _start_subentry_confirm(hass, entry, identity=third_identity)
    provisioner = _FakeProvisioner(third_identity, gate=asyncio.Event())

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Office"},
        )
        assert provisioner.gate is not None
        provisioner.gate.set()
        await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    request, _fleet = provisioner.install_calls[0]
    assert request.slug == "office-3"
    assert request.mesh_priority == 2


async def test_exhausted_mesh_priorities_redisplay_without_starting_provision(
    hass: HomeAssistant,
) -> None:
    """Allocation failures stay on confirm and never cross the panel-write boundary."""
    panels = tuple(
        _subentry(
            slug=f"panel-{priority}",
            fingerprint=f"SHA256:persisted-{priority}",
            priority=priority,
            subentry_id=f"panel-{priority}",
        )
        for priority in range(1, 100)
    )
    entry = _fleet_entry(hass, *panels)
    confirm = await _start_subentry_confirm(hass, entry)

    with patch.object(flow_gateway, "_get_panel_provisioner") as get_provisioner:
        result = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "New panel"},
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_confirm"
    assert result["errors"] == {"base": "mesh_priority_exhausted"}
    get_provisioner.assert_not_called()
    assert len(entry.subentries) == 99


async def test_subentry_progress_abandonment_invokes_removal_recovery(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    candidate = _identity(other=True)
    confirm = await _start_subentry_confirm(hass, entry, identity=candidate)
    provisioner = _FakeProvisioner(candidate, gate=asyncio.Event())

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Kitchen"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        provisioner.recover_probe = lambda: _flow_transaction_is_cleared(active_flow)
        assert provisioner.gate is not None
        provisioner.gate.set()
        await _wait_progress_done(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )
        assert not _flow_transaction_is_cleared(active_flow)

        hass.config_entries.subentries.async_abort(confirm["flow_id"])
        await asyncio.wait_for(provisioner.recover_started.wait(), timeout=1)

    assert _flow_transaction_is_cleared(active_flow)
    assert provisioner.recover_calls == 1
    assert provisioner.recover_probe_results == [True]
    assert len(entry.subentries) == 1


@pytest.mark.parametrize(
    "fleet_update",
    (
        {CONF_MQTT_HOST: "replacement-broker.iot.example"},
        {CONF_MQTT_PASSWORD: "replacement-password"},
        {
            CONF_MQTT_PORT: 8883,
            CONF_MQTT_TLS_ENABLED: True,
        },
    ),
    ids=("endpoint", "credentials", "tls"),
)
async def test_add_panel_aborts_if_fleet_changes_during_install(
    hass: HomeAssistant,
    fleet_update: dict[str, object],
) -> None:
    entry = _fleet_entry(hass, _subentry())
    expected_fleet = FleetConfig.from_entry(entry)
    candidate = _identity(other=True)
    confirm = await _start_subentry_confirm(hass, entry, identity=candidate)
    provisioner = _FakeProvisioner(candidate, gate=asyncio.Event())

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Kitchen"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        provisioner.recover_probe = lambda: _flow_transaction_is_cleared(active_flow)
        request, provisioned_fleet = provisioner.install_calls[0]
        assert request.slug == "kitchen"
        assert provisioned_fleet == expected_fleet

        hass.config_entries.async_update_entry(
            entry,
            data={**entry.data, **fleet_update},
        )
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "parent_changed"
    assert CONF_PROVISIONING_TRANSACTION_ID not in active_flow.context
    assert provisioner.recover_calls == 1
    assert provisioner.recover_probe_results == [True]
    assert len(entry.subentries) == 1


async def test_add_panel_aborts_if_parent_is_removed_during_install(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    candidate = _identity(other=True)
    confirm = await _start_subentry_confirm(hass, entry, identity=candidate)
    provisioner = _FakeProvisioner(candidate, gate=asyncio.Event())

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Kitchen"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        provisioner.recover_probe = lambda: _flow_transaction_is_cleared(active_flow)
        await hass.config_entries.async_remove(entry.entry_id)
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "invalid_parent"
    assert CONF_PROVISIONING_TRANSACTION_ID not in active_flow.context
    assert provisioner.recover_calls == 1
    assert provisioner.recover_probe_results == [True]
    assert not hass.config_entries.async_entries(DOMAIN)


async def test_post_install_abort_surfaces_recovery_failure(
    hass: HomeAssistant,
    caplog: pytest.LogCaptureFixture,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    candidate = _identity(other=True)
    confirm = await _start_subentry_confirm(hass, entry, identity=candidate)
    provisioner = _FakeProvisioner(
        candidate,
        gate=asyncio.Event(),
        recover_error=OSError(_ROOT_PASSWORD),
    )

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Kitchen"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        provisioner.recover_probe = lambda: _flow_transaction_is_cleared(active_flow)
        hass.config_entries.async_update_entry(
            entry,
            data={**entry.data, CONF_MQTT_HOST: "replacement-broker.iot.example"},
        )
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "recovery_failed"
    assert result["description_placeholders"] == {
        "documentation_slug": "panel-recovery-failed",
        "stage": "recovery",
    }
    assert provisioner.recover_calls == 1
    assert provisioner.recover_probe_results == [True]
    assert len(entry.subentries) == 1
    assert _ROOT_PASSWORD not in caplog.text


@pytest.mark.parametrize(
    ("conflict", "reason"),
    (
        ("fingerprint", "already_configured"),
        ("slug", "panel_slug_conflict"),
        ("priority", "mesh_priority_conflict"),
    ),
)
async def test_add_panel_rechecks_storage_conflicts_after_install(
    hass: HomeAssistant,
    conflict: str,
    reason: str,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    candidate = _identity(other=True)
    confirm = await _start_subentry_confirm(hass, entry, identity=candidate)
    provisioner = _FakeProvisioner(candidate, gate=asyncio.Event())

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        progress = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Kitchen"},
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        active_flow = hass.config_entries.subentries._progress[confirm["flow_id"]]
        provisioner.recover_probe = lambda: _flow_transaction_is_cleared(active_flow)
        raced = _subentry(
            slug="kitchen" if conflict == "slug" else f"race-{conflict}",
            fingerprint=(
                candidate.fingerprint if conflict == "fingerprint" else f"SHA256:race-{conflict}"
            ),
            public_key=_OTHER_PUBLIC_KEY,
            priority=2 if conflict == "priority" else 3,
            subentry_id=f"panel-race-{conflict}",
        )
        hass.config_entries.async_add_subentry(entry, raced)
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == reason
    assert CONF_PROVISIONING_TRANSACTION_ID not in active_flow.context
    assert provisioner.recover_calls == 1
    assert provisioner.recover_probe_results == [True]
    assert raced.subentry_id in entry.subentries
    assert len(entry.subentries) == 2


async def test_duplicate_fingerprint_aborts_before_password_authentication(
    hass: HomeAssistant,
) -> None:
    office = _subentry()
    entry = _fleet_entry(hass, office)
    result = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={"source": "user"},
    )

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            return_value=_identity(),
        ),
        patch.object(flow_gateway, "FleetAsyncsshShell") as shell_constructor,
    ):
        result = await hass.config_entries.subentries.async_configure(
            result["flow_id"],
            _PANEL_INPUT,
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "already_configured"
    assert result["description_placeholders"] == {
        "subentry_id": office.subentry_id,
        "panel_name": office.title,
    }
    shell_constructor.assert_not_called()


async def test_add_panel_reserves_rebound_panel_management_identity_before_authentication(
    hass: HomeAssistant,
) -> None:
    """A rebind cannot free the old physical identity for a second logical panel."""
    rebound = _subentry(
        fingerprint=_OTHER_FINGERPRINT,
        public_key=_OTHER_PUBLIC_KEY,
        management_id=_FINGERPRINT,
    )
    entry = _fleet_entry(hass, rebound)
    result = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={"source": "user"},
    )
    inspect = AsyncMock()

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            return_value=_identity(),
        ),
        patch.object(flow_gateway, "_async_inspect_candidate", inspect),
    ):
        result = await hass.config_entries.subentries.async_configure(
            result["flow_id"],
            _PANEL_INPUT,
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "already_configured"
    assert result["description_placeholders"] == {
        "subentry_id": rebound.subentry_id,
        "panel_name": rebound.title,
    }
    inspect.assert_not_awaited()


async def test_subentry_provisioning_error_keeps_parent_and_secrets_redacted(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    candidate = _identity(other=True)
    confirm = await _start_subentry_confirm(hass, entry, identity=candidate)
    provisioner = _FakeProvisioner(
        candidate,
        error=PanelProvisioningError("preflight_failed"),
        gate=asyncio.Event(),
    )

    with patch.object(
        flow_gateway,
        "_get_panel_provisioner",
        return_value=provisioner,
    ):
        result = cast(
            dict[str, Any],
            await hass.config_entries.subentries.async_configure(
                confirm["flow_id"],
                {CONF_NAME: "Kitchen"},
            ),
        )
        assert result["type"] is FlowResultType.SHOW_PROGRESS
        assert provisioner.gate is not None
        provisioner.gate.set()
        result = await _drain_progress(
            hass.config_entries.subentries,
            confirm["flow_id"],
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "panel_confirm"
    assert result["errors"] == {"base": "preflight_failed"}
    assert len(entry.subentries) == 1
    assert _ROOT_PASSWORD not in repr(result)
    assert _BROKER_PASSWORD not in repr(result)


async def test_fleet_options_menu_is_owner_scoped_and_uses_native_add_panel_action(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)

    result = await hass.config_entries.options.async_init(entry.entry_id)

    assert result["type"] is FlowResultType.MENU
    assert result["step_id"] == "init"
    assert tuple(cast(Iterable[str], result["menu_options"])) == (
        "broker",
        "ha_control",
        "scenes",
        "fleet_defaults",
        "hue_ca",
        "advanced",
    )
    assert "add_panel" not in result["menu_options"]
    assert "trust_host_key_changes" not in repr(result)
    assert config_flow.BrilliantMqttConfigFlow.async_get_supported_subentry_types(entry) == {
        SUBENTRY_TYPE_PANEL: config_flow.PanelSubentryFlow
    }


async def test_fleet_broker_options_masks_stored_password(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass, _subentry())

    result = await _start_fleet_broker_options(hass, entry)

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "broker_profile"
    password_marker = next(
        marker for marker in result["data_schema"].schema if str(marker) == CONF_MQTT_PASSWORD
    )
    assert password_marker.description == {"suggested_value": SECRET_UNCHANGED}
    assert _BROKER_PASSWORD not in repr(result)


async def test_fleet_broker_options_field_error_preserves_only_nonsecret_input(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    form = await _start_fleet_broker_options(hass, entry)
    submitted_password = "SECRET-invalid-options-password\n"

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {
            **_TLS_BROKER_INPUT,
            CONF_MQTT_HOST: "replacement-broker.iot.example",
            CONF_MQTT_PASSWORD: submitted_password,
        },
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "broker_profile"
    assert result["errors"] == {CONF_MQTT_PASSWORD: "invalid_value"}
    defaults = _schema_defaults(result)
    assert defaults[CONF_MQTT_HOST] == "replacement-broker.iot.example"
    assert defaults[CONF_MQTT_PORT] == 8883
    assert defaults[CONF_MQTT_USERNAME] == "brilliant-fleet"
    assert defaults[ADVANCED_SECTION] == {
        CONF_MQTT_TLS_ENABLED: True,
        CONF_MQTT_TLS_CA: _CA_PEM,
    }
    assert submitted_password not in repr(result)
    assert _BROKER_PASSWORD not in repr(result)
    assert CONF_MQTT_PASSWORD not in defaults
    assert entry.data[CONF_MQTT_HOST] == "mqtt.iot.example"


async def test_fleet_broker_options_field_error_clears_stale_validation_help(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    form = await _start_fleet_broker_options(hass, entry)
    validator = _FakeValidator(
        error=OperationError.for_code(
            OperationStage.HA_MQTT_READY,
            "unsupported_discovery_prefix",
        ),
        gate=asyncio.Event(),
    )
    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            {
                **_BROKER_INPUT,
                CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
            },
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    assert validator.gate is not None
    validator.gate.set()
    failure = await _drain_progress(
        hass.config_entries.options,
        form["flow_id"],
    )
    assert failure["errors"] == {"base": "unsupported_discovery_prefix"}

    result = await hass.config_entries.options.async_configure(
        failure["flow_id"],
        {
            **_BROKER_INPUT,
            CONF_MQTT_PASSWORD: "SECRET-invalid-options-retry-password\n",
        },
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {CONF_MQTT_PASSWORD: "invalid_value"}
    assert result["description_placeholders"] == {
        "documentation_url": (
            "https://github.com/joyfulhouse/brilliant-mqtt/blob/main/"
            "docs/install/mqtt-broker.md#mqtt-validation"
        )
    }
    assert entry.data[CONF_MQTT_PASSWORD] == _BROKER_PASSWORD


async def test_empty_fleet_broker_options_validates_then_updates_profile(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_globals = {
        key: entry.data[key]
        for key in (
            CONF_HA_CONTROL_ENABLED,
            CONF_HA_CONTROL_LABEL,
            CONF_ROOM_OVERRIDES,
            CONF_HA_CONTROL_DOMAINS,
            CONF_MAX_MIRRORED_ENTITIES,
            CONF_SCENE_PANEL,
            CONF_SCENE_ACTIONS,
        )
    }
    form = await _start_fleet_broker_options(hass, entry)
    validator = _FakeValidator(gate=asyncio.Event())
    submitted = {
        **_BROKER_INPUT,
        CONF_MQTT_HOST: "replacement-broker.iot.example",
        CONF_MQTT_PASSWORD: "SECRET-replacement-broker-password",
    }

    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            submitted,
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    assert validator.gate is not None
    validator.gate.set()
    result = await _drain_progress(
        hass.config_entries.options,
        form["flow_id"],
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data[CONF_MQTT_HOST] == "replacement-broker.iot.example"
    assert entry.data[CONF_MQTT_PASSWORD] == "SECRET-replacement-broker-password"
    assert {key: entry.data[key] for key in original_globals} == original_globals
    assert len(validator.calls) == 1


async def test_populated_fleet_identical_broker_profile_is_validation_only(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    original_data = dict(entry.data)
    form = await _start_fleet_broker_options(hass, entry)
    validator = _FakeValidator(gate=asyncio.Event())
    submitted = {
        CONF_MQTT_HOST: entry.data[CONF_MQTT_HOST],
        CONF_MQTT_PORT: entry.data[CONF_MQTT_PORT],
        CONF_MQTT_USERNAME: entry.data[CONF_MQTT_USERNAME],
        CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
        ADVANCED_SECTION: {
            CONF_MQTT_TLS_ENABLED: entry.data[CONF_MQTT_TLS_ENABLED],
        },
    }

    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            submitted,
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    assert validator.gate is not None
    validator.gate.set()
    result = await _drain_progress(
        hass.config_entries.options,
        form["flow_id"],
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data == original_data
    assert len(validator.calls) == 1
    assert _BROKER_PASSWORD not in repr(result)


async def test_populated_fleet_broker_change_requires_guided_flow_without_validation(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    original_data = dict(entry.data)
    form = await _start_fleet_broker_options(hass, entry)
    validator = _FakeValidator()

    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        result = await hass.config_entries.options.async_configure(
            form["flow_id"],
            {
                **_BROKER_INPUT,
                CONF_MQTT_HOST: "changed-broker.iot.example",
                CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
            },
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "broker_change_requires_guided_flow"
    assert entry.data == original_data
    assert validator.calls == []
    assert _BROKER_PASSWORD not in repr(result)


async def test_fleet_broker_validation_failure_is_actionable_and_redacted(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    form = await _start_fleet_broker_options(hass, entry)
    validator = _FakeValidator(
        error=OperationError.for_code(
            OperationStage.HA_MQTT_READY,
            "ha_mqtt_unavailable",
        ),
        gate=asyncio.Event(),
    )

    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            {
                **_BROKER_INPUT,
                CONF_MQTT_HOST: "replacement-broker.iot.example",
                CONF_MQTT_PASSWORD: "SECRET-replacement-broker-password",
            },
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    assert validator.gate is not None
    validator.gate.set()
    result = await _drain_progress(
        hass.config_entries.options,
        form["flow_id"],
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "broker_profile"
    assert result["errors"] == {"base": "ha_mqtt_unavailable"}
    assert result["description_placeholders"]["documentation_slug"] == "mqtt-validation"
    assert entry.data == original_data
    assert "SECRET-replacement-broker-password" not in repr(result)
    assert _BROKER_PASSWORD not in repr(result)


async def test_empty_fleet_broker_update_fails_closed_if_panel_appears_during_validation(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_broker = FleetConfig.from_entry(entry).broker
    form = await _start_fleet_broker_options(hass, entry)
    validator = _FakeValidator(gate=asyncio.Event())

    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            {
                **_BROKER_INPUT,
                CONF_MQTT_HOST: "replacement-broker.iot.example",
                CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
            },
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    raced = _subentry()
    hass.config_entries.async_update_entry(
        entry,
        data={
            **entry.data,
            CONF_NEXT_MESH_PRIORITY: 2,
            CONF_SCENE_PANEL: raced.subentry_id,
        },
    )
    assert hass.config_entries.async_add_subentry(entry, raced)
    assert validator.gate is not None
    validator.gate.set()
    result = await _drain_progress(
        hass.config_entries.options,
        form["flow_id"],
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "broker_change_requires_guided_flow"
    assert FleetConfig.from_entry(entry).broker == original_broker
    assert len(entry.subentries) == 1


async def test_empty_fleet_broker_update_does_not_overwrite_concurrent_profile_change(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    form = await _start_fleet_broker_options(hass, entry)
    validator = _FakeValidator(gate=asyncio.Event())

    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            {
                **_BROKER_INPUT,
                CONF_MQTT_HOST: "validated-broker.iot.example",
                CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
            },
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    concurrently_updated = {
        **entry.data,
        CONF_MQTT_HOST: "concurrent-broker.iot.example",
    }
    hass.config_entries.async_update_entry(entry, data=concurrently_updated)
    assert validator.gate is not None
    validator.gate.set()
    result = await _drain_progress(
        hass.config_entries.options,
        form["flow_id"],
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "parent_changed"
    assert entry.data == concurrently_updated


async def test_empty_fleet_broker_update_rejects_active_pre_journal_add_flow(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    add_flow = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={"source": "user"},
    )

    assert add_flow["type"] is FlowResultType.FORM
    assert add_flow["step_id"] == "panel_connect"
    with patch.object(
        ProvisioningJournal,
        "async_load",
        AsyncMock(return_value=None),
    ) as load_journal:
        result = await hass.config_entries.options.async_configure(options_flow_id)

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "broker_abort_idle_panel_flow"
    assert entry.data == original_data
    load_journal.assert_awaited_once()
    declined = await hass.config_entries.options.async_configure(
        options_flow_id,
        {"confirm_abort_idle_panel_flow": False},
    )
    assert declined["type"] is FlowResultType.ABORT
    assert declined["reason"] == "broker_change_blocked_by_add_panel_flow"
    assert entry.data == original_data
    assert hass.config_entries.subentries.async_progress(include_uninitialized=True)


async def test_empty_fleet_broker_update_rejects_journal_without_subentry(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)

    with patch.object(
        ProvisioningJournal,
        "async_load",
        AsyncMock(return_value=object()),
    ):
        result = await hass.config_entries.options.async_configure(options_flow_id)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "broker_change_blocked_by_active_journal"
    assert entry.data == original_data
    assert not entry.subentries


async def test_empty_fleet_broker_update_fails_closed_when_journal_is_unreadable(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)

    with patch.object(
        ProvisioningJournal,
        "async_load",
        AsyncMock(side_effect=RuntimeError("journal storage unavailable")),
    ):
        result = await hass.config_entries.options.async_configure(options_flow_id)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "broker_change_blocked_by_journal_read_error"
    assert entry.data == original_data


async def test_empty_fleet_broker_update_rechecks_add_flow_after_journal_read(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    journal_read_started = asyncio.Event()
    finish_journal_read = asyncio.Event()

    async def _gated_journal_read(_journal: ProvisioningJournal) -> None:
        journal_read_started.set()
        await finish_journal_read.wait()

    with patch.object(
        ProvisioningJournal,
        "async_load",
        _gated_journal_read,
    ):
        commit_task = asyncio.create_task(
            hass.config_entries.options.async_configure(options_flow_id),
        )
        try:
            await asyncio.wait_for(journal_read_started.wait(), timeout=1)
            add_flow = await hass.config_entries.subentries.async_init(
                (entry.entry_id, SUBENTRY_TYPE_PANEL),
                context={"source": "user"},
            )
            assert add_flow["type"] is FlowResultType.FORM
        finally:
            finish_journal_read.set()
            result = await asyncio.wait_for(commit_task, timeout=1)

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "broker_abort_idle_panel_flow"
    assert entry.data == original_data


async def test_idle_add_panel_flow_can_be_aborted_before_broker_update(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    add_flow = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={"source": "user"},
    )
    assert add_flow["step_id"] == "panel_connect"
    with patch.object(ProvisioningJournal, "async_load", AsyncMock(return_value=None)):
        offered = await hass.config_entries.options.async_configure(options_flow_id)
        assert offered["step_id"] == "broker_abort_idle_panel_flow"
        result = await hass.config_entries.options.async_configure(
            options_flow_id,
            {"confirm_abort_idle_panel_flow": True},
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data[CONF_MQTT_HOST] == "replacement-broker.iot.example"
    assert not hass.config_entries.subentries.async_progress(include_uninitialized=True)


@pytest.mark.parametrize("replace_first", [False, True])
async def test_idle_panel_abort_consent_reprompts_for_added_or_replacement_flow(
    hass: HomeAssistant,
    replace_first: bool,
) -> None:
    """Consent for the offered flow cannot discard a different user's later form."""
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    manager = hass.config_entries.subentries
    first = await manager.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
    )
    with patch.object(ProvisioningJournal, "async_load", AsyncMock(return_value=None)):
        offered = await hass.config_entries.options.async_configure(options_flow_id)
        assert offered["step_id"] == "broker_abort_idle_panel_flow"
        if replace_first:
            manager.async_abort(first["flow_id"])
        second = await manager.async_init(
            (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
        )
        result = await hass.config_entries.options.async_configure(
            options_flow_id, {"confirm_abort_idle_panel_flow": True}
        )

        assert result["type"] is FlowResultType.FORM
        assert result["step_id"] == "broker_abort_idle_panel_flow"
        assert entry.data == original_data
        assert second["flow_id"] in manager._progress
        assert (first["flow_id"] in manager._progress) is (not replace_first)

        confirmed = await hass.config_entries.options.async_configure(
            options_flow_id, {"confirm_abort_idle_panel_flow": True}
        )

    assert confirmed["type"] is FlowResultType.ABORT
    assert confirmed["reason"] == "reconfigure_successful"
    assert entry.data[CONF_MQTT_HOST] == "replacement-broker.iot.example"
    assert not manager.async_progress(include_uninitialized=True)


@pytest.mark.parametrize(
    ("blocker", "reason"),
    [
        ("busy", "broker_change_blocked_by_add_panel_flow"),
        ("journal", "broker_change_blocked_by_active_journal"),
        ("unreadable", "broker_change_blocked_by_journal_read_error"),
    ],
)
async def test_idle_panel_abort_confirmation_rechecks_provisioning_guards(
    hass: HomeAssistant,
    blocker: str,
    reason: str,
) -> None:
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    manager = hass.config_entries.subentries
    add_flow = await manager.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
    )
    with patch.object(
        ProvisioningJournal, "async_load", AsyncMock(return_value=None)
    ) as load_journal:
        offered = await hass.config_entries.options.async_configure(options_flow_id)
        assert offered["step_id"] == "broker_abort_idle_panel_flow"
        if blocker == "busy":
            handler = manager._progress[add_flow["flow_id"]]
            cast(dict[str, Any], handler.context)[PROVISIONING_STARTED_CONTEXT] = True
        elif blocker == "journal":
            load_journal.return_value = object()
        else:
            load_journal.side_effect = RuntimeError("journal storage unavailable")
        result = await hass.config_entries.options.async_configure(
            options_flow_id, {"confirm_abort_idle_panel_flow": True}
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == reason
    assert entry.data == original_data
    assert add_flow["flow_id"] in manager._progress


async def test_started_add_panel_flow_cannot_be_aborted_for_broker_update(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    add_flow = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={"source": "user"},
    )
    handler = hass.config_entries.subentries._progress[add_flow["flow_id"]]
    cast(dict[str, Any], handler.context)[PROVISIONING_STARTED_CONTEXT] = True
    with patch.object(ProvisioningJournal, "async_load", AsyncMock(return_value=None)):
        result = await hass.config_entries.options.async_configure(options_flow_id)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "broker_change_blocked_by_add_panel_flow"
    assert entry.data == original_data
    assert hass.config_entries.subentries.async_progress(include_uninitialized=True)


async def test_idle_add_panel_flow_expires_before_provisioning(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from datetime import timedelta

    from homeassistant.util import dt as dt_util
    from pytest_homeassistant_custom_component.common import async_fire_time_changed

    monkeypatch.setattr(
        "custom_components.brilliant_mqtt.flow.onboarding.PANEL_ADD_IDLE_TIMEOUT_SECONDS",
        30,
    )
    entry = _fleet_entry(hass)
    add_flow = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={"source": "user"},
    )
    assert add_flow["step_id"] == "panel_connect"
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=31))
    await hass.async_block_till_done()
    assert not hass.config_entries.subentries.async_progress(include_uninitialized=True)


async def test_idle_add_panel_expiry_callback_runs_on_the_event_loop(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HA must schedule the idle abort on the loop, not its executor."""
    from datetime import timedelta

    from homeassistant.util import dt as dt_util
    from pytest_homeassistant_custom_component.common import async_fire_time_changed

    monkeypatch.setattr(
        "custom_components.brilliant_mqtt.flow.onboarding.PANEL_ADD_IDLE_TIMEOUT_SECONDS",
        30,
    )
    entry = _fleet_entry(hass)
    add_flow = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={"source": "user"},
    )
    assert add_flow["step_id"] == "panel_connect"
    loop_thread = threading.get_ident()
    seen: list[int] = []
    original = hass.config_entries.subentries.async_abort

    def spy(flow_id: str) -> None:
        seen.append(threading.get_ident())
        original(flow_id)

    monkeypatch.setattr(hass.config_entries.subentries, "async_abort", spy)
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=31))
    await hass.async_block_till_done()

    assert seen == [loop_thread]
    assert not hass.config_entries.subentries.async_progress(include_uninitialized=True)


async def test_submitted_panel_confirm_stays_busy_while_persistence_is_held(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Broker edits must not abort a confirm that is waiting on parent storage."""
    from datetime import timedelta

    from homeassistant.util import dt as dt_util
    from pytest_homeassistant_custom_component.common import async_fire_time_changed

    monkeypatch.setattr(
        "custom_components.brilliant_mqtt.flow.onboarding.PANEL_ADD_IDLE_TIMEOUT_SECONDS",
        30,
    )
    entry = _fleet_entry(hass)
    original_host = entry.data[CONF_MQTT_HOST]
    confirm = await _start_subentry_confirm(hass, entry)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def hold(
        _hass: HomeAssistant,
        _entry: object,
        *,
        subentry_id: str | None = None,
    ) -> None:
        del subentry_id
        entered.set()
        await release.wait()

    provisioner = _FakeProvisioner(_identity(other=True), gate=asyncio.Event())
    monkeypatch.setattr(flow_gateway, "_async_wait_config_entry_persisted", hold)
    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        configure = asyncio.create_task(
            hass.config_entries.subentries.async_configure(
                confirm["flow_id"],
                {CONF_NAME: "Office"},
            )
        )
        try:
            await asyncio.wait_for(entered.wait(), timeout=1)
            handler = hass.config_entries.subentries._progress[confirm["flow_id"]]
            assert handler.context.get(PROVISIONING_STARTED_CONTEXT) is True
            async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=31))
            await hass.async_block_till_done()
            assert confirm["flow_id"] in hass.config_entries.subentries._progress
            with patch.object(ProvisioningJournal, "async_load", AsyncMock(return_value=None)):
                blocked = await hass.config_entries.options.async_configure(options_flow_id)
            assert blocked["type"] is FlowResultType.ABORT
            assert blocked["reason"] == "broker_change_blocked_by_add_panel_flow"
            assert entry.data[CONF_MQTT_HOST] == original_host
        finally:
            release.set()
        result = await asyncio.wait_for(configure, timeout=2)
    assert result["type"] is FlowResultType.SHOW_PROGRESS
    assert len(provisioner.install_calls) == 1
    assert entry.data[CONF_MQTT_HOST] == original_host
    hass.config_entries.subentries.async_abort(confirm["flow_id"])
    assert provisioner.gate is not None
    provisioner.gate.set()
    await hass.async_block_till_done()


@pytest.mark.parametrize("interaction", ["read", "invalid", "valid"])
async def test_panel_confirm_refresh_preserves_submission_ownership(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    interaction: str,
) -> None:
    """A second client cannot cancel or replace a confirm waiting for storage."""
    entry = _fleet_entry(hass)
    manager = hass.config_entries.subentries
    form = await _start_subentry_confirm(hass, entry)
    entered, release = asyncio.Event(), asyncio.Event()

    async def hold(*_args: object, **_kwargs: object) -> None:
        entered.set()
        await release.wait()

    monkeypatch.setattr(flow_gateway, "_async_wait_config_entry_persisted", hold)
    provisioner = _FakeProvisioner(_identity(other=True), gate=asyncio.Event())
    competing_input = {
        "read": None,
        "invalid": {CONF_NAME: ""},
        "valid": {CONF_NAME: "Other Room"},
    }[interaction]
    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        submission = asyncio.create_task(
            manager.async_configure(form["flow_id"], {CONF_NAME: "Office"})
        )
        try:
            await asyncio.wait_for(entered.wait(), timeout=1)
            competing = asyncio.create_task(
                manager.async_configure(form["flow_id"], competing_input)
            )
            refreshed = await asyncio.wait_for(competing, timeout=1)
            assert refreshed["type"] is FlowResultType.FORM
            assert refreshed["step_id"] == "panel_confirm"
        finally:
            release.set()
            result = await asyncio.wait_for(submission, timeout=2)
            if form["flow_id"] in manager._progress:
                manager.async_abort(form["flow_id"])
            assert provisioner.gate is not None
            provisioner.gate.set()
            await hass.async_block_till_done()
        assert result["type"] is FlowResultType.SHOW_PROGRESS
        assert len(provisioner.install_calls) == 1
        assert provisioner.install_calls[0][0].display_name == "Office"


@pytest.mark.parametrize("storage_failure", [False, True])
async def test_panel_confirm_unsuccessful_submission_returns_to_idle(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    storage_failure: bool,
) -> None:
    from datetime import timedelta

    from homeassistant.util import dt as dt_util
    from pytest_homeassistant_custom_component.common import async_fire_time_changed

    monkeypatch.setattr(
        "custom_components.brilliant_mqtt.flow.onboarding.PANEL_ADD_IDLE_TIMEOUT_SECONDS", 30
    )
    entry = _fleet_entry(hass)
    form = await _start_subentry_confirm(hass, entry)
    with (
        patch.object(
            flow_gateway, "_async_wait_config_entry_persisted", side_effect=OSError("unavailable")
        ) as persisted,
        patch.object(flow_gateway, "_get_panel_provisioner") as provisioner,
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"], {CONF_NAME: "Office" if storage_failure else ""}
        )
    assert result["type"] is FlowResultType.FORM
    assert result["errors"]
    assert persisted.call_count == int(storage_failure)
    provisioner.assert_not_called()
    handler = cast(
        config_flow.PanelSubentryFlow,
        hass.config_entries.subentries._progress[form["flow_id"]],
    )
    assert not handler._provisioning_started()
    assert handler._idle_unsub is not None
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=31))
    await hass.async_block_till_done()
    assert form["flow_id"] not in hass.config_entries.subentries._progress


@pytest.mark.parametrize("interaction", ["read", "invalid", "valid"])
@pytest.mark.parametrize("kind", ["discard", "finalize", "recover"])
async def test_recovery_confirmation_is_busy_before_its_panel_call(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    kind: str,
    interaction: str,
) -> None:
    """Recovery confirmations are not idle while their first panel call is in flight."""
    entered = asyncio.Event()
    release = asyncio.Event()

    async def hold(*_args: object, **_kwargs: object) -> None:
        entered.set()
        await release.wait()
        if kind == "recover":
            restored = await _restored_ownerless_record(hass)
            monkeypatch.setattr(ProvisioningJournal, "async_load", AsyncMock(return_value=None))
            monkeypatch.setattr(
                ProvisioningJournal, "async_retained_records", AsyncMock(return_value=(restored,))
            )

    if kind == "discard":
        retained = replace(
            await _restored_ownerless_record(hass),
            state="armed",
            recovery_deployment_id=None,
        )
        monkeypatch.setattr(
            ProvisioningJournal,
            "async_retained_records",
            AsyncMock(return_value=(retained,)),
        )
        confirmation = {"confirm_discard": True}
        method = "async_discard_unactivated_ownerless_baseline"
    elif kind == "finalize":
        retained = await _restored_ownerless_record(hass)
        monkeypatch.setattr(
            ProvisioningJournal,
            "async_retained_records",
            AsyncMock(return_value=(retained,)),
        )
        confirmation = {"confirm_finalize": True}
        method = "async_finalize_ownerless_restored"
    else:
        await _stuck_ownerless_journal(hass, tmp_path, monkeypatch)
        confirmation = {"confirm_recover": True}
        method = "async_recover_ownerless_journal"
    entry = _fleet_entry(hass)
    original_host = entry.data[CONF_MQTT_HOST]
    form = await _start_subentry_confirm(hass, entry, identity=_identity())
    handler = cast(
        config_flow.PanelSubentryFlow,
        hass.config_entries.subentries._progress[form["flow_id"]],
    )
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    provisioner = SimpleNamespace(
        async_discard_unactivated_ownerless_baseline=AsyncMock(),
        async_finalize_ownerless_restored=AsyncMock(),
        async_recover_ownerless_journal=AsyncMock(),
    )
    operation = AsyncMock(side_effect=hold)
    setattr(provisioner, method, operation)
    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        configure = asyncio.create_task(
            hass.config_entries.subentries.async_configure(form["flow_id"], confirmation)
        )
        try:
            await asyncio.wait_for(entered.wait(), timeout=1)
            assert handler.context.get(PROVISIONING_STARTED_CONTEXT) is True
            with patch.object(ProvisioningJournal, "async_load", AsyncMock(return_value=None)):
                blocked = await hass.config_entries.options.async_configure(options_flow_id)
            assert blocked["type"] is FlowResultType.ABORT
            assert blocked["reason"] == "broker_change_blocked_by_add_panel_flow"
            assert entry.data[CONF_MQTT_HOST] == original_host
            competing_input = (
                None
                if interaction == "read"
                else dict.fromkeys(confirmation, interaction == "valid")
            )
            refreshed = await asyncio.wait_for(
                hass.config_entries.subentries.async_configure(form["flow_id"], competing_input),
                timeout=1,
            )
            assert refreshed["type"] is FlowResultType.FORM
            assert refreshed["step_id"] == form["step_id"]
            assert handler.context.get(PROVISIONING_STARTED_CONTEXT) is True
        finally:
            release.set()
            try:
                result = await asyncio.wait_for(configure, timeout=2)
                idle_rearmed = handler._idle_unsub is not None
            finally:
                handler._cancel_idle_timeout()
    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == (
        "panel_finalize_retained" if kind == "recover" else "panel_confirm"
    )
    assert not handler._provisioning_started()
    assert idle_rearmed
    operation.assert_awaited_once()


async def test_aborted_panel_confirm_does_not_install_after_persistence(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A flow removed while storage is flushing must not start provisioning."""
    entry = _fleet_entry(hass)
    confirm = await _start_subentry_confirm(hass, entry)
    entered = asyncio.Event()
    release = asyncio.Event()

    async def hold(
        _hass: HomeAssistant,
        _entry: object,
        *,
        subentry_id: str | None = None,
    ) -> None:
        del subentry_id
        entered.set()
        await release.wait()

    provisioner = _FakeProvisioner(_identity(other=True))
    monkeypatch.setattr(flow_gateway, "_async_wait_config_entry_persisted", hold)
    configure = asyncio.create_task(
        hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {CONF_NAME: "Office"},
        )
    )
    await asyncio.wait_for(entered.wait(), timeout=1)
    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        hass.config_entries.subentries.async_abort(confirm["flow_id"])
        release.set()
        try:
            await asyncio.wait_for(configure, timeout=2)
        except Exception:
            pass
        await hass.async_block_till_done()
    assert provisioner.install_calls == []


async def test_empty_fleet_broker_update_rechecks_snapshot_after_journal_read(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    journal_read_started = asyncio.Event()
    finish_journal_read = asyncio.Event()

    async def _gated_journal_read(_journal: ProvisioningJournal) -> None:
        journal_read_started.set()
        await finish_journal_read.wait()

    with patch.object(
        ProvisioningJournal,
        "async_load",
        _gated_journal_read,
    ):
        commit_task = asyncio.create_task(
            hass.config_entries.options.async_configure(options_flow_id),
        )
        try:
            await asyncio.wait_for(journal_read_started.wait(), timeout=1)
            concurrently_updated = {
                **entry.data,
                CONF_MQTT_HOST: "concurrent-broker.iot.example",
            }
            hass.config_entries.async_update_entry(entry, data=concurrently_updated)
        finally:
            finish_journal_read.set()
            result = await asyncio.wait_for(commit_task, timeout=1)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "parent_changed"
    assert entry.data == concurrently_updated


async def test_empty_fleet_broker_update_waits_for_real_provisioner_operation_lock(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    options_flow_id = await _prepare_fleet_broker_commit(hass, entry)
    provisioner = flow_gateway._get_panel_provisioner(
        hass,
        expected_identity=_identity(),
    )
    provisioner_holds_lock = asyncio.Event()
    release_provisioner = asyncio.Event()

    async def _hold_recovery(_update: ProvisioningProgress) -> None:
        provisioner_holds_lock.set()
        await release_provisioner.wait()

    recovery_task = asyncio.create_task(provisioner.async_recover(_hold_recovery))
    await asyncio.wait_for(provisioner_holds_lock.wait(), timeout=1)
    commit_task = asyncio.create_task(
        hass.config_entries.options.async_configure(options_flow_id),
    )
    try:
        await asyncio.sleep(0)
        assert cast(asyncio.Lock, hass.data[DOMAIN]["ssh_lock"]).locked()
        assert not commit_task.done()
        assert entry.data == original_data
    finally:
        release_provisioner.set()
        await asyncio.wait_for(recovery_task, timeout=1)
        result = await asyncio.wait_for(commit_task, timeout=1)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data[CONF_MQTT_HOST] == "replacement-broker.iot.example"


async def test_fleet_broker_failure_retry_keeps_new_pending_password(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    form = await _start_fleet_broker_options(hass, entry)
    replacement_password = "SECRET-pending-replacement-password"
    failed = _FakeValidator(
        error=OperationError.for_code(
            OperationStage.HA_MQTT_READY,
            "ha_mqtt_unavailable",
        ),
        gate=asyncio.Event(),
    )
    submitted = {
        **_BROKER_INPUT,
        CONF_MQTT_HOST: "replacement-broker.iot.example",
        CONF_MQTT_PASSWORD: replacement_password,
    }

    with patch.object(flow_gateway, "_broker_validator", return_value=failed):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            submitted,
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    assert failed.gate is not None
    failed.gate.set()
    retry = await _drain_progress(
        hass.config_entries.options,
        form["flow_id"],
    )
    assert retry["type"] is FlowResultType.FORM
    assert retry["errors"] == {"base": "ha_mqtt_unavailable"}
    assert replacement_password not in repr(retry)

    succeeded = _FakeValidator(gate=asyncio.Event())
    with patch.object(flow_gateway, "_broker_validator", return_value=succeeded):
        progress = await hass.config_entries.options.async_configure(
            retry["flow_id"],
            {
                **submitted,
                CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
            },
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    assert succeeded.gate is not None
    succeeded.gate.set()
    result = await _drain_progress(
        hass.config_entries.options,
        retry["flow_id"],
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data[CONF_MQTT_PASSWORD] == replacement_password
    assert len(succeeded.calls) == 1


async def test_populated_fleet_can_correct_guidance_only_broker_kind(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    original = dict(entry.data)
    form = await _start_fleet_broker_options(
        hass,
        entry,
        BrokerKind.OFFICIAL_MOSQUITTO,
    )
    validator = _FakeValidator(gate=asyncio.Event())

    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            {
                CONF_MQTT_HOST: entry.data[CONF_MQTT_HOST],
                CONF_MQTT_PORT: entry.data[CONF_MQTT_PORT],
                CONF_MQTT_USERNAME: entry.data[CONF_MQTT_USERNAME],
                CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
                ADVANCED_SECTION: {
                    CONF_MQTT_TLS_ENABLED: entry.data[CONF_MQTT_TLS_ENABLED],
                },
            },
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    assert validator.gate is not None
    validator.gate.set()
    await _wait_progress_done(hass.config_entries.options, form["flow_id"])
    add_flow = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={"source": "user"},
    )
    assert add_flow["type"] is FlowResultType.FORM
    with patch.object(
        ProvisioningJournal,
        "async_load",
        AsyncMock(side_effect=AssertionError("kind-only changes must not read the journal")),
    ) as load_journal:
        result = await hass.config_entries.options.async_configure(form["flow_id"])

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data == {
        **original,
        CONF_BROKER_KIND: BrokerKind.OFFICIAL_MOSQUITTO.value,
    }
    load_journal.assert_not_awaited()


async def test_fleet_broker_commit_rejects_ownership_envelope_drift(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    original_data = dict(entry.data)
    form = await _start_fleet_broker_options(hass, entry)
    validator = _FakeValidator(gate=asyncio.Event())

    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            {
                **_BROKER_INPUT,
                CONF_MQTT_HOST: "validated-broker.iot.example",
                CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
            },
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    hass.config_entries.async_update_entry(
        entry,
        unique_id="not-the-fleet-owner",
    )
    assert validator.gate is not None
    validator.gate.set()
    result = await _drain_progress(
        hass.config_entries.options,
        form["flow_id"],
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "invalid_parent"
    assert entry.data == original_data


async def test_fleet_broker_commit_handles_parent_removal_during_validation(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass)
    form = await _start_fleet_broker_options(hass, entry)
    validator = _FakeValidator(gate=asyncio.Event())

    with patch.object(flow_gateway, "_broker_validator", return_value=validator):
        progress = await hass.config_entries.options.async_configure(
            form["flow_id"],
            {
                **_BROKER_INPUT,
                CONF_MQTT_HOST: "validated-broker.iot.example",
                CONF_MQTT_PASSWORD: SECRET_UNCHANGED,
            },
        )
    assert progress["type"] is FlowResultType.SHOW_PROGRESS
    await hass.config_entries.async_remove(entry.entry_id)
    assert validator.gate is not None
    validator.gate.set()
    result = await _drain_progress(
        hass.config_entries.options,
        form["flow_id"],
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "invalid_parent"
    assert not hass.config_entries.async_entries(DOMAIN)


async def test_fleet_control_updates_only_parent_globals_once(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    original_panel = panel.as_dict()
    form = await _start_fleet_options_step(hass, entry, "ha_control")
    submitted = {
        CONF_HA_CONTROL_ENABLED: entry.data[CONF_HA_CONTROL_ENABLED],
        CONF_HA_CONTROL_LABEL: "Downstairs Brilliant",
        CONF_ROOM_OVERRIDES: json.dumps({"area-office": "Office"}),
        CONF_HA_CONTROL_DOMAINS: ["switch", "light"],
        CONF_MAX_MIRRORED_ENTITIES: 75,
    }
    original_update = hass.config_entries.async_update_entry

    with patch.object(
        hass.config_entries,
        "async_update_entry",
        wraps=original_update,
    ) as update_entry:
        result = await hass.config_entries.options.async_configure(
            form["flow_id"],
            submitted,
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert update_entry.call_count == 1
    assert entry.data[CONF_HA_CONTROL_ENABLED] is False
    assert entry.data[CONF_HA_CONTROL_LABEL] == "Downstairs Brilliant"
    assert entry.data[CONF_ROOM_OVERRIDES] == {"area-office": "Office"}
    assert entry.data[CONF_HA_CONTROL_DOMAINS] == ["light", "switch"]
    assert entry.data[CONF_MAX_MIRRORED_ENTITIES] == 75
    assert entry.subentries[panel.subentry_id].as_dict() == original_panel


async def test_installed_fleet_control_enablement_requires_agent_rollout(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    original_data = dict(entry.data)
    form = await _start_fleet_options_step(hass, entry, "ha_control")

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {
            CONF_HA_CONTROL_ENABLED: True,
            CONF_HA_CONTROL_LABEL: entry.data[CONF_HA_CONTROL_LABEL],
            CONF_ROOM_OVERRIDES: "{}",
            CONF_HA_CONTROL_DOMAINS: list(entry.data[CONF_HA_CONTROL_DOMAINS]),
            CONF_MAX_MIRRORED_ENTITIES: entry.data[CONF_MAX_MIRRORED_ENTITIES],
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "ha_control_change_requires_agent_rollout"
    assert entry.data == original_data


async def test_fleet_scenes_store_subentry_owner_and_slug_actions_only_on_parent(
    hass: HomeAssistant,
) -> None:
    office = _subentry()
    kitchen = _subentry(
        slug="kitchen",
        fingerprint=_OTHER_FINGERPRINT,
        public_key=_OTHER_PUBLIC_KEY,
        priority=2,
        subentry_id="panel-kitchen",
    )
    entry = _fleet_entry(hass, office, kitchen)
    original_subentries = {
        panel_id: panel.as_dict() for panel_id, panel in entry.subentries.items()
    }
    form = await _start_fleet_options_step(hass, entry, "scenes")
    actions = {
        "kitchen:movie": {
            "domain": "light",
            "service": "turn_on",
            "target": {"entity_id": "light.kitchen"},
            "data": {"brightness_pct": 60},
        }
    }
    original_update = hass.config_entries.async_update_entry

    with patch.object(
        hass.config_entries,
        "async_update_entry",
        wraps=original_update,
    ) as update_entry:
        result = await hass.config_entries.options.async_configure(
            form["flow_id"],
            {
                CONF_SCENE_PANEL: kitchen.subentry_id,
                CONF_SCENE_ACTIONS: json.dumps(actions),
            },
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert update_entry.call_count == 1
    assert entry.data[CONF_SCENE_PANEL] == kitchen.subentry_id
    assert entry.data[CONF_SCENE_ACTIONS] == actions
    assert {
        panel_id: panel.as_dict() for panel_id, panel in entry.subentries.items()
    } == original_subentries


async def test_fleet_scene_owner_rechecks_current_same_fleet_subentries(
    hass: HomeAssistant,
) -> None:
    office = _subentry()
    entry = _fleet_entry(hass, office)
    original_data = dict(entry.data)
    form = await _start_fleet_options_step(hass, entry, "scenes")
    hass.config_entries.async_remove_subentry(entry, office.subentry_id)

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {
            CONF_SCENE_PANEL: office.subentry_id,
            CONF_SCENE_ACTIONS: "{}",
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "parent_changed"
    assert entry.data == original_data


async def test_fleet_scenes_fail_closed_if_parent_is_removed(
    hass: HomeAssistant,
) -> None:
    office = _subentry()
    entry = _fleet_entry(hass, office)
    form = await _start_fleet_options_step(hass, entry, "scenes")
    await hass.config_entries.async_remove(entry.entry_id)

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {
            CONF_SCENE_PANEL: office.subentry_id,
            CONF_SCENE_ACTIONS: "{}",
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "invalid_parent"


async def test_fleet_defaults_are_owned_once_in_parent_options(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    original_panel = panel.as_dict()
    form = await _start_fleet_options_step(hass, entry, "fleet_defaults")

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {
            OPT_AUTO_REPAIR: False,
            OPT_OFFLINE_GRACE_MINUTES: 20,
            OPT_REPAIR_COOLDOWN_MINUTES: 180,
        },
    )

    assert result["type"] is FlowResultType.CREATE_ENTRY
    assert result["data"] == {
        OPT_AUTO_REPAIR: False,
        OPT_OFFLINE_GRACE_MINUTES: 20,
        OPT_REPAIR_COOLDOWN_MINUTES: 180,
    }
    assert entry.subentries[panel.subentry_id].as_dict() == original_panel


async def test_fleet_advanced_mesh_screen_defers_unsafe_live_reordering(
    hass: HomeAssistant,
) -> None:
    entry = _fleet_entry(hass, _subentry())
    advanced = await _start_fleet_options_step(hass, entry, "advanced")

    assert advanced["type"] is FlowResultType.MENU
    assert tuple(cast(Iterable[str], advanced["menu_options"])) == (
        "mesh_priorities",
        "dashboard_panel",
        "plugins",
    )
    result = await hass.config_entries.options.async_configure(
        advanced["flow_id"],
        {"next_step_id": "mesh_priorities"},
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "mesh_priority_change_requires_agent_rollout"


async def test_legacy_options_flow_remains_available_in_compatibility_mode(
    hass: HomeAssistant,
) -> None:
    entry = MockConfigEntry(
        domain=DOMAIN,
        version=CONFIG_ENTRY_VERSION,
        data={CONF_ENTRY_KIND: ENTRY_KIND_LEGACY_PENDING_CONSOLIDATION},
    )
    entry.add_to_hass(hass)

    result = await hass.config_entries.options.async_init(entry.entry_id)

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "init"


async def test_panel_reconfigure_menu_is_subentry_scoped(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)

    result = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL),
        context={
            "source": "reconfigure",
            "subentry_id": panel.subentry_id,
        },
    )

    assert result["type"] is FlowResultType.MENU
    assert result["step_id"] == "reconfigure"
    assert tuple(cast(Iterable[str], result["menu_options"])) == (
        "rename",
        "address",
        "repair_credentials",
        "components",
        "overrides",
        "rebind",
    )
    assert _ROOT_PASSWORD not in repr(result)
    assert _PUBLIC_KEY not in repr(result)


async def test_panel_rename_preserves_all_runtime_identity(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    original = dict(stored.data)
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "rename",
    )

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        {CONF_NAME: "Office Hall"},
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert stored.title == "Office Hall"
    assert stored.data == {**original, CONF_NAME: "Office Hall"}
    for key in (
        CONF_PANEL,
        CONF_IDENTITY_FINGERPRINT,
        CONF_SSH_HOST_KEY,
        CONF_MANAGEMENT_ID,
        CONF_MESH_PRIORITY,
    ):
        assert stored.data[key] == original[key]
    assert stored.unique_id == panel.unique_id


async def test_panel_address_rejects_changed_identity_before_password_authentication(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    original = dict(stored.data)
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "address",
    )
    inspect = AsyncMock()

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            AsyncMock(return_value=_identity(other=True)),
        ) as fetch_identity,
        patch.object(flow_gateway, "_async_inspect_candidate", inspect),
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {CONF_HOST: "replacement-office.iot.example"},
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "address"
    assert result["errors"] == {"base": "panel_identity_mismatch"}
    fetch_identity.assert_awaited_once_with("replacement-office.iot.example")
    inspect.assert_not_awaited()
    assert stored.data == original
    assert stored.data[CONF_ROOT_PASSWORD] not in repr(result)


async def test_panel_address_authenticates_only_after_existing_identity_matches(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    original = dict(stored.data)
    identity = _identity()
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "address",
    )
    inspect = AsyncMock(return_value=_facts(identity))

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            AsyncMock(return_value=identity),
        ),
        patch.object(flow_gateway, "_async_inspect_candidate", inspect),
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {CONF_HOST: "replacement-office.iot.example"},
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    inspect.assert_awaited_once_with(
        hass,
        "replacement-office.iot.example",
        original[CONF_ROOT_PASSWORD],
        identity,
        allow_aarch64=False,
    )
    assert stored.data == {
        **original,
        CONF_HOST: "replacement-office.iot.example",
    }
    assert stored.unique_id == panel.unique_id


@pytest.mark.parametrize("step", ["address", "repair_credentials"])
@pytest.mark.parametrize("consent", [None, False, True], ids=["missing", "off", "on"])
async def test_aarch64_panel_repair_uses_only_persisted_consent(
    hass: HomeAssistant, step: str, consent: bool | None
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    if consent is not None:
        hass.config_entries.async_update_subentry(
            entry, stored, data={**stored.data, CONF_ALLOW_AARCH64: consent}
        )
    original = dict(stored.data)
    identity = _identity()
    form = await _start_panel_reconfigure_step(hass, entry, stored, step)
    user_input = {CONF_HOST: "moved-office.iot.example"}
    if step == "repair_credentials":
        user_input[CONF_ROOT_PASSWORD] = "SECRET-repaired-password"

    async def inspect(*_args: object, allow_aarch64: bool = False) -> PanelFacts:
        if not allow_aarch64:
            raise PanelCompatibilityError("unsupported_architecture", architecture="aarch64")
        return replace(_facts(identity), model="i350", architecture="aarch64")

    probe = AsyncMock(side_effect=inspect)
    with (
        patch.object(flow_gateway, "async_fetch_host_identity", return_value=identity),
        patch.object(flow_gateway, "_async_inspect_candidate", probe),
    ):
        result = await hass.config_entries.subentries.async_configure(form["flow_id"], user_input)

    if consent is True:
        assert result["type"] is FlowResultType.ABORT
        assert result["reason"] == "reconfigure_successful"
        assert stored.data == {**original, **user_input}
        probe.assert_awaited_once_with(
            hass,
            user_input[CONF_HOST],
            user_input.get(CONF_ROOT_PASSWORD, original[CONF_ROOT_PASSWORD]),
            identity,
            allow_aarch64=True,
        )
    else:
        assert result["step_id"] == step
        assert result["errors"] == {"base": "unsupported_architecture"}
        assert stored.data == original
        assert probe.await_count == 1
        assert probe.await_args is not None
        assert probe.await_args.kwargs.get("allow_aarch64", False) is False
    assert "SECRET-repaired-password" not in repr(result)


@pytest.mark.parametrize("step", ["address", "repair_credentials"])
async def test_aarch64_panel_repair_rejects_replacement_before_consent_or_password(
    hass: HomeAssistant, step: str
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    hass.config_entries.async_update_subentry(
        entry, stored, data={**stored.data, CONF_ALLOW_AARCH64: True}
    )
    original = dict(stored.data)
    identity = _identity(other=True)
    form = await _start_panel_reconfigure_step(hass, entry, stored, step)
    user_input = {CONF_HOST: "replacement-office.iot.example"}
    if step == "repair_credentials":
        user_input[CONF_ROOT_PASSWORD] = "SECRET-replacement-password"
    probe = AsyncMock()
    with (
        patch.object(flow_gateway, "async_fetch_host_identity", return_value=identity),
        patch.object(flow_gateway, "_async_inspect_candidate", probe),
    ):
        result = await hass.config_entries.subentries.async_configure(form["flow_id"], user_input)
    assert result["step_id"] == step
    assert result["errors"] == {"base": "panel_identity_mismatch"}
    probe.assert_not_awaited()
    assert stored.data == original


async def test_aarch64_rebind_does_not_inherit_incumbent_consent(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    hass.config_entries.async_update_subentry(
        entry, stored, data={**stored.data, CONF_ALLOW_AARCH64: True}
    )
    original = dict(stored.data)
    runtime = FleetManager(hass, entry)
    entry.runtime_data = runtime
    candidate = _identity(other=True)
    form = await _start_panel_reconfigure_step(hass, entry, stored, "rebind")

    async def inspect(*_args: object, allow_aarch64: bool = False) -> PanelFacts:
        if not allow_aarch64:
            raise PanelCompatibilityError("unsupported_architecture", architecture="aarch64")
        return replace(_facts(candidate), model="i350", architecture="aarch64")

    probe = AsyncMock(side_effect=inspect)
    with (
        patch.object(flow_gateway, "async_fetch_host_identity", return_value=candidate),
        patch.object(flow_gateway, "_async_inspect_candidate", probe),
        patch.object(runtime, "async_rebind_panel", AsyncMock()) as rebind,
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {CONF_HOST: "replacement-panel.iot.example", CONF_ROOT_PASSWORD: _ROOT_PASSWORD},
        )
    assert result["step_id"] == "rebind"
    assert result["errors"] == {"base": "unsupported_architecture"}
    probe.assert_awaited_once_with(hass, "replacement-panel.iot.example", _ROOT_PASSWORD, candidate)
    rebind.assert_not_awaited()
    assert stored.data == original


async def test_panel_credential_repair_rechecks_identity_and_never_redisplays_secret(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    original = dict(stored.data)
    identity = _identity()
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "repair_credentials",
    )
    replacement_password = "SECRET-replacement-root-password"
    inspect = AsyncMock(return_value=_facts(identity))

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            AsyncMock(return_value=identity),
        ),
        patch.object(flow_gateway, "_async_inspect_candidate", inspect),
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {CONF_ROOT_PASSWORD: replacement_password},
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    inspect.assert_awaited_once_with(
        hass,
        original[CONF_HOST],
        replacement_password,
        identity,
        allow_aarch64=False,
    )
    assert stored.data == {
        **original,
        CONF_ROOT_PASSWORD: replacement_password,
    }
    assert replacement_password not in repr(result)
    assert original[CONF_ROOT_PASSWORD] not in repr(form)


async def test_panel_feature_overrides_are_allowlisted_and_preserve_resilience(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    hass.config_entries.async_update_subentry(
        entry,
        stored,
        data={
            **stored.data,
            CONF_FEATURE_OVERRIDES: {
                OPT_AUTO_REPAIR: False,
                OPT_OFFLINE_GRACE_MINUTES: 30,
            },
        },
    )
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "overrides",
    )
    certificate = ca_pem("public-ca")

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        {
            CONF_VOICE_WAKE_WORD: "hey_jarvis",
            CONF_VOICE_HA_HOST: "ha.internal",
            CONF_HUE_CA_CERT: certificate,
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert stored.data[CONF_FEATURE_OVERRIDES] == {
        OPT_AUTO_REPAIR: False,
        OPT_OFFLINE_GRACE_MINUTES: 30,
        CONF_VOICE_WAKE_WORD: "hey_jarvis",
        CONF_VOICE_HA_HOST: "ha.internal",
        CONF_HUE_CA_CERT: certificate,
    }


async def test_panel_overrides_store_agent_cadences_as_panel_config(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "overrides",
    )

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        {
            CONF_VOICE_WAKE_WORD: DEFAULT_VOICE_WAKE_WORD,
            CONF_VOICE_HA_HOST: "",
            CONF_HUE_CA_CERT: "",
            CONF_HOT_POLL_SECONDS: 5,
            CONF_RESYNC_SECONDS: 900,
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert stored.data[CONF_HOT_POLL_SECONDS] == 5
    assert stored.data[CONF_RESYNC_SECONDS] == 900
    assert CONF_HOT_POLL_SECONDS not in stored.data[CONF_FEATURE_OVERRIDES]
    assert CONF_RESYNC_SECONDS not in stored.data[CONF_FEATURE_OVERRIDES]


async def test_panel_overrides_clear_agent_cadences_from_next_render(
    hass: HomeAssistant,
) -> None:
    panel = _subentry(
        hot_poll_seconds=5,
        resync_seconds=900,
    )
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "overrides",
    )

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        {
            CONF_VOICE_WAKE_WORD: DEFAULT_VOICE_WAKE_WORD,
            CONF_VOICE_HA_HOST: "",
            CONF_HUE_CA_CERT: "",
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert CONF_HOT_POLL_SECONDS not in stored.data
    assert CONF_RESYNC_SECONDS not in stored.data

    manager = PanelManager(
        hass,
        FleetPanelStore(hass, entry, stored),
        FleetConfig.from_entry(entry),
        asyncio.Lock(),
    )
    env = manager._broker_release_settings().environment
    assert "HOT_POLL_SECONDS=" not in env
    assert "RESYNC_SECONDS=" not in env


@pytest.mark.parametrize(
    "submitted",
    (
        {
            CONF_VOICE_WAKE_WORD: "hey_jarvis",
            CONF_VOICE_HA_HOST: "",
            CONF_HUE_CA_CERT: "",
        },
        {
            CONF_VOICE_WAKE_WORD: DEFAULT_VOICE_WAKE_WORD,
            CONF_VOICE_HA_HOST: "ha.internal",
            CONF_HUE_CA_CERT: "",
        },
    ),
    ids=("wake-word", "ha-host"),
)
async def test_active_voice_blocks_override_changes_until_guided_rollout(
    hass: HomeAssistant,
    submitted: dict[str, object],
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    hass.config_entries.async_update_subentry(
        entry,
        stored,
        data={
            **stored.data,
            CONF_COMPONENTS: {
                **stored.data[CONF_COMPONENTS],
                COMPONENT_VOICE: True,
            },
            CONF_FEATURE_OVERRIDES: {
                CONF_VOICE_WAKE_WORD: DEFAULT_VOICE_WAKE_WORD,
                CONF_VOICE_HA_HOST: "",
                CONF_HUE_CA_CERT: "",
            },
        },
    )
    original = dict(stored.data)
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "overrides",
    )

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        submitted,
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "feature_override_change_requires_agent_rollout"
    assert stored.data == original


async def test_active_hue_recovery_blocks_ca_change_until_guided_rollout(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    hass.config_entries.async_update_subentry(
        entry,
        stored,
        data={
            **stored.data,
            CONF_COMPONENTS: {
                **stored.data[CONF_COMPONENTS],
                COMPONENT_HUE_CA: True,
            },
            CONF_FEATURE_OVERRIDES: {
                CONF_VOICE_WAKE_WORD: DEFAULT_VOICE_WAKE_WORD,
                CONF_VOICE_HA_HOST: "",
                CONF_HUE_CA_CERT: "",
            },
        },
    )
    original = dict(stored.data)
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "overrides",
    )

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        {
            CONF_VOICE_WAKE_WORD: DEFAULT_VOICE_WAKE_WORD,
            CONF_VOICE_HA_HOST: "",
            CONF_HUE_CA_CERT: _CA_PEM,
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "feature_override_change_requires_agent_rollout"
    assert stored.data == original


async def test_active_feature_override_noop_is_allowed_without_mutation(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    overrides = {
        CONF_VOICE_WAKE_WORD: "hey_jarvis",
        CONF_VOICE_HA_HOST: "ha.internal",
        CONF_HUE_CA_CERT: _CA_PEM,
    }
    hass.config_entries.async_update_subentry(
        entry,
        stored,
        data={
            **stored.data,
            CONF_COMPONENTS: {
                **stored.data[CONF_COMPONENTS],
                COMPONENT_VOICE: True,
                COMPONENT_HUE_CA: True,
            },
            CONF_FEATURE_OVERRIDES: overrides,
        },
    )
    original = dict(stored.data)
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "overrides",
    )

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        overrides,
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert stored.data == original


async def test_panel_override_commit_waits_for_fleet_lock_and_rejects_snapshot_race(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    original = dict(stored.data)
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "overrides",
    )
    operation_lock = _fleet_lock(hass)
    await operation_lock.acquire()
    commit_task = asyncio.create_task(
        hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {
                CONF_VOICE_WAKE_WORD: "hey_jarvis",
                CONF_VOICE_HA_HOST: "",
                CONF_HUE_CA_CERT: "",
            },
        )
    )
    try:
        await asyncio.sleep(0)
        assert not commit_task.done()
        raced = {
            **original,
            CONF_COMPONENTS: {
                **original[CONF_COMPONENTS],
                COMPONENT_VOICE: True,
            },
        }
        hass.config_entries.async_update_subentry(
            entry,
            stored,
            data=raced,
        )
    finally:
        operation_lock.release()
    result = await asyncio.wait_for(commit_task, timeout=1)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "parent_changed"
    assert stored.data == raced


def _catalog_runtime(
    hass: HomeAssistant,
) -> tuple[MockConfigEntry, ConfigSubentry, PanelManager]:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    entry.runtime_data = runtime = FleetManager(hass, entry)
    manager = _fleet_hue_manager(hass, entry, stored)
    runtime._panels[stored.subentry_id] = manager
    runtime._runtime_owned_panel_ids.add(stored.subentry_id)
    return entry, stored, manager


async def test_component_catalog_lifecycle(hass: HomeAssistant, payload_dir: Path) -> None:
    _write_hue_units(payload_dir)
    entry, stored, manager = _catalog_runtime(hass)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    configure = hass.config_entries.subentries.async_configure
    for enabled in (True, False):
        shell = FakeShell()
        with patch.object(manager, "_shell", return_value=shell) as connect:
            form = await _start_panel_reconfigure_step(hass, entry, stored, "components")
            assert form["type"] is FlowResultType.FORM
            assert stored.data[CONF_ROOT_PASSWORD] not in str(form)
            for invalid in (COMPONENT_BRIDGE, "ha_mirror", COMPONENT_VOICE, "unknown"):
                with pytest.raises(vol.Invalid):
                    form["data_schema"]({"component": invalid})
            flow_id = form["flow_id"]
            review = await configure(flow_id, {"component": COMPONENT_HUE_CA})
            assert review["step_id"] == "component_confirm"
            assert _FLEET_HUE_CA not in str(review)
            assert review["description_placeholders"] is not None
            assert review["description_placeholders"]["action"] == (
                "Install" if enabled else "Remove"
            )
            refused = await configure(flow_id, {"confirm": False})
            assert refused["errors"] == {"confirm": "confirmation_required"}
            connect.assert_not_called()
            progress = await configure(flow_id, {"confirm": True})
            assert progress["type"] is FlowResultType.SHOW_PROGRESS
            result = await _drain_progress(hass.config_entries.subentries, flow_id)
            assert result["reason"] == "reconfigure_successful"
            assert stored.data[CONF_COMPONENTS][COMPONENT_HUE_CA] is enabled
            assert stored.data[CONF_COMPONENTS][COMPONENT_WIFI_WATCHDOG]
            if enabled:
                assert _uploaded_hue_ca(shell).decode() == _FLEET_HUE_CA.strip()
            else:
                assert f"rm -f {PANEL_HUE_CA_CERT_FILE}" in shell.commands


async def test_component_catalog_requires_configured_ca(hass: HomeAssistant) -> None:
    entry, stored, manager = _catalog_runtime(hass)
    with patch.object(manager, "_shell") as connect:
        form = await _start_panel_reconfigure_step(hass, entry, stored, "components")
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"], {"component": COMPONENT_HUE_CA}
        )
        assert result["reason"] == "component_ca_missing"
        connect.assert_not_called()


async def test_component_catalog_failed_install_and_retry(
    hass: HomeAssistant, payload_dir: Path, caplog: pytest.LogCaptureFixture
) -> None:
    _write_hue_units(payload_dir)
    entry, stored, manager = _catalog_runtime(hass)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    configure = hass.config_entries.subentries.async_configure
    registry = ir.async_get(hass)
    issue = manager._component_issue_id(COMPONENT_HUE_CA)
    failure = "private transfer detail"
    for failed in (True, False):
        shell = FakeShell(put_dir_error=OSError(failure) if failed else None)
        with patch.object(manager, "_shell", return_value=shell):
            form = await _start_panel_reconfigure_step(hass, entry, stored, "components")
            flow_id = form["flow_id"]
            await configure(flow_id, {"component": COMPONENT_HUE_CA})
            await configure(flow_id, {"confirm": True})
            result = await _drain_progress(hass.config_entries.subentries, flow_id)
        assert result["reason"] == ("component_failed" if failed else "reconfigure_successful")
        assert stored.data[CONF_COMPONENTS][COMPONENT_HUE_CA] is not failed
        assert (registry.async_get_issue(DOMAIN, issue) is not None) is failed
        assert failure not in str(result) + caplog.text


@pytest.mark.parametrize("race", ["address", "ca", "manager"])
async def test_component_catalog_guards_snapshot_after_lock(hass: HomeAssistant, race: str) -> None:
    entry, stored, manager = _catalog_runtime(hass)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    form = await _start_panel_reconfigure_step(hass, entry, stored, "components")
    flow_id = form["flow_id"]
    configure = hass.config_entries.subentries.async_configure
    await configure(flow_id, {"component": COMPONENT_HUE_CA})
    with patch.object(manager, "_shell") as connect:
        async with _fleet_lock(hass):
            await configure(flow_id, {"confirm": True})
            await asyncio.sleep(0)
            if race == "ca":
                hass.config_entries.async_update_entry(
                    entry, data={**entry.data, CONF_HUE_CA_CERT: _ROTATED_HUE_CA}
                )
            elif race == "manager":
                entry.runtime_data._panels.clear()
            else:
                hass.config_entries.async_update_subentry(
                    entry, stored, data={**stored.data, CONF_HOST: "changed.example"}
                )
        result = await _drain_progress(hass.config_entries.subentries, flow_id)
        assert result["reason"] == "parent_changed"
        connect.assert_not_called()


@pytest.mark.parametrize("component", [COMPONENT_WIFI_WATCHDOG, COMPONENT_BUS_WATCHDOG])
async def test_component_catalog_watchdog_roundtrip(
    hass: HomeAssistant, payload_dir: Path, component: str
) -> None:
    entry, stored, manager = _catalog_runtime(hass)
    configure = hass.config_entries.subentries.async_configure
    for enabled in (False, True):
        shell = FakeShell()
        with patch.object(manager, "_shell", return_value=shell):
            form = await _start_panel_reconfigure_step(hass, entry, stored, "components")
            flow_id = form["flow_id"]
            await configure(flow_id, {"component": component})
            await configure(flow_id, {"confirm": True})
            result = await _drain_progress(hass.config_entries.subentries, flow_id)
        assert result["reason"] == "reconfigure_successful"
        assert stored.data[CONF_COMPONENTS][component] is enabled
        verb = "enable" if enabled else "disable"
        unit = "brilliant-" + component.replace("_", "-")
        assert any(cmd.startswith(f"systemctl {verb} --now {unit}") for cmd in shell.commands)


async def test_component_catalog_aborted_while_queued(hass: HomeAssistant) -> None:
    entry, stored, manager = _catalog_runtime(hass)
    form = await _start_panel_reconfigure_step(hass, entry, stored, "components")
    flow_id = form["flow_id"]
    flows = hass.config_entries.subentries
    await flows.async_configure(flow_id, {"component": COMPONENT_BUS_WATCHDOG})
    with patch.object(manager, "_shell", return_value=FakeShell()) as connect:
        async with _fleet_lock(hass):
            await flows.async_configure(flow_id, {"confirm": True})
            await asyncio.sleep(0)
            flows.async_abort(flow_id)
        await hass.async_block_till_done()
        connect.assert_not_called()
    assert stored.data[CONF_COMPONENTS][COMPONENT_BUS_WATCHDOG]


@pytest.mark.parametrize("component", [COMPONENT_WIFI_WATCHDOG, COMPONENT_BUS_WATCHDOG])
async def test_component_catalog_protects_retained_rollback(
    hass: HomeAssistant, component: str
) -> None:
    entry, stored, manager = _catalog_runtime(hass)
    form = await _start_panel_reconfigure_step(hass, entry, stored, "components")
    flow_id = form["flow_id"]
    configure = hass.config_entries.subentries.async_configure
    await configure(flow_id, {"component": component})
    shell = FakeShell()
    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(panel_ops, "baseline_retained", return_value=True) as baseline,
    ):
        await configure(flow_id, {"confirm": True})
        result = await _drain_progress(hass.config_entries.subentries, flow_id)
    assert result["reason"] == "component_baseline_retained"
    baseline.assert_awaited_once()
    assert not shell.commands
    assert stored.data[CONF_COMPONENTS][component] is True


async def test_rebind_field_error_preserves_only_valid_replacement_host(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "rebind",
    )
    submitted_password = "SECRET-invalid-rebind-password\n"

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        {
            CONF_HOST: "replacement-panel.iot.example",
            CONF_ROOT_PASSWORD: submitted_password,
        },
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "rebind"
    assert result["errors"] == {CONF_ROOT_PASSWORD: "invalid_value"}
    assert _schema_defaults(result) == {
        CONF_HOST: "replacement-panel.iot.example",
    }
    assert submitted_password not in repr(result)
    assert CONF_ROOT_PASSWORD not in _schema_defaults(result)
    assert stored.data[CONF_HOST] == "office.iot.example"


async def test_explicit_rebind_verifies_new_identity_then_requires_confirmation(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    expected = PanelConfig.from_subentry(stored)
    runtime = FleetManager(hass, entry)
    entry.runtime_data = runtime
    candidate = _identity(other=True)
    replacement_password = "SECRET-rebind-root-password"
    rebind_panel = AsyncMock()
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "rebind",
    )
    fetch_identity = AsyncMock(side_effect=(candidate, candidate))
    inspect = AsyncMock(return_value=_facts(candidate))

    with (
        patch.object(flow_gateway, "async_fetch_host_identity", fetch_identity),
        patch.object(flow_gateway, "_async_inspect_candidate", inspect),
        patch.object(runtime, "async_rebind_panel", rebind_panel),
    ):
        confirm = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {
                CONF_HOST: "replacement-panel.iot.example",
                CONF_ROOT_PASSWORD: replacement_password,
            },
        )
        assert confirm["type"] is FlowResultType.FORM
        assert confirm["step_id"] == "rebind_confirm"
        placeholders = cast(
            Mapping[str, str],
            confirm["description_placeholders"],
        )
        assert placeholders["old_fingerprint"] == _FINGERPRINT
        assert placeholders["new_fingerprint"] == _OTHER_FINGERPRINT
        assert replacement_password not in repr(confirm)
        assert candidate.public_key not in repr(confirm)
        rebind_panel.assert_not_awaited()

        result = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {"confirm": True},
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert [awaited.args for awaited in fetch_identity.await_args_list] == [
        ("replacement-panel.iot.example",),
        ("replacement-panel.iot.example",),
    ]
    inspect.assert_awaited_once_with(
        hass,
        "replacement-panel.iot.example",
        replacement_password,
        candidate,
    )
    rebind_panel.assert_awaited_once_with(
        panel.subentry_id,
        expected,
        host="replacement-panel.iot.example",
        root_password=replacement_password,
        candidate=candidate,
    )


async def test_explicit_rebind_rejects_current_or_duplicate_identity_before_auth(
    hass: HomeAssistant,
) -> None:
    office = _subentry()
    kitchen = _subentry(
        slug="kitchen",
        fingerprint=_OTHER_FINGERPRINT,
        public_key=_OTHER_PUBLIC_KEY,
        priority=2,
        subentry_id="panel-kitchen",
    )
    entry = _fleet_entry(hass, office, kitchen)

    for identity, expected_type, expected_code in (
        (_identity(), FlowResultType.FORM, "rebind_identity_unchanged"),
        (_identity(other=True), FlowResultType.ABORT, "already_configured"),
    ):
        form = await _start_panel_reconfigure_step(
            hass,
            entry,
            entry.subentries[office.subentry_id],
            "rebind",
        )
        inspect = AsyncMock()
        with (
            patch.object(
                flow_gateway,
                "async_fetch_host_identity",
                AsyncMock(return_value=identity),
            ),
            patch.object(flow_gateway, "_async_inspect_candidate", inspect),
        ):
            result = await hass.config_entries.subentries.async_configure(
                form["flow_id"],
                {
                    CONF_HOST: "replacement-panel.iot.example",
                    CONF_ROOT_PASSWORD: "SECRET-unused-rebind-password",
                },
            )

        assert result["type"] is expected_type
        if expected_type is FlowResultType.FORM:
            assert result["errors"] == {"base": expected_code}
        else:
            assert result["reason"] == expected_code
            assert result["description_placeholders"] == {
                "subentry_id": kitchen.subentry_id,
                "panel_name": kitchen.title,
            }
        inspect.assert_not_awaited()
        assert "SECRET-unused-rebind-password" not in repr(result)


async def test_explicit_rebind_allows_target_reserved_management_identity(
    hass: HomeAssistant,
) -> None:
    """A logical panel may return to the physical identity it continues to own."""
    rebound = _subentry(
        fingerprint=_OTHER_FINGERPRINT,
        public_key=_OTHER_PUBLIC_KEY,
        management_id=_FINGERPRINT,
    )
    entry = _fleet_entry(hass, rebound)
    stored = entry.subentries[rebound.subentry_id]
    original = dict(stored.data)
    candidate = _identity()
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "rebind",
    )

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            AsyncMock(return_value=candidate),
        ),
        patch.object(
            flow_gateway,
            "_async_inspect_candidate",
            AsyncMock(return_value=_facts(candidate)),
        ),
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {
                CONF_HOST: "restored-office.iot.example",
                CONF_ROOT_PASSWORD: "SECRET-restored-root-password",
            },
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "rebind_confirm"
    placeholders = cast(Mapping[str, str], result["description_placeholders"])
    assert placeholders["old_fingerprint"] == _OTHER_FINGERPRINT
    assert placeholders["new_fingerprint"] == _FINGERPRINT
    assert stored.data == original
    assert "SECRET-restored-root-password" not in repr(result)
    assert candidate.public_key not in repr(result)


async def test_explicit_rebind_rejects_another_panels_reserved_management_identity(
    hass: HomeAssistant,
) -> None:
    """Target exclusion must not release an identity reserved by another owner."""
    office = _subentry(
        fingerprint=_OTHER_FINGERPRINT,
        public_key=_OTHER_PUBLIC_KEY,
        management_id=_OTHER_FINGERPRINT,
    )
    kitchen = _subentry(
        slug="kitchen",
        fingerprint=_THIRD_FINGERPRINT,
        public_key=_THIRD_PUBLIC_KEY,
        priority=2,
        subentry_id="panel-kitchen",
        management_id=_FINGERPRINT,
    )
    entry = _fleet_entry(hass, office, kitchen)
    stored = entry.subentries[office.subentry_id]
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "rebind",
    )

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            AsyncMock(return_value=_identity()),
        ),
        patch.object(flow_gateway, "_async_inspect_candidate", AsyncMock()),
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {
                CONF_HOST: "reserved-kitchen-identity.iot.example",
                CONF_ROOT_PASSWORD: "SECRET-unused-rebind-password",
            },
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "already_configured"
    assert result["description_placeholders"] == {
        "subentry_id": kitchen.subentry_id,
        "panel_name": kitchen.title,
    }
    assert "SECRET-unused-rebind-password" not in repr(result)


async def test_explicit_rebind_requires_positive_confirmation_without_mutation(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    runtime = FleetManager(hass, entry)
    entry.runtime_data = runtime
    candidate = _identity(other=True)
    rebind_panel = AsyncMock()
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "rebind",
    )

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            AsyncMock(return_value=candidate),
        ),
        patch.object(
            flow_gateway,
            "_async_inspect_candidate",
            AsyncMock(return_value=_facts(candidate)),
        ),
        patch.object(runtime, "async_rebind_panel", rebind_panel),
    ):
        confirm = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {
                CONF_HOST: "replacement-panel.iot.example",
                CONF_ROOT_PASSWORD: "SECRET-rebind-root-password",
            },
        )
        result = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {"confirm": False},
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "rebind_confirm"
    assert result["errors"] == {"confirm": "confirmation_required"}
    rebind_panel.assert_not_awaited()
    assert stored.data[CONF_IDENTITY_FINGERPRINT] == _FINGERPRINT


async def test_explicit_rebind_rechecks_identity_at_confirmation(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    runtime = FleetManager(hass, entry)
    entry.runtime_data = runtime
    candidate = _identity(other=True)
    rebind_panel = AsyncMock()
    fetch_identity = AsyncMock(side_effect=(candidate, _identity()))
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "rebind",
    )

    with (
        patch.object(flow_gateway, "async_fetch_host_identity", fetch_identity),
        patch.object(
            flow_gateway,
            "_async_inspect_candidate",
            AsyncMock(return_value=_facts(candidate)),
        ),
        patch.object(runtime, "async_rebind_panel", rebind_panel),
    ):
        confirm = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {
                CONF_HOST: "replacement-panel.iot.example",
                CONF_ROOT_PASSWORD: "SECRET-rebind-root-password",
            },
        )
        result = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {"confirm": True},
        )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "rebind_confirm"
    assert result["errors"] == {"base": "rebind_identity_changed"}
    rebind_panel.assert_not_awaited()
    assert stored.data[CONF_IDENTITY_FINGERPRINT] == _FINGERPRINT
    assert "SECRET-rebind-root-password" not in repr(result)


@pytest.mark.parametrize(
    ("manager_code", "reason"),
    (
        ("panel_rebind_identity_changed", "rebind_identity_changed"),
        ("panel_rebind_identity_unreachable", "cannot_connect"),
        (
            "panel_rebind_blocked_by_panel_onboarding",
            "rebind_blocked_by_panel_onboarding",
        ),
    ),
)
async def test_explicit_rebind_maps_locked_manager_failures(
    hass: HomeAssistant,
    manager_code: str,
    reason: str,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    runtime = FleetManager(hass, entry)
    entry.runtime_data = runtime
    candidate = _identity(other=True)
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "rebind",
    )
    rebind_panel = AsyncMock(side_effect=EntryDataError(manager_code))

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            AsyncMock(side_effect=(candidate, candidate)),
        ),
        patch.object(
            flow_gateway,
            "_async_inspect_candidate",
            AsyncMock(return_value=_facts(candidate)),
        ),
        patch.object(runtime, "async_rebind_panel", rebind_panel),
    ):
        confirm = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {
                CONF_HOST: "replacement-panel.iot.example",
                CONF_ROOT_PASSWORD: "SECRET-rebind-root-password",
            },
        )
        result = await hass.config_entries.subentries.async_configure(
            confirm["flow_id"],
            {"confirm": True},
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == reason
    assert stored.data[CONF_IDENTITY_FINGERPRINT] == _FINGERPRINT
    assert "SECRET-rebind-root-password" not in repr(result)


async def test_fleet_reconfigure_aborts_without_indexing_panel_secrets(
    hass: HomeAssistant,
) -> None:
    """Task 5 keeps fleet reconfigure outside the legacy panel-only boundary."""
    entry = _fleet_entry(hass)

    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={
            "source": "reconfigure",
            "entry_id": entry.entry_id,
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_not_supported"
    assert _BROKER_PASSWORD not in repr(result)


_RECONFIGURE_MENU = (
    "reconfigure_connection",
    "reconfigure_mqtt",
    "reconfigure_components",
    "reconfigure_ha_control",
    "reconfigure_advanced",
)


async def _open_legacy_reconfigure_step(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    step_id: str,
) -> dict[str, Any]:
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={
            "source": "reconfigure",
            "entry_id": entry.entry_id,
        },
    )
    assert result["type"] is FlowResultType.MENU
    return cast(
        dict[str, Any],
        await hass.config_entries.flow.async_configure(
            result["flow_id"],
            {"next_step_id": step_id},
        ),
    )


async def _submit_legacy_reconfigure(
    hass: HomeAssistant,
    form: Mapping[str, Any],
    user_input: dict[str, Any],
    apply: AsyncMock,
) -> dict[str, Any]:
    """Submit one reconfigure section with the SSH apply and reload isolated."""
    with (
        patch.object(flow_gateway, "_apply_config", apply),
        patch(
            "custom_components.brilliant_mqtt.async_setup_entry",
            AsyncMock(return_value=True),
        ),
        patch(
            "custom_components.brilliant_mqtt.async_unload_entry",
            AsyncMock(return_value=True),
        ),
    ):
        result = await hass.config_entries.flow.async_configure(
            form["flow_id"],
            user_input,
        )
        await hass.async_block_till_done()
    return cast(dict[str, Any], result)


async def test_legacy_reconfigure_is_a_menu_of_focused_sections(
    hass: HomeAssistant,
) -> None:
    """Reconfigure offers focused sections instead of one wall of inputs."""
    entry = _legacy_entry(hass)
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={
            "source": "reconfigure",
            "entry_id": entry.entry_id,
        },
    )

    assert result["type"] is FlowResultType.MENU
    assert tuple(cast(Iterable[str], result["menu_options"])) == _RECONFIGURE_MENU
    assert _ROOT_PASSWORD not in repr(result)
    assert _BROKER_PASSWORD not in repr(result)


async def test_legacy_reconfigure_connection_blank_password_reuses_stored_secret(
    hass: HomeAssistant,
) -> None:
    """The connection step prefills the host and keeps the stored root password."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_connection")

    assert form["type"] is FlowResultType.FORM
    assert form["step_id"] == "reconfigure_connection"
    defaults = _schema_defaults(form)
    assert defaults[CONF_HOST] == "office.iot.example"
    assert defaults[CONF_ROOT_PASSWORD] == ""
    selector = _schema_validator(form, CONF_ROOT_PASSWORD)
    assert isinstance(selector, TextSelector)
    assert selector.config["type"] == TextSelectorType.PASSWORD
    assert _ROOT_PASSWORD not in repr(form)

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {CONF_HOST: "office.iot.example", CONF_ROOT_PASSWORD: ""},
        apply,
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert apply.await_count == 1
    call = apply.await_args
    assert call is not None
    assert call.args[1] == "office.iot.example"
    assert call.args[2] == _ROOT_PASSWORD
    assert call.kwargs["pinned_key"] == _PUBLIC_KEY
    assert call.kwargs["expected_panel"] == "office"
    assert entry.data[CONF_ROOT_PASSWORD] == _ROOT_PASSWORD
    assert entry.data[CONF_MQTT_PASSWORD] == _BROKER_PASSWORD


async def test_legacy_reconfigure_connection_new_password_is_stored(
    hass: HomeAssistant,
) -> None:
    """A typed replacement root password is offered over SSH and then stored."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_connection")

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {CONF_HOST: "office.iot.example", CONF_ROOT_PASSWORD: "rotated-root-password"},
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    call = apply.await_args
    assert call is not None
    assert call.args[2] == "rotated-root-password"
    assert entry.data[CONF_ROOT_PASSWORD] == "rotated-root-password"


async def test_legacy_reconfigure_completion_updates_without_flow_reload(
    hass: HomeAssistant,
) -> None:
    """Completing a section persists data and aborts; only the listener may reload."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_connection")

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    with patch.object(hass.config_entries, "async_schedule_reload") as schedule_reload:
        result = await _submit_legacy_reconfigure(
            hass,
            form,
            {CONF_HOST: "office-moved.iot.example", CONF_ROOT_PASSWORD: ""},
            apply,
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data[CONF_HOST] == "office-moved.iot.example"
    schedule_reload.assert_not_called()


async def test_legacy_reconfigure_applies_via_update_listener_without_reload(
    hass: HomeAssistant,
) -> None:
    """SSH-password and MQTT-endpoint edits live-apply via the update listener alone."""
    entry = _legacy_entry(hass)
    fleet = FleetManager(hass, entry)

    async def noop(manager: PanelManager) -> None:
        return None

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    with (
        patch(
            "custom_components.brilliant_mqtt.fleet_manager.mqtt.is_connected",
            return_value=True,
        ),
        patch(
            "custom_components.brilliant_mqtt.fleet_manager.mqtt.async_subscribe_connection_status",
            return_value=Mock(),
        ),
        patch.object(PanelManager, "async_setup", noop),
        patch.object(PanelManager, "async_shutdown", noop),
        patch.object(hass.config_entries, "async_schedule_reload") as schedule_reload,
    ):
        await fleet.async_setup()
        assert fleet._update_unsub is not None

        form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_connection")
        result = await _submit_legacy_reconfigure(
            hass,
            form,
            {CONF_HOST: "office.iot.example", CONF_ROOT_PASSWORD: "rotated-root-password"},
            apply,
        )
        assert result["reason"] == "reconfigure_successful"

        form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_mqtt")
        result = await _submit_legacy_reconfigure(
            hass,
            form,
            {
                CONF_MQTT_HOST: "mqtt-new.iot.example",
                CONF_MQTT_PORT: 8883,
                CONF_MQTT_USERNAME: "brilliant-fleet",
                CONF_MQTT_PASSWORD: "",
            },
            apply,
        )
        assert result["reason"] == "reconfigure_successful"

        assert entry.data[CONF_ROOT_PASSWORD] == "rotated-root-password"
        assert entry.data[CONF_MQTT_HOST] == "mqtt-new.iot.example"
        assert entry.data[CONF_MQTT_PORT] == 8883
        assert entry.data[CONF_MQTT_PASSWORD] == _BROKER_PASSWORD
        manager = fleet.panels[entry.entry_id]
        assert manager.store.data[CONF_ROOT_PASSWORD] == "rotated-root-password"
        assert manager.fleet.broker.host == "mqtt-new.iot.example"
        schedule_reload.assert_not_called()
        await fleet.async_shutdown()


async def test_legacy_reconfigure_mqtt_blank_password_reuses_stored_secret(
    hass: HomeAssistant,
) -> None:
    """The MQTT step prefills broker fields and keeps the stored password."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_mqtt")

    assert form["step_id"] == "reconfigure_mqtt"
    defaults = _schema_defaults(form)
    assert defaults[CONF_MQTT_HOST] == "mqtt.iot.example"
    assert defaults[CONF_MQTT_PORT] == 1883
    assert defaults[CONF_MQTT_USERNAME] == "brilliant-fleet"
    assert defaults[CONF_MQTT_PASSWORD] == ""
    assert _BROKER_PASSWORD not in repr(form)

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {
            CONF_MQTT_HOST: "replacement.iot.example",
            CONF_MQTT_PORT: 1883,
            CONF_MQTT_USERNAME: "brilliant-fleet",
            CONF_MQTT_PASSWORD: "",
        },
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    call = apply.await_args
    assert call is not None
    assert call.args[2] == _ROOT_PASSWORD
    env = call.kwargs["env_content"]
    assert "replacement.iot.example" in env
    assert _BROKER_PASSWORD in env
    assert entry.data[CONF_MQTT_HOST] == "replacement.iot.example"
    assert entry.data[CONF_MQTT_PASSWORD] == _BROKER_PASSWORD
    assert entry.data[CONF_HOST] == "office.iot.example"


async def test_legacy_reconfigure_secrets_are_masked_and_never_redisplayed(
    hass: HomeAssistant,
) -> None:
    """Stored and just-submitted credentials never become schema defaults."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_connection")

    with patch.object(
        flow_gateway,
        "_apply_config",
        side_effect=OSError("transient connection failure"),
    ):
        result = await hass.config_entries.flow.async_configure(
            form["flow_id"],
            {
                CONF_HOST: "office.iot.example",
                CONF_ROOT_PASSWORD: "SECRET-new-root-password",
            },
        )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "cannot_connect"}
    assert "SECRET-new-root-password" not in repr(result)
    assert _ROOT_PASSWORD not in repr(result)
    assert _schema_defaults(result).get(CONF_ROOT_PASSWORD, "") == ""
    assert entry.data[CONF_ROOT_PASSWORD] == _ROOT_PASSWORD


async def test_legacy_reconfigure_connection_whitespace_password_reuses_stored_secret(
    hass: HomeAssistant,
) -> None:
    """A root password of only spaces means "keep current", never a new credential."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_connection")

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {CONF_HOST: "office.iot.example", CONF_ROOT_PASSWORD: "   "},
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    call = apply.await_args
    assert call is not None
    assert call.args[2] == _ROOT_PASSWORD
    assert entry.data[CONF_ROOT_PASSWORD] == _ROOT_PASSWORD


async def test_legacy_reconfigure_mqtt_whitespace_password_reuses_stored_secret(
    hass: HomeAssistant,
) -> None:
    """A whitespace-only broker password is never stored nor pushed to the panel."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_mqtt")

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {
            CONF_MQTT_HOST: "mqtt.iot.example",
            CONF_MQTT_PORT: 1883,
            CONF_MQTT_USERNAME: "brilliant-fleet",
            CONF_MQTT_PASSWORD: " ",
        },
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    call = apply.await_args
    assert call is not None
    assert _BROKER_PASSWORD in call.kwargs["env_content"]
    assert entry.data[CONF_MQTT_PASSWORD] == _BROKER_PASSWORD


async def test_legacy_reconfigure_mqtt_new_password_is_applied_and_stored(
    hass: HomeAssistant,
) -> None:
    """A non-blank broker password replaces the stored one and reaches the panel."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_mqtt")

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {
            CONF_MQTT_HOST: "mqtt.iot.example",
            CONF_MQTT_PORT: 1883,
            CONF_MQTT_USERNAME: "brilliant-fleet",
            CONF_MQTT_PASSWORD: "rotated-broker-password",
        },
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    call = apply.await_args
    assert call is not None
    env = call.kwargs["env_content"]
    assert "rotated-broker-password" in env
    assert _BROKER_PASSWORD not in env
    assert entry.data[CONF_MQTT_PASSWORD] == "rotated-broker-password"


@pytest.mark.parametrize(
    ("error", "code"),
    (
        (flow_gateway._WrongPanelError("kitchen"), "wrong_panel"),
        (asyncssh.HostKeyNotVerifiable("host key changed"), "host_key_changed"),
    ),
)
async def test_legacy_reconfigure_section_refuses_an_unproven_panel(
    hass: HomeAssistant,
    error: Exception,
    code: str,
) -> None:
    """A foreign panel or a rotated host key fails closed and stores nothing."""
    entry = _legacy_entry(hass)
    original = dict(entry.data)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_connection")

    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {CONF_HOST: "office.iot.example", CONF_ROOT_PASSWORD: "rotated-root-password"},
        AsyncMock(side_effect=error),
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": code}
    assert dict(entry.data) == original


async def test_legacy_reconfigure_section_fails_closed_without_a_stored_pin(
    hass: HomeAssistant,
) -> None:
    """An unpinned same-host entry never re-offers the root password over SSH."""
    entry = _legacy_entry(hass)
    hass.config_entries.async_update_entry(
        entry,
        data={key: value for key, value in entry.data.items() if key != CONF_SSH_HOST_KEY},
    )
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_connection")

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {CONF_HOST: "office.iot.example", CONF_ROOT_PASSWORD: "rotated-root-password"},
        apply,
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "host_key_changed"}
    apply.assert_not_awaited()
    assert CONF_SSH_HOST_KEY not in entry.data
    assert entry.data[CONF_ROOT_PASSWORD] == _ROOT_PASSWORD


async def test_legacy_reconfigure_keeps_c0_only_control_char_parity(
    hass: HomeAssistant,
) -> None:
    """These steps reject C0 controls but still accept DEL, exactly as before the split."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_connection")

    rejected = await _submit_legacy_reconfigure(
        hass,
        form,
        {CONF_HOST: "office.iot.example", CONF_ROOT_PASSWORD: "bad\x1fpassword"},
        AsyncMock(return_value=_PUBLIC_KEY),
    )

    assert rejected["type"] is FlowResultType.FORM
    assert rejected["errors"] == {CONF_ROOT_PASSWORD: "invalid_value"}
    assert entry.data[CONF_ROOT_PASSWORD] == _ROOT_PASSWORD

    accepted = await _submit_legacy_reconfigure(
        hass,
        rejected,
        {CONF_HOST: "office.iot.example", CONF_ROOT_PASSWORD: "kept\x7fpassword"},
        AsyncMock(return_value=_PUBLIC_KEY),
    )

    assert accepted["reason"] == "reconfigure_successful"
    assert entry.data[CONF_ROOT_PASSWORD] == "kept\x7fpassword"


def test_config_flow_entry_module_exposes_only_the_ha_required_flow_classes() -> None:
    """Home Assistant needs the flow classes here; nothing else is a patch target."""
    assert set(config_flow.__all__) == {
        "BrilliantMqttConfigFlow",
        "PanelSubentryFlow",
    }
    assert not hasattr(config_flow, "REGISTRY")


async def test_legacy_reconfigure_components_prefill_and_no_change_is_push_only(
    hass: HomeAssistant,
) -> None:
    """The components step prefills installed state; a no-change save runs no ops."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_components")

    assert form["step_id"] == "reconfigure_components"
    defaults = _schema_defaults(form)
    assert defaults[COMPONENT_WIFI_WATCHDOG] is True
    assert defaults[COMPONENT_BUS_WATCHDOG] is True
    assert defaults[COMPONENT_VOICE] is False
    assert defaults[CONF_VOICE_WAKE_WORD] == DEFAULT_VOICE_WAKE_WORD

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    session = AsyncMock()
    with patch.object(flow_gateway, "_panel_session", session):
        result = await _submit_legacy_reconfigure(
            hass,
            form,
            dict(defaults),
            apply,
        )

    assert result["reason"] == "reconfigure_successful"
    session.assert_not_called()
    components = entry.data[CONF_COMPONENTS]
    assert components[COMPONENT_BRIDGE] is True
    assert components[COMPONENT_WIFI_WATCHDOG] is True
    assert components[COMPONENT_VOICE] is False


async def test_legacy_reconfigure_components_diff_installs_with_stored_secrets(
    hass: HomeAssistant,
) -> None:
    """Enabling a component installs it using the stored SSH credential."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_components")
    defaults = _schema_defaults(form)

    install = AsyncMock()
    voice = replace(REGISTRY[COMPONENT_VOICE], install=install)
    session_passwords: list[str] = []

    @asynccontextmanager
    async def fake_session(
        _hass: HomeAssistant,
        _host: str,
        password: str,
        _key: str | None,
    ) -> AsyncIterator[object]:
        session_passwords.append(password)
        yield object()

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    with (
        patch.object(flow_gateway, "_panel_session", fake_session),
        patch.dict(REGISTRY, {COMPONENT_VOICE: voice}),
    ):
        result = await _submit_legacy_reconfigure(
            hass,
            form,
            {**defaults, COMPONENT_VOICE: True},
            apply,
        )

    assert result["reason"] == "reconfigure_successful"
    install.assert_awaited_once()
    assert session_passwords == [_ROOT_PASSWORD]
    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is True


async def test_legacy_reconfigure_ha_control_updates_globals_and_fans_out(
    hass: HomeAssistant,
) -> None:
    """The HA-control step updates globals here and on every other entry."""
    entry = _legacy_entry(hass)
    other = MockConfigEntry(
        domain=DOMAIN,
        title="Other Brilliant panel",
        version=CONFIG_ENTRY_VERSION,
        data={
            **_fleet_data(),
            CONF_ENTRY_KIND: ENTRY_KIND_LEGACY_PENDING_CONSOLIDATION,
            CONF_HOST: "kitchen.iot.example",
            CONF_ROOT_PASSWORD: "kitchen-root-password",
            CONF_SSH_HOST_KEY: _OTHER_PUBLIC_KEY,
            CONF_PANEL: "kitchen",
            CONF_MESH_PRIORITY: 2,
            CONF_SCENE_PANEL: "kitchen",
        },
    )
    other.add_to_hass(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_ha_control")

    assert form["step_id"] == "reconfigure_ha_control"
    defaults = _schema_defaults(form)
    assert defaults[CONF_HA_CONTROL_LABEL] == DEFAULT_HA_CONTROL_LABEL

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {
            **defaults,
            CONF_HA_CONTROL_ENABLED: True,
            CONF_HA_CONTROL_LABEL: "Panels",
        },
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    assert entry.data[CONF_HA_CONTROL_ENABLED] is True
    assert entry.data[CONF_HA_CONTROL_LABEL] == "Panels"
    assert other.data[CONF_HA_CONTROL_ENABLED] is True
    assert other.data[CONF_HA_CONTROL_LABEL] == "Panels"
    assert other.data[CONF_ROOT_PASSWORD] == "kitchen-root-password"


@pytest.mark.parametrize(
    ("label", "accepted"),
    (
        ("Pan\u001fels", False),
        ("Pan\u007fels", True),
        ("Pan\u0085els", True),
        ("Pan\u009bels", True),
    ),
    ids=("c0-unit-separator", "del", "c1-nel", "c1-csi"),
)
async def test_legacy_reconfigure_ha_control_label_keeps_c0_only_parity(
    hass: HomeAssistant,
    label: str,
    accepted: bool,
) -> None:
    """The HA-control label rejects C0 only, exactly as the pre-split step did.

    Each control character sits mid-string: ``str.strip()`` treats U+001C-U+001F
    and U+0085 as whitespace, so a trailing one would be silently removed before
    the label is ever validated.
    """
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_ha_control")

    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {**_schema_defaults(form), CONF_HA_CONTROL_LABEL: label},
        AsyncMock(return_value=_PUBLIC_KEY),
    )

    if accepted:
        assert result["reason"] == "reconfigure_successful"
        assert entry.data[CONF_HA_CONTROL_LABEL] == label
    else:
        assert result["type"] is FlowResultType.FORM
        assert result["errors"] == {CONF_HA_CONTROL_LABEL: "invalid_value"}
        assert entry.data[CONF_HA_CONTROL_LABEL] == DEFAULT_HA_CONTROL_LABEL


@pytest.mark.parametrize(
    "label",
    ("Panels\u001f", "Panels\t", "Panels\r"),
    ids=("trailing-unit-separator", "trailing-tab", "trailing-carriage-return"),
)
async def test_legacy_reconfigure_ha_control_label_gate_reads_the_raw_value(
    hass: HomeAssistant,
    label: str,
) -> None:
    """A trailing C0 character is rejected even though str.strip() would hide it.

    str.strip() discards U+0009-U+000D and U+001C-U+001F, so the stripped check
    inside _validated_control_input only ever sees "Panels" here and accepts it.
    Only the raw-value gate in async_step_reconfigure_ha_control can reject
    these, which is what makes that gate load-bearing rather than redundant.
    """
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_ha_control")
    assert label.strip() == "Panels"

    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {**_schema_defaults(form), CONF_HA_CONTROL_LABEL: label},
        AsyncMock(return_value=_PUBLIC_KEY),
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {CONF_HA_CONTROL_LABEL: "invalid_value"}
    assert entry.data[CONF_HA_CONTROL_LABEL] == DEFAULT_HA_CONTROL_LABEL


@pytest.mark.parametrize(
    ("marker", "accepted"),
    (
        ("\u001f", False),
        ("\u007f", True),
        ("\u0085", True),
        ("\u009b", True),
    ),
    ids=("c0-unit-separator", "del", "c1-nel", "c1-csi"),
)
async def test_legacy_reconfigure_ha_control_json_keeps_c0_only_parity(
    hass: HomeAssistant,
    marker: str,
    accepted: bool,
) -> None:
    """Room-override and scene-action JSON reject C0 only, as before the split."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_ha_control")
    overrides = {"area-office": f"Office{marker}Suite"}
    actions = {
        "office:scene-1": {
            "domain": "light",
            "service": "turn_on",
            "target": {"entity_id": "light.office"},
            "data": {"note": f"soft{marker}glow"},
        }
    }

    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {
            **_schema_defaults(form),
            CONF_ROOM_OVERRIDES: json.dumps(overrides),
            CONF_SCENE_ACTIONS: json.dumps(actions),
        },
        AsyncMock(return_value=_PUBLIC_KEY),
    )

    if accepted:
        assert result["reason"] == "reconfigure_successful"
        assert entry.data[CONF_ROOM_OVERRIDES] == overrides
        assert entry.data[CONF_SCENE_ACTIONS] == actions
    else:
        assert result["type"] is FlowResultType.FORM
        assert result["errors"] == {
            CONF_ROOM_OVERRIDES: "invalid_value",
            CONF_SCENE_ACTIONS: "invalid_value",
        }
        assert entry.data[CONF_ROOM_OVERRIDES] == {}


async def test_legacy_reconfigure_ha_control_redisplay_keeps_del_bearing_json(
    hass: HomeAssistant,
) -> None:
    """An error redisplay echoes DEL-bearing JSON back instead of blanking it."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_ha_control")
    # ensure_ascii=False keeps the DEL literal in the submitted text: the
    # redisplay guard inspects the raw string, so an escaped \u007f would not
    # exercise it (json.loads only revives the real character further down).
    overrides = json.dumps({"area-office": "Office\u007fSuite"}, ensure_ascii=False)
    assert "\u007f" in overrides

    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {
            **_schema_defaults(form),
            CONF_ROOM_OVERRIDES: overrides,
            CONF_MAX_MIRRORED_ENTITIES: 0,
        },
        AsyncMock(return_value=_PUBLIC_KEY),
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {CONF_MAX_MIRRORED_ENTITIES: "invalid_value"}
    assert _schema_suggested(result, CONF_ROOM_OVERRIDES) == overrides


async def test_legacy_reconfigure_advanced_updates_mesh_priority(
    hass: HomeAssistant,
) -> None:
    """The advanced step edits only the mesh priority and pushes it to the panel."""
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_advanced")

    assert form["step_id"] == "reconfigure_advanced"
    assert _schema_defaults(form)[CONF_MESH_PRIORITY] == 1

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {CONF_MESH_PRIORITY: 7},
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    call = apply.await_args
    assert call is not None
    assert "MESH_PRIORITY=7" in call.kwargs["env_content"]
    assert entry.data[CONF_MESH_PRIORITY] == 7
    assert entry.data[CONF_HOST] == "office.iot.example"


async def test_legacy_reconfigure_advanced_persists_agent_cadences(
    hass: HomeAssistant,
) -> None:
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_advanced")

    apply = AsyncMock(return_value=_PUBLIC_KEY)
    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {
            CONF_MESH_PRIORITY: 1,
            CONF_HOT_POLL_SECONDS: 5,
            CONF_RESYNC_SECONDS: 900,
        },
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    call = apply.await_args
    assert call is not None
    env = call.kwargs["env_content"]
    assert "HOT_POLL_SECONDS=5" in env.splitlines()
    assert "RESYNC_SECONDS=900" in env.splitlines()
    assert entry.data[CONF_HOT_POLL_SECONDS] == 5
    assert entry.data[CONF_RESYNC_SECONDS] == 900


@pytest.mark.parametrize(
    ("key", "value"),
    (
        (CONF_HOT_POLL_SECONDS, True),
        (CONF_HOT_POLL_SECONDS, 5.9),
        (CONF_RESYNC_SECONDS, 0),
        (CONF_RESYNC_SECONDS, "x"),
    ),
    ids=("bool", "float", "out-of-range", "non-integer"),
)
async def test_legacy_reconfigure_advanced_rejects_raw_invalid_cadences(
    hass: HomeAssistant,
    key: str,
    value: object,
) -> None:
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_advanced")
    apply = AsyncMock(return_value=_PUBLIC_KEY)

    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {
            CONF_MESH_PRIORITY: 1,
            key: value,
        },
        apply,
    )

    assert result["type"] is FlowResultType.FORM
    assert result["step_id"] == "reconfigure_advanced"
    assert result["errors"] == {key: "invalid_cadence"}
    apply.assert_not_awaited()
    assert CONF_HOT_POLL_SECONDS not in entry.data
    assert CONF_RESYNC_SECONDS not in entry.data


async def test_legacy_reconfigure_advanced_keeps_absent_cadences_unset(
    hass: HomeAssistant,
) -> None:
    entry = _legacy_entry(hass)
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_advanced")
    apply = AsyncMock(return_value=_PUBLIC_KEY)

    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {CONF_MESH_PRIORITY: 2},
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    call = apply.await_args
    assert call is not None
    env = call.kwargs["env_content"]
    assert "HOT_POLL_SECONDS=" not in env
    assert "RESYNC_SECONDS=" not in env
    assert CONF_HOT_POLL_SECONDS not in entry.data
    assert CONF_RESYNC_SECONDS not in entry.data


async def test_legacy_reconfigure_advanced_clears_cadences_from_next_render(
    hass: HomeAssistant,
) -> None:
    entry = _legacy_entry(hass)
    hass.config_entries.async_update_entry(
        entry,
        data={
            **entry.data,
            CONF_HOT_POLL_SECONDS: 5,
            CONF_RESYNC_SECONDS: 900,
        },
    )
    form = await _open_legacy_reconfigure_step(hass, entry, "reconfigure_advanced")
    apply = AsyncMock(return_value=_PUBLIC_KEY)

    result = await _submit_legacy_reconfigure(
        hass,
        form,
        {CONF_MESH_PRIORITY: 1},
        apply,
    )

    assert result["reason"] == "reconfigure_successful"
    call = apply.await_args
    assert call is not None
    env = call.kwargs["env_content"]
    assert "HOT_POLL_SECONDS=" not in env
    assert "RESYNC_SECONDS=" not in env
    assert CONF_HOT_POLL_SECONDS not in entry.data
    assert CONF_RESYNC_SECONDS not in entry.data


async def test_panel_credential_repair_updates_address_and_password_atomically(
    hass: HomeAssistant,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    original = dict(stored.data)
    identity = _identity()
    form = await _start_panel_reconfigure_step(
        hass,
        entry,
        stored,
        "repair_credentials",
    )
    replacement_password = "SECRET-replacement-root-password"
    inspect = AsyncMock(return_value=_facts(identity))

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            AsyncMock(return_value=identity),
        ),
        patch.object(flow_gateway, "_async_inspect_candidate", inspect),
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {CONF_HOST: "moved-office.iot.example", CONF_ROOT_PASSWORD: replacement_password},
        )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    inspect.assert_awaited_once_with(
        hass,
        "moved-office.iot.example",
        replacement_password,
        identity,
        allow_aarch64=False,
    )
    assert stored.data == {
        **original,
        CONF_HOST: "moved-office.iot.example",
        CONF_ROOT_PASSWORD: replacement_password,
    }
    assert replacement_password not in repr(result)
    assert original[CONF_ROOT_PASSWORD] not in repr(form)


@pytest.mark.parametrize("failure", ["identity", "authentication", "parent_changed"])
async def test_combined_credential_repair_preserves_configuration_on_failure(
    hass: HomeAssistant,
    failure: str,
) -> None:
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    original = dict(stored.data)
    form = await _start_panel_reconfigure_step(hass, entry, stored, "repair_credentials")
    identity = _identity()
    expected = original

    async def inspect(*_args: object, **_kwargs: object) -> PanelFacts:
        nonlocal expected
        if failure == "authentication":
            raise asyncssh.PermissionDenied("SECRET rejected password")
        if failure == "parent_changed":
            expected = {**original, CONF_NAME: "Concurrent rename"}
            hass.config_entries.async_update_subentry(entry, stored, data=expected)
        return _facts(identity)

    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            AsyncMock(return_value=_identity(other=True) if failure == "identity" else identity),
        ),
        patch.object(
            flow_gateway, "_async_inspect_candidate", AsyncMock(side_effect=inspect)
        ) as probe,
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {CONF_HOST: "moved-office.iot.example", CONF_ROOT_PASSWORD: "SECRET-new-password"},
        )
    assert stored.data == expected
    assert "SECRET-new-password" not in repr(result)
    if failure == "parent_changed":
        assert result["type"] is FlowResultType.ABORT
        assert result["reason"] == "parent_changed"
    else:
        assert result["type"] is FlowResultType.FORM
        assert result["errors"] == {
            "base": "panel_identity_mismatch"
            if failure == "identity"
            else "panel_authentication_failed"
        }
    if failure == "identity":
        probe.assert_not_awaited()


async def _restored_ownerless_record(hass: HomeAssistant) -> RetainedRollback:
    from custom_components.brilliant_mqtt.release_identity import RollbackBaseline
    from tests.test_provisioning_journal import _record

    record = _record()
    record = replace(
        record,
        prior_snapshot=replace(
            record.prior_snapshot, baseline=RollbackBaseline("c" * 32, "d" * 64, {})
        ),
    )
    from custom_components.brilliant_mqtt.provisioning_journal import RetainedRollback

    return RetainedRollback(record, "restored", "a" * 32)


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (asyncssh.HostKeyNotVerifiable("changed"), "host_key_changed"),
        (asyncssh.PermissionDenied("denied"), "panel_authentication_failed"),
        (OSError("unreachable"), "cannot_connect"),
        (PanelCompatibilityError("firmware_unknown"), "firmware_unknown"),
        (RuntimeError("unknown"), "inspection_failed"),
    ],
)
async def test_aarch64_reinspection_failure_requires_fresh_connection_and_consent(
    hass: HomeAssistant, failure: Exception, code: str
) -> None:
    entry = _fleet_entry(hass)
    manager = hass.config_entries.subentries
    form = await manager.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
    )
    flow_id = form["flow_id"]
    identity = _identity()
    refused = PanelCompatibilityError("unsupported_architecture", architecture="aarch64")
    with (
        patch.object(flow_gateway, "async_fetch_host_identity", return_value=identity),
        patch.object(
            flow_gateway, "_async_inspect_candidate", side_effect=[refused, failure, refused]
        ) as inspect,
        patch.object(flow_gateway, "_get_panel_provisioner") as factory,
    ):
        opt_in = await manager.async_configure(flow_id, _PANEL_INPUT)
        assert opt_in["step_id"] == "experimental_aarch64"
        result = await manager.async_configure(flow_id, {CONF_ALLOW_AARCH64: True})
        assert result["type"] is FlowResultType.FORM
        assert result["step_id"] == "panel_connect"
        assert result["errors"] == {"base": code}
        assert _ROOT_PASSWORD not in repr(result)
        handler = cast(config_flow.PanelSubentryFlow, manager._progress[flow_id])
        assert handler._panel_root_password is None
        assert handler._idle_unsub is not None
        retry = await manager.async_configure(flow_id, _PANEL_INPUT)
        assert retry["step_id"] == "experimental_aarch64"
        assert _schema_defaults(retry)[CONF_ALLOW_AARCH64] is False
        assert inspect.await_count == 3
        factory.assert_not_called()


@pytest.mark.parametrize("candidate_kind", ["journal", "restored", "unactivated"])
async def test_aarch64_ownerless_recovery_preserves_candidate_and_requires_both_consents(
    hass: HomeAssistant,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    candidate_kind: str,
) -> None:
    retained = await _restored_ownerless_record(hass)
    record = retained.record
    if candidate_kind == "journal":
        record = await _stuck_ownerless_journal(hass, tmp_path, monkeypatch)
    else:
        if candidate_kind == "unactivated":
            retained = replace(retained, state="armed", recovery_deployment_id=None)
        monkeypatch.setattr(
            ProvisioningJournal, "async_retained_records", AsyncMock(return_value=(retained,))
        )
    step, confirmation, operation = {
        "journal": ("panel_recover_journal", "confirm_recover", "async_recover_ownerless_journal"),
        "restored": (
            "panel_finalize_retained",
            "confirm_finalize",
            "async_finalize_ownerless_restored",
        ),
        "unactivated": (
            "panel_discard_unactivated",
            "confirm_discard",
            "async_discard_unactivated_ownerless_baseline",
        ),
    }[candidate_kind]
    identity = _identity()
    entry = _fleet_entry(hass)
    form = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
    )

    async def inspect(*_args: object, allow_aarch64: bool = False) -> PanelFacts:
        if not allow_aarch64:
            raise PanelCompatibilityError("unsupported_architecture", architecture="aarch64")
        return replace(_facts(identity), model="i350", architecture="aarch64")

    async def recover(*_args: object) -> None:
        monkeypatch.setattr(ProvisioningJournal, "async_load", AsyncMock(return_value=None))
        monkeypatch.setattr(
            ProvisioningJournal, "async_retained_records", AsyncMock(return_value=(retained,))
        )

    recover_journal = AsyncMock(side_effect=recover)
    finalize = AsyncMock()
    discard = AsyncMock()
    provisioner = SimpleNamespace(
        async_recover_ownerless_journal=recover_journal,
        async_finalize_ownerless_restored=finalize,
        async_discard_unactivated_ownerless_baseline=discard,
    )
    probe = AsyncMock(side_effect=inspect)
    with (
        patch.object(flow_gateway, "async_fetch_host_identity", return_value=identity),
        patch.object(flow_gateway, "_async_inspect_candidate", probe),
        patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner) as factory,
    ):
        opt_in = await hass.config_entries.subentries.async_configure(form["flow_id"], _PANEL_INPUT)
        assert opt_in["step_id"] == "experimental_aarch64"
        assert _schema_defaults(opt_in)[CONF_ALLOW_AARCH64] is False
        unchecked = await hass.config_entries.subentries.async_configure(
            form["flow_id"], {CONF_ALLOW_AARCH64: False}
        )
        assert unchecked["step_id"] == "experimental_aarch64"
        assert unchecked["errors"] == {CONF_ALLOW_AARCH64: "aarch64_opt_in_required"}
        assert probe.await_count == 1
        factory.assert_not_called()

        recovery = await hass.config_entries.subentries.async_configure(
            form["flow_id"], {CONF_ALLOW_AARCH64: True}
        )
        assert recovery["step_id"] == step
        assert str(record.transaction_id) in repr(recovery["description_placeholders"])
        assert _ROOT_PASSWORD not in repr(recovery)
        factory.assert_not_called()
        probe.assert_awaited_with(
            hass, _PANEL_INPUT[CONF_HOST], _ROOT_PASSWORD, identity, allow_aarch64=True
        )
        unchecked = await hass.config_entries.subentries.async_configure(
            form["flow_id"], {confirmation: False}
        )
        assert unchecked["step_id"] == step
        assert unchecked["errors"] == {"base": "confirmation_required"}
        factory.assert_not_called()
        confirmed = await hass.config_entries.subentries.async_configure(
            form["flow_id"], {confirmation: True}
        )
        getattr(provisioner, operation).assert_awaited_once_with(
            record if candidate_kind == "journal" else retained,
            _PANEL_INPUT[CONF_HOST],
            _ROOT_PASSWORD,
            identity,
        )
        factory.assert_called_with(hass, expected_identity=identity)
        if candidate_kind == "journal":
            assert confirmed["step_id"] == "panel_finalize_retained"
            unchecked = await hass.config_entries.subentries.async_configure(
                form["flow_id"], {"confirm_finalize": False}
            )
            assert unchecked["step_id"] == "panel_finalize_retained"
            finalize.assert_not_awaited()
            confirmed = await hass.config_entries.subentries.async_configure(
                form["flow_id"], {"confirm_finalize": True}
            )
            finalize.assert_awaited_once_with(
                retained, _PANEL_INPUT[CONF_HOST], _ROOT_PASSWORD, identity
            )
        assert confirmed["step_id"] == "panel_confirm"
        assert _ROOT_PASSWORD not in repr(confirmed)
        if candidate_kind != "journal":
            recover_journal.assert_not_awaited()
        if candidate_kind != "unactivated":
            discard.assert_not_awaited()
        else:
            finalize.assert_not_awaited()


async def test_ownerless_restore_requires_explicit_finalize_confirmation(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    retained = await _restored_ownerless_record(hass)
    monkeypatch.setattr(
        ProvisioningJournal, "async_retained_records", AsyncMock(return_value=(retained,))
    )
    entry = _fleet_entry(hass)
    result = await _start_subentry_confirm(hass, entry, identity=_identity())
    assert result["step_id"] == "panel_finalize_retained"
    assert str(retained.record.transaction_id) in repr(result["description_placeholders"])
    assert _ROOT_PASSWORD not in repr(result)
    provisioner = SimpleNamespace(async_finalize_ownerless_restored=AsyncMock())
    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        unchecked = await hass.config_entries.subentries.async_configure(
            result["flow_id"], {"confirm_finalize": False}
        )
        assert unchecked["step_id"] == "panel_finalize_retained"
        provisioner.async_finalize_ownerless_restored.assert_not_awaited()
        confirmed = await hass.config_entries.subentries.async_configure(
            result["flow_id"], {"confirm_finalize": True}
        )
    assert confirmed["step_id"] == "panel_confirm"
    provisioner.async_finalize_ownerless_restored.assert_awaited_once()
    assert _ROOT_PASSWORD not in repr(confirmed)


async def test_unactivated_armed_baseline_requires_explicit_discard(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    retained = replace(
        await _restored_ownerless_record(hass),
        state="armed",
        recovery_deployment_id=None,
    )
    assert retained.ownerless_unactivated_discard_allowed
    monkeypatch.setattr(
        ProvisioningJournal, "async_retained_records", AsyncMock(return_value=(retained,))
    )
    entry = _fleet_entry(hass)
    result = await _start_subentry_confirm(hass, entry, identity=_identity())
    assert result["step_id"] == "panel_discard_unactivated"
    assert str(retained.record.transaction_id) in repr(result["description_placeholders"])
    assert _ROOT_PASSWORD not in repr(result)
    provisioner = SimpleNamespace(async_discard_unactivated_ownerless_baseline=AsyncMock())
    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        unchecked = await hass.config_entries.subentries.async_configure(
            result["flow_id"], {"confirm_discard": False}
        )
        assert unchecked["step_id"] == "panel_discard_unactivated"
        provisioner.async_discard_unactivated_ownerless_baseline.assert_not_awaited()
        confirmed = await hass.config_entries.subentries.async_configure(
            result["flow_id"], {"confirm_discard": True}
        )
    assert confirmed["step_id"] == "panel_confirm"
    provisioner.async_discard_unactivated_ownerless_baseline.assert_awaited_once()


@pytest.mark.parametrize(
    ("staged_journal", "probe_error"),
    [
        (False, None),
        (False, "snapshot_probe_failed"),
        (False, "service_crash_looping"),
        (True, None),
        (True, "snapshot_probe_failed"),
    ],
)
async def test_v0122_persisted_armed_baseline_can_be_discarded_then_panel_readded(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    staged_journal: bool,
    probe_error: str | None,
) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import JOURNAL_STORAGE_KEY
    from tests.test_panel_ops import _absent_snapshot
    from tests.test_provisioning_journal import _install_real_store

    _install_real_store(hass, monkeypatch, tmp_path)
    fixture = Path(__file__).parent / "fixtures/onboarding_armed_v0_12_2_retained.json"
    retained_path = tmp_path / ".storage" / (JOURNAL_STORAGE_KEY + ".retained")

    def seed_legacy_storage() -> None:
        retained_path.parent.mkdir(parents=True, exist_ok=True)
        copyfile(fixture, retained_path)

    # Frozen output of v0.12.2's serializer: no current arm/create call can hide
    # an incompatible legacy payload or create the missing execution journal.
    await hass.async_add_executor_job(seed_legacy_storage)
    journal = ProvisioningJournal(hass)
    (retained,) = await journal.async_retained_records()
    assert retained.state == "armed"
    assert retained.recovery_deployment_id is None
    assert retained.record.prior_snapshot.layout.value == "absent"
    assert await journal.async_load() is None
    if staged_journal:
        await journal.async_create(
            replace(
                retained.record,
                panel_request=replace(retained.record.panel_request, root_password="old-password"),
            )
        )
    entry = _fleet_entry(
        hass,
        _subentry(
            slug="kitchen",
            fingerprint=_OTHER_FINGERPRINT,
            public_key=_OTHER_PUBLIC_KEY,
            subentry_id="panel-kitchen",
        ),
        _subentry(
            slug="living",
            fingerprint=_THIRD_FINGERPRINT,
            public_key=_THIRD_PUBLIC_KEY,
            priority=2,
            subentry_id="panel-living",
        ),
    )
    previous_panels = {key: panel.as_dict() for key, panel in entry.subentries.items()}
    fresh_password = "SECRET-fresh-recovery-password"
    identity = _identity()
    shell = FakeShell(pinned=identity.public_key)
    shell_factory = Mock(return_value=shell)
    live_snapshot = AsyncMock(return_value=_absent_snapshot())
    baseline_action = AsyncMock()
    cleanup_staged = AsyncMock()
    candidate_probe = AsyncMock(return_value=RunResult(0, "0", ""))
    form = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
    )
    with (
        patch.object(flow_gateway, "async_fetch_host_identity", AsyncMock(return_value=identity)),
        patch.object(flow_gateway, "_async_inspect_candidate", AsyncMock(return_value=_facts())),
        patch.object(fleet_manager, "async_verify_host_identity", AsyncMock(return_value=identity)),
        patch.object(fleet_manager, "AsyncsshShell", shell_factory),
        patch.object(panel_ops, "snapshot_panel", live_snapshot),
        patch.object(panel_ops, "_baseline_action", baseline_action),
        patch.object(panel_ops, "cleanup_staged", cleanup_staged),
        patch.object(panel_ops, "_provisioning_run", candidate_probe),
    ):
        discard = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {CONF_HOST: retained.record.panel_request.host, CONF_ROOT_PASSWORD: fresh_password},
        )
        if staged_journal:
            assert discard["step_id"] == "panel_recover_journal"
            cleanup_staged.assert_not_awaited()
            discard = await hass.config_entries.subentries.async_configure(
                form["flow_id"], {"confirm_recover": True}
            )
            cleanup_staged.assert_awaited_once()
            cleanup_call = cleanup_staged.await_args
            assert cleanup_call is not None
            assert cleanup_call.args[1].transaction_id == retained.record.transaction_id
            assert cleanup_call.args[1].version == retained.record.staged_version
            shell_factory.assert_called_once_with(
                retained.record.panel_request.host, fresh_password, identity.public_key
            )
            assert not shell.connected
            assert await journal.async_load() is None
            assert await journal.async_retained_records() == (retained,)
            live_snapshot.assert_not_awaited()
            shell_factory.reset_mock()
        assert discard["step_id"] == "panel_discard_unactivated", discard["errors"]
        assert str(retained.record.transaction_id) in repr(discard["description_placeholders"])
        assert discard["errors"] == {}
        baseline_action.assert_not_awaited()
        if probe_error is not None:
            live_snapshot.side_effect = panel_ops.PanelOpError(probe_error, stderr=fresh_password)
            refused = await hass.config_entries.subentries.async_configure(
                form["flow_id"], {"confirm_discard": True}
            )
            assert refused["step_id"] == "panel_connect"
            assert refused["errors"] == {"base": "unactivated_baseline_not_proven"}
            placeholders = refused["description_placeholders"]
            assert isinstance(placeholders, Mapping)
            # #214: a snapshot probe refusal names its branch; here, no exit status.
            detail = ": no exit status" if probe_error == "snapshot_probe_failed" else ""
            assert placeholders["storage_detail"] == (
                f" Verification reported: panel proof failed: {probe_error}{detail}"
            )
            assert fresh_password not in repr(refused)
            assert await ProvisioningJournal(hass).async_retained_records() == (retained,)
            assert await journal.async_load() is None
            baseline_action.assert_not_awaited()
            candidate_probe.assert_not_awaited()
            assert not shell.connected

            live_snapshot.reset_mock(side_effect=True)
            shell_factory.reset_mock()
            fresh_password = "SECRET-retry-password"
            retry = await hass.config_entries.subentries.async_configure(
                form["flow_id"],
                {CONF_HOST: retained.record.panel_request.host, CONF_ROOT_PASSWORD: fresh_password},
            )
            assert retry["step_id"] == "panel_discard_unactivated"
            live_snapshot.assert_not_awaited()
            baseline_action.assert_not_awaited()
        confirm = await hass.config_entries.subentries.async_configure(
            form["flow_id"], {"confirm_discard": True}
        )
    assert confirm["step_id"] == "panel_confirm"
    assert confirm["errors"] == {}
    shell_factory.assert_called_once_with(
        retained.record.panel_request.host, fresh_password, identity.public_key
    )
    live_snapshot.assert_awaited_once_with(shell)
    assert [call.args[2] for call in baseline_action.await_args_list] == [
        "verify",
        "check_restored",
        "finalize",
    ]
    candidate_probe.assert_awaited_once()
    probe_call = candidate_probe.await_args
    assert probe_call is not None
    assert "BRILLIANT_CANDIDATE_ABSENT" in probe_call.args[1]
    assert (
        "/var/brilliant-mqtt/releases/0.11.4--1234567812344abc8def1234567890ab"
        in (probe_call.args[1])
    )
    assert (
        "/var/brilliant-mqtt/releases/.0.11.4--1234567812344abc8def1234567890ab.tmp"
        in (probe_call.args[1])
    )
    assert await ProvisioningJournal(hass).async_retained_records() == ()
    assert not shell.connected

    install_gate = asyncio.Event()
    provisioner = _FakeProvisioner(identity, gate=install_gate)
    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        progress = await hass.config_entries.subentries.async_configure(
            form["flow_id"], {CONF_NAME: "Office"}
        )
        assert progress["type"] is FlowResultType.SHOW_PROGRESS
        install_gate.set()
        created = await _drain_progress(hass.config_entries.subentries, form["flow_id"])
    assert created["type"] is FlowResultType.CREATE_ENTRY
    assert len(provisioner.install_calls) == 1
    assert provisioner.install_calls[0][0].root_password == fresh_password
    assert len(entry.subentries) == 3
    assert all(entry.subentries[key].as_dict() == value for key, value in previous_panels.items())
    added = next(panel for panel in entry.subentries.values() if panel.unique_id == _FINGERPRINT)
    assert added.data[CONF_HOST] == retained.record.panel_request.host
    assert added.data[CONF_ROOT_PASSWORD] == fresh_password
    assert await ProvisioningJournal(hass).async_retained_records() == ()


async def test_ownerless_recovery_checks_retained_pin_before_fresh_password(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    retained = await _restored_ownerless_record(hass)
    monkeypatch.setattr(
        ProvisioningJournal, "async_retained_records", AsyncMock(return_value=(retained,))
    )
    entry = _fleet_entry(hass)
    form = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
    )
    inspect = AsyncMock()
    with (
        patch.object(flow_gateway, "async_fetch_host_identity", return_value=_identity(other=True)),
        patch.object(flow_gateway, "_async_inspect_candidate", inspect),
    ):
        result = await hass.config_entries.subentries.async_configure(
            form["flow_id"],
            {CONF_HOST: retained.record.panel_request.host, CONF_ROOT_PASSWORD: "fresh-secret"},
        )
    assert result["step_id"] == "panel_connect"
    assert result["errors"] == {"base": "panel_identity_mismatch"}
    inspect.assert_not_awaited()


@pytest.mark.parametrize("conflict", ["active", "owner", "transaction_owner", "multiple", "failed"])
async def test_ownerless_candidate_refusals_do_not_offer_password(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, conflict: str
) -> None:
    from uuid import uuid4

    from tests.test_provisioning_journal import _record

    retained = await _restored_ownerless_record(hass)
    assert retained.ownerless_finalization_allowed
    matches: tuple[RetainedRollback, ...] = (retained,)
    if conflict == "multiple":
        matches += (replace(retained, record=replace(retained.record, transaction_id=uuid4())),)
    if conflict == "failed":
        matches = (replace(retained, state="rollback_failed"),)
    monkeypatch.setattr(
        ProvisioningJournal, "async_retained_records", AsyncMock(return_value=matches)
    )
    if conflict == "active":
        monkeypatch.setattr(ProvisioningJournal, "async_load", AsyncMock(return_value=_record()))
    if conflict == "owner":
        entry = _fleet_entry(hass, _subentry())
    elif conflict == "transaction_owner":
        owner = _subentry(fingerprint=_OTHER_FINGERPRINT, public_key=_OTHER_PUBLIC_KEY)
        entry = _fleet_entry(hass, owner)
        stored = entry.subentries[owner.subentry_id]
        hass.config_entries.async_update_subentry(
            entry,
            stored,
            data={
                **stored.data,
                CONF_PROVISIONING_TRANSACTION_ID: str(retained.record.transaction_id),
            },
        )
    else:
        entry = _fleet_entry(hass)
    form = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
    )
    inspect = AsyncMock()
    with (
        patch.object(flow_gateway, "async_fetch_host_identity", return_value=_identity()),
        patch.object(flow_gateway, "_async_inspect_candidate", inspect),
    ):
        result = await hass.config_entries.subentries.async_configure(form["flow_id"], _PANEL_INPUT)
    assert result["step_id"] == "panel_connect"
    assert result["errors"] == {"base": "ownerless_recovery_unavailable"}
    inspect.assert_not_awaited()


async def _stuck_ownerless_journal(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Any:
    """#214: an interrupted install journal at pending_config_commit with no owner."""
    from homeassistant.helpers import json as json_util

    from custom_components.brilliant_mqtt.provisioning_journal import ProvisioningPhase, Store

    hass.config.config_dir = str(tmp_path / "ha-config")

    async def write(store: Store, data: dict[str, object]) -> None:
        def persist() -> None:
            Path(store.path).parent.mkdir(parents=True, exist_ok=True)
            json_util.save_json(store.path, data, private=True, atomic_writes=True)

        await hass.async_add_executor_job(persist)

    monkeypatch.setattr(Store, "_async_write_data", write)
    retained = await _restored_ownerless_record(hass)
    journal = ProvisioningJournal(hass)
    record = await journal.async_create(retained.record)
    for phase in (
        ProvisioningPhase.ACTIVATION_PENDING,
        ProvisioningPhase.ACTIVATED,
        ProvisioningPhase.VERIFYING,
        ProvisioningPhase.PENDING_CONFIG_COMMIT,
    ):
        record = await journal.async_transition(record.transaction_id, phase)
    return record


@pytest.mark.parametrize("outcome", ["restored", "failed", "different_capture"])
async def test_ownerless_stuck_install_journal_recovers_with_fresh_flow_authority(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str
) -> None:
    record = await _stuck_ownerless_journal(hass, tmp_path, monkeypatch)
    entry = _fleet_entry(hass)
    result = await _start_subentry_confirm(hass, entry, identity=_identity())
    assert result["step_id"] == "panel_recover_journal"
    placeholders = repr(result["description_placeholders"])
    assert str(record.transaction_id) in placeholders
    assert record.panel_request.slug in placeholders
    assert _ROOT_PASSWORD not in repr(result)
    restored = await _restored_ownerless_record(hass)
    if outcome == "different_capture":
        restored = replace(restored, record=replace(restored.record, staged_version="0.11.9"))

    async def recover(expected: object, host: str, password: str, identity: object) -> None:
        assert expected == record
        assert (host, password, identity) == (_PANEL_INPUT[CONF_HOST], _ROOT_PASSWORD, _identity())
        if outcome == "failed":
            raise PanelProvisioningError("recovery_connection_failed")
        monkeypatch.setattr(ProvisioningJournal, "async_load", AsyncMock(return_value=None))
        monkeypatch.setattr(
            ProvisioningJournal, "async_retained_records", AsyncMock(return_value=(restored,))
        )

    provisioner = SimpleNamespace(async_recover_ownerless_journal=AsyncMock(side_effect=recover))
    with patch.object(flow_gateway, "_get_panel_provisioner", return_value=provisioner):
        unchecked = await hass.config_entries.subentries.async_configure(
            result["flow_id"], {"confirm_recover": False}
        )
        assert unchecked["step_id"] == "panel_recover_journal"
        assert unchecked["errors"] == {"base": "confirmation_required"}
        provisioner.async_recover_ownerless_journal.assert_not_awaited()
        confirmed = await hass.config_entries.subentries.async_configure(
            result["flow_id"], {"confirm_recover": True}
        )
    provisioner.async_recover_ownerless_journal.assert_awaited_once()
    assert _ROOT_PASSWORD not in repr(confirmed)
    if outcome == "failed":
        assert confirmed["step_id"] == "panel_connect"
        assert confirmed["errors"] == {"base": "recovery_connection_failed"}
    elif outcome == "different_capture":
        assert confirmed["step_id"] == "panel_connect"
        assert confirmed["errors"] == {"base": "ownerless_recovery_unavailable"}
    else:
        # Only the existing explicit, verified-restored finalization follows.
        assert confirmed["step_id"] == "panel_finalize_retained"
        assert str(record.transaction_id) in repr(confirmed["description_placeholders"])


@pytest.mark.parametrize("conflict", ["identity", "owner", "flow_pending", "different_capture"])
async def test_ownerless_stuck_journal_refusals_do_not_offer_password(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, conflict: str
) -> None:
    record = await _stuck_ownerless_journal(hass, tmp_path, monkeypatch)
    if conflict == "different_capture":
        retained = await ProvisioningJournal(hass).async_retained(record.transaction_id)
        assert retained is not None
        changed = replace(retained, record=replace(retained.record, staged_version="0.11.9"))
        monkeypatch.setattr(ProvisioningJournal, "async_retained", AsyncMock(return_value=changed))
    if conflict == "owner":
        entry = _fleet_entry(hass, _subentry())
    else:
        entry = _fleet_entry(hass)
    form = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
    )
    if conflict == "flow_pending":
        other = await hass.config_entries.subentries.async_init(
            (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
        )
        handler = hass.config_entries.subentries._progress[other["flow_id"]]
        context = cast(dict[str, Any], handler.context)
        context[CONF_PROVISIONING_TRANSACTION_ID] = str(record.transaction_id)
    inspect = AsyncMock()
    with (
        patch.object(
            flow_gateway,
            "async_fetch_host_identity",
            return_value=_identity(other=conflict == "identity"),
        ),
        patch.object(flow_gateway, "_async_inspect_candidate", inspect),
    ):
        result = await hass.config_entries.subentries.async_configure(form["flow_id"], _PANEL_INPUT)
    assert result["step_id"] == "panel_connect"
    assert result["errors"] == {
        "base": "panel_identity_mismatch"
        if conflict == "identity"
        else "ownerless_recovery_unavailable"
    }
    inspect.assert_not_awaited()
    assert await ProvisioningJournal(hass).async_load() == record


_FLEET_HUE_CA = ca_pem("fleet-hue")
_ROTATED_HUE_CA = ca_pem("rotated-hue")


def _set_panel_hue_ca(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    panel: ConfigSubentry,
    *,
    enabled: bool,
    override: str | None,
) -> ConfigSubentry:
    stored = entry.subentries[panel.subentry_id]
    hass.config_entries.async_update_subentry(
        entry,
        stored,
        data={
            **stored.data,
            CONF_COMPONENTS: {**stored.data[CONF_COMPONENTS], COMPONENT_HUE_CA: enabled},
            CONF_FEATURE_OVERRIDES: ({} if override is None else {CONF_HUE_CA_CERT: override}),
        },
    )
    updated: ConfigSubentry = entry.subentries[panel.subentry_id]
    return updated


async def test_fleet_hue_ca_default_is_validated_and_saved_on_the_fleet(
    hass: HomeAssistant,
) -> None:
    """The fleet Hue CA default accepts only a public chain and never touches panels."""
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    original_panel = entry.subentries[panel.subentry_id].as_dict()
    form = await _start_fleet_options_step(hass, entry, "hue_ca")

    assert form["type"] is FlowResultType.FORM
    assert form["step_id"] == "hue_ca"
    rejected = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {CONF_HUE_CA_CERT: "-----BEGIN PRIVATE KEY-----\nSECRET\n-----END PRIVATE KEY-----"},
    )
    assert rejected["type"] is FlowResultType.FORM
    assert rejected["errors"] == {CONF_HUE_CA_CERT: "invalid_value"}
    assert CONF_HUE_CA_CERT not in entry.data

    result = await hass.config_entries.options.async_configure(
        rejected["flow_id"],
        {CONF_HUE_CA_CERT: _FLEET_HUE_CA},
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data[CONF_HUE_CA_CERT] == _FLEET_HUE_CA
    assert entry.subentries[panel.subentry_id].as_dict() == original_panel


async def test_fleet_hue_ca_default_clears_to_absent(hass: HomeAssistant) -> None:
    """A blank submission removes the fleet default rather than storing ""."""
    entry = _fleet_entry(hass, _subentry())
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    form = await _start_fleet_options_step(hass, entry, "hue_ca")

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {CONF_HUE_CA_CERT: ""},
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert CONF_HUE_CA_CERT not in entry.data


async def test_fleet_hue_ca_change_blocked_while_an_inheriting_panel_is_active(
    hass: HomeAssistant,
) -> None:
    """Changing the CA an enabled hook actually uses needs disable/re-enable."""
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    _set_panel_hue_ca(hass, entry, panel, enabled=True, override="")
    original = dict(entry.data)
    form = await _start_fleet_options_step(hass, entry, "hue_ca")

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {CONF_HUE_CA_CERT: _ROTATED_HUE_CA},
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "fleet_hue_ca_change_requires_agent_rollout"
    assert dict(entry.data) == original


async def test_fleet_hue_ca_change_allowed_when_active_panels_keep_overrides(
    hass: HomeAssistant,
) -> None:
    """Active panels with their own explicit CA are unaffected by the default."""
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    _set_panel_hue_ca(hass, entry, panel, enabled=True, override=_CA_PEM)
    form = await _start_fleet_options_step(hass, entry, "hue_ca")

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {CONF_HUE_CA_CERT: _FLEET_HUE_CA},
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    assert entry.data[CONF_HUE_CA_CERT] == _FLEET_HUE_CA


async def test_active_hue_override_cleared_to_matching_fleet_default_is_allowed(
    hass: HomeAssistant,
) -> None:
    """The overrides guard compares the effective CA, not the raw override."""
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    stored = _set_panel_hue_ca(hass, entry, panel, enabled=True, override=_FLEET_HUE_CA)
    form = await _start_panel_reconfigure_step(hass, entry, stored, "overrides")

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        {
            CONF_VOICE_WAKE_WORD: DEFAULT_VOICE_WAKE_WORD,
            CONF_VOICE_HA_HOST: "",
            CONF_HUE_CA_CERT: "",
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "reconfigure_successful"
    overrides = entry.subentries[panel.subentry_id].data[CONF_FEATURE_OVERRIDES]
    assert overrides[CONF_HUE_CA_CERT] == ""


async def test_active_inheriting_panel_blocks_override_that_changes_effective_ca(
    hass: HomeAssistant,
) -> None:
    """Setting a different override on an active inheriting panel is still guarded."""
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    stored = _set_panel_hue_ca(hass, entry, panel, enabled=True, override=None)
    original = dict(stored.data)
    form = await _start_panel_reconfigure_step(hass, entry, stored, "overrides")

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        {
            CONF_VOICE_WAKE_WORD: DEFAULT_VOICE_WAKE_WORD,
            CONF_VOICE_HA_HOST: "",
            CONF_HUE_CA_CERT: _CA_PEM,
        },
    )

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] == "feature_override_change_requires_agent_rollout"
    assert dict(entry.subentries[panel.subentry_id].data) == original


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(
            "-----BEGIN CERTIFICATE-----\nnot a certificate\n-----END CERTIFICATE-----",
            id="framing-only",
        ),
        pytest.param(
            "-----BEGIN CERTIFICATE-----\n@@@@####\n-----END CERTIFICATE-----\n",
            id="invalid-base64",
        ),
        pytest.param(pem_block(b"not X.509 at all"), id="base64-non-x509"),
        pytest.param(truncated_ca_pem("fleet-hue"), id="truncated"),
        pytest.param(
            ca_pem("fleet-hue") + private_key_pem("fleet-hue"),
            id="certificate-plus-private-key",
        ),
        pytest.param(ca_pem("fleet-hue") + ca_pem("fleet-hue-intermediate"), id="chain"),
        *(
            pytest.param(value, id=variant)
            for variant, value in unicode_whitespace_variants("fleet-hue").items()
        ),
    ],
)
async def test_fleet_hue_ca_form_rejects_non_x509_material(
    hass: HomeAssistant,
    value: str,
) -> None:
    """The fleet form decodes and parses every block, not just PEM framing."""
    entry = _fleet_entry(hass, _subentry())
    form = await _start_fleet_options_step(hass, entry, "hue_ca")

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {CONF_HUE_CA_CERT: value},
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {CONF_HUE_CA_CERT: "invalid_value"}
    assert CONF_HUE_CA_CERT not in entry.data


# --------------------------------------------------------------------------
# Hue CA concurrency: the stored fleet CA and the CA a panel actually receives
# must agree once every operation has settled.
# --------------------------------------------------------------------------


class _PausingCaShell(FakeShell):
    """Pause right after the Hue CA PEM lands on the panel."""

    def __init__(self) -> None:
        super().__init__()
        self.ca_uploaded = asyncio.Event()
        self.release = asyncio.Event()

    async def put_bytes(self, data: bytes, remote_path: str, mode: int) -> None:
        await super().put_bytes(data, remote_path, mode)
        if remote_path == PANEL_HUE_CA_CERT_FILE:
            self.ca_uploaded.set()
            await self.release.wait()


def _uploaded_hue_ca(shell: FakeShell) -> bytes:
    uploads = [data for path, data, _mode in shell.uploads if path == PANEL_HUE_CA_CERT_FILE]
    assert len(uploads) == 1
    return uploads[0]


def _stored_effective_hue_ca(entry: MockConfigEntry, subentry_id: str) -> str:
    """The CA the authoritative stored config says the panel uses."""
    overrides = entry.subentries[subentry_id].data[CONF_FEATURE_OVERRIDES]
    return effective_hue_ca_cert(overrides, str(entry.data.get(CONF_HUE_CA_CERT, "")))


def _write_hue_units(payload_dir: Path) -> None:
    (payload_dir / "brilliant-hue-ca.service").write_text("[Unit]\nDescription=hue-ca\n")
    (payload_dir / "brilliant-hue-ca.timer").write_text("[Unit]\nDescription=hue-ca timer\n")


def _fleet_hue_manager(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    panel: ConfigSubentry,
) -> PanelManager:
    """A panel runtime sharing the fleet-wide SSH/flow lock, as FleetManager wires it."""
    store = FleetPanelStore(hass, entry, entry.subentries[panel.subentry_id])
    return PanelManager(hass, store, FleetConfig.from_entry(entry), _fleet_lock(hass))


async def test_fleet_hue_ca_change_waits_for_an_in_flight_hue_ca_enable(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """A fleet CA edit racing an enable cannot leave the panel on the old CA."""
    _write_hue_units(payload_dir)
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    manager = _fleet_hue_manager(hass, entry, panel)
    form = await _start_fleet_options_step(hass, entry, "hue_ca")
    shell = _PausingCaShell()

    with patch.object(manager, "_shell", return_value=shell):
        enable = asyncio.create_task(manager.async_install_component(COMPONENT_HUE_CA))
        await asyncio.wait_for(shell.ca_uploaded.wait(), timeout=1)
        edit = asyncio.create_task(
            hass.config_entries.options.async_configure(
                form["flow_id"],
                {CONF_HUE_CA_CERT: _ROTATED_HUE_CA},
            )
        )
        await asyncio.sleep(0)
        shell.release.set()
        await asyncio.wait_for(enable, timeout=1)
        result = await asyncio.wait_for(edit, timeout=1)

    assert result["type"] is FlowResultType.ABORT
    assert result["reason"] in {
        "parent_changed",
        "fleet_hue_ca_change_requires_agent_rollout",
    }
    assert entry.subentries[panel.subentry_id].data[CONF_COMPONENTS][COMPONENT_HUE_CA] is True
    assert (
        _uploaded_hue_ca(shell).decode()
        == _stored_effective_hue_ca(entry, panel.subentry_id).strip()
    )


async def test_hue_ca_enable_uses_the_stored_fleet_ca_before_runtime_reconcile(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """An enable right after a fleet CA change installs the stored, not cached, CA."""
    _write_hue_units(payload_dir)
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    # The runtime snapshot still holds the previous CA: reconciliation is pending.
    manager = _fleet_hue_manager(hass, entry, panel)
    form = await _start_fleet_options_step(hass, entry, "hue_ca")
    changed = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {CONF_HUE_CA_CERT: _ROTATED_HUE_CA},
    )
    assert changed["reason"] == "reconfigure_successful"
    assert manager.fleet.hue_ca_cert == _FLEET_HUE_CA
    shell = FakeShell()

    with patch.object(manager, "_shell", return_value=shell):
        await manager.async_install_component(COMPONENT_HUE_CA)

    assert _uploaded_hue_ca(shell) == _ROTATED_HUE_CA.strip().encode()
    assert (
        _uploaded_hue_ca(shell).decode()
        == _stored_effective_hue_ca(entry, panel.subentry_id).strip()
    )


async def test_hue_ca_enable_fails_when_the_stored_fleet_ca_was_cleared(
    hass: HomeAssistant,
) -> None:
    """A cached CA never masks a fleet default that storage no longer has."""
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    manager = _fleet_hue_manager(hass, entry, panel)
    hass.config_entries.async_update_entry(
        entry,
        data={key: value for key, value in entry.data.items() if key != CONF_HUE_CA_CERT},
    )
    shell = FakeShell()

    with (
        patch.object(manager, "_shell", return_value=shell),
        pytest.raises(HomeAssistantError) as raised,
    ):
        await manager.async_install_component(COMPONENT_HUE_CA)

    assert raised.value.translation_key == "hue_ca_cert_missing"
    assert shell.connect_count == 0


async def test_hue_ca_ota_relay_uses_the_stored_fleet_ca_before_reconcile(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """A post-OTA redeploy writes the stored effective CA, not a stale snapshot."""
    _write_hue_units(payload_dir)
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _FLEET_HUE_CA}
    )
    manager = _fleet_hue_manager(hass, entry, panel)
    hass.config_entries.async_update_entry(
        entry, data={**entry.data, CONF_HUE_CA_CERT: _ROTATED_HUE_CA}
    )
    shell = FakeShell(responses={panel_ops.HUE_CA_INSPECT_COMMAND: RunResult(0, "payload=0\n", "")})
    await shell.connect()

    async with _fleet_lock(hass):
        assert await manager._relay_hue_ca(shell) is None

    assert _uploaded_hue_ca(shell) == _ROTATED_HUE_CA.strip().encode()


async def test_fleet_hue_ca_form_persists_the_canonical_pem(hass: HomeAssistant) -> None:
    """A CRLF paste is stored (and later deployed) as canonical LF PEM."""
    entry = _fleet_entry(hass, _subentry())
    form = await _start_fleet_options_step(hass, entry, "hue_ca")

    result = await hass.config_entries.options.async_configure(
        form["flow_id"],
        {CONF_HUE_CA_CERT: "\r\n" + _FLEET_HUE_CA.replace("\n", "\r\n")},
    )

    assert result["reason"] == "reconfigure_successful"
    assert entry.data[CONF_HUE_CA_CERT] == _FLEET_HUE_CA


@pytest.mark.parametrize(
    "value",
    list(unicode_whitespace_variants("panel-hue").values()),
    ids=list(unicode_whitespace_variants("panel-hue")),
)
async def test_panel_hue_ca_override_rejects_unicode_whitespace(
    hass: HomeAssistant,
    value: str,
) -> None:
    """The per-panel override form applies the same strict, single-cert contract."""
    panel = _subentry()
    entry = _fleet_entry(hass, panel)
    stored = entry.subentries[panel.subentry_id]
    original = dict(stored.data)
    form = await _start_panel_reconfigure_step(hass, entry, stored, "overrides")

    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"],
        {
            CONF_VOICE_WAKE_WORD: DEFAULT_VOICE_WAKE_WORD,
            CONF_VOICE_HA_HOST: "",
            CONF_HUE_CA_CERT: value,
        },
    )

    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {CONF_HUE_CA_CERT: "invalid_value"}
    assert dict(entry.subentries[panel.subentry_id].data) == original
