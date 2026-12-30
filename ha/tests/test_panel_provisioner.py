"""Thin, durable orchestration for staged fleet-panel provisioning."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast
from uuid import UUID

import pytest
from homeassistant.core import HomeAssistant

from custom_components.brilliant_mqtt import panel_ops, panel_provisioner
from custom_components.brilliant_mqtt.broker import BrokerKind, BrokerProfile
from custom_components.brilliant_mqtt.broker_validation import BrokerValidationResult
from custom_components.brilliant_mqtt.const import (
    COMPONENT_BRIDGE,
    COMPONENT_BUS_WATCHDOG,
    COMPONENT_WIFI_WATCHDOG,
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
    ENTRY_KIND_FLEET,
)
from custom_components.brilliant_mqtt.entry_data import FleetConfig
from custom_components.brilliant_mqtt.errors import OperationError, OperationStage
from custom_components.brilliant_mqtt.panel_health import PanelHealthEvidence
from custom_components.brilliant_mqtt.panel_inspection import (
    I350_BUS_CHECK,
    PanelCompatibilityError,
    PanelFacts,
)
from custom_components.brilliant_mqtt.panel_provisioner import (
    CanonicalPanelData,
    PanelInstallRequest,
    PanelPreflightLauncher,
    PanelProvisioner,
    PanelProvisioningError,
    PanelReleaseBundle,
    ProvisioningProgress,
    ProvisioningProgressStage,
    StagedRelease,
    TransactionLookup,
    TransactionLookupState,
    _settle,
    panel_release_provider,
    panel_snapshot_from_stored,
    staged_release_from_journal,
    stored_snapshot_from_panel,
)
from custom_components.brilliant_mqtt.provisioning_journal import (
    ActiveExpectation,
    ProvisioningJournal,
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
)
from custom_components.brilliant_mqtt.release_identity import ReleaseIdentity, RollbackBaseline
from custom_components.brilliant_mqtt.setup_protocol import PreflightRequest
from custom_components.brilliant_mqtt.shell import HostIdentity, PanelShell, RunResult
from tests.cert_fixtures import ca_pem
from tests.fakes import FakePanelProcess, FakeShell

_PUBLIC_KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIKIykuTed7zNwJwn20eCelcKcHKJ9c/pGFfvulRWazuC"
_FINGERPRINT = "SHA256:JfCon51dCgE/yWGkyroh3Ne+ONLMm6QmHMQnEoPSLx0"
_TRANSACTION_ID = UUID("12345678-1234-4abc-8def-1234567890ab")
_OTHER_TRANSACTION_ID = UUID("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
_SETUP_ID = UUID("87654321-4321-4cba-8fed-ba0987654321")
_STARTED_AT = datetime(2026, 7, 27, 18, 30, tzinfo=UTC)
_VERSION = "0.7.0"
_CA_BYTES = ca_pem("provisioner-broker-ca").encode()
_RELEASE_CA_PATH = f"/var/brilliant-mqtt/releases/{_VERSION}--{_TRANSACTION_ID.hex}/mqtt-ca.pem"


def _staged_release(
    version: str,
    transaction_id: UUID,
    selected_components: tuple[str, ...],
) -> StagedRelease:
    return StagedRelease(
        version=version,
        transaction_id=transaction_id,
        release_target=(f"/var/brilliant-mqtt/releases/{version}--{transaction_id.hex}"),
        selected_components=selected_components,
    )


def _request(
    *,
    ssh_username: str = "root",
    mesh_priority: int = 2,
    slug: str = "office",
    selected_components: tuple[str, ...] = (
        COMPONENT_BUS_WATCHDOG,
        COMPONENT_BRIDGE,
    ),
    feature_overrides: Any = None,
) -> PanelInstallRequest:
    return PanelInstallRequest(
        host="office.iot.example",
        ssh_username=ssh_username,
        root_password="SECRET-root-password",
        display_name="Office",
        slug=slug,
        mesh_priority=mesh_priority,
        selected_components=selected_components,
        feature_overrides={} if feature_overrides is None else feature_overrides,
    )


def test_install_request_is_strict_detached_and_redacted() -> None:
    overrides: dict[str, Any] = {
        "nested": [{"enabled": True}],
        "threshold": 2.5,
    }

    request = _request(feature_overrides=overrides)
    overrides["nested"][0]["enabled"] = False

    assert request.selected_components == (
        COMPONENT_BRIDGE,
        COMPONENT_BUS_WATCHDOG,
    )
    assert isinstance(request.feature_overrides, MappingProxyType)
    assert request.feature_overrides["nested"] == [{"enabled": True}]
    assert repr(request) == "PanelInstallRequest(<redacted>)"
    assert "SECRET" not in repr(request)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("ssh_username", "admin"),
        ("selected_components", (COMPONENT_WIFI_WATCHDOG,)),
        ("selected_components", (COMPONENT_BRIDGE, COMPONENT_BRIDGE)),
        ("selected_components", (COMPONENT_BRIDGE, "voice")),
        ("feature_overrides", {"invalid": float("nan")}),
        ("feature_overrides", {"invalid": object()}),
        ("mesh_priority", 100),
        ("slug", "mesh"),
    ],
)
def test_install_request_rejects_invalid_or_non_json_safe_data(
    field: str,
    value: object,
) -> None:
    kwargs = {field: value}

    with pytest.raises(PanelProvisioningError) as raised:
        _request(**kwargs)  # type: ignore[arg-type]

    assert raised.value.code == "invalid_panel_install_request"
    assert repr(raised.value) == ("PanelProvisioningError(code='invalid_panel_install_request')")
    assert "SECRET" not in repr(raised.value)


def test_provisioning_error_rejects_unallowlisted_cleanup_code() -> None:
    with pytest.raises(ValueError, match="^invalid_panel_provisioning_error_code$") as raised:
        PanelProvisioningError(
            "stage_failed",
            cleanup_code="SECRET-cleanup-code",
        )

    assert "SECRET" not in str(raised.value)
    assert "SECRET" not in repr(raised.value)


def test_canonical_panel_data_detaches_input_and_returned_nested_values() -> None:
    source: dict[str, Any] = {
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True},
        CONF_FEATURE_OVERRIDES: {"nested": [{"enabled": True}]},
    }
    panel_data = CanonicalPanelData(MappingProxyType(source))
    source[CONF_COMPONENTS][COMPONENT_BRIDGE] = False

    components = panel_data[CONF_COMPONENTS]
    overrides = panel_data[CONF_FEATURE_OVERRIDES]
    assert isinstance(components, dict)
    assert isinstance(overrides, dict)
    components[COMPONENT_BRIDGE] = False
    overrides["nested"][0]["enabled"] = False

    assert panel_data[CONF_COMPONENTS] == {COMPONENT_BRIDGE: True}
    assert panel_data[CONF_FEATURE_OVERRIDES] == {"nested": [{"enabled": True}]}
    assert panel_data.as_dict()[CONF_COMPONENTS] == {COMPONENT_BRIDGE: True}


def test_release_bundle_rejects_oversized_custom_ca() -> None:
    oversized_ca = b"A" * (256 * 1024 + 1)

    with pytest.raises(ValueError, match="invalid_panel_release_bundle"):
        PanelReleaseBundle(
            local_payload_dir="/trusted/payload",
            version=_VERSION,
            transaction_id=_TRANSACTION_ID,
            environment=f"MQTT_TLS_CA_FILE={_RELEASE_CA_PATH}\n",
            mqtt_ca=oversized_ca,
            mqtt_ca_path=_RELEASE_CA_PATH,
        )


def test_release_bundle_rejects_environment_larger_than_panel_stage_limit() -> None:
    with pytest.raises(ValueError, match="invalid_panel_release_bundle"):
        PanelReleaseBundle(
            local_payload_dir="/trusted/payload",
            version=_VERSION,
            transaction_id=_TRANSACTION_ID,
            environment="A" * (16 * 1024 + 1),
        )


def test_release_bundle_requires_exact_ca_environment_binding() -> None:
    with pytest.raises(ValueError, match="invalid_panel_release_bundle"):
        PanelReleaseBundle(
            local_payload_dir="/trusted/payload",
            version=_VERSION,
            transaction_id=_TRANSACTION_ID,
            environment=f'UNRELATED="{_RELEASE_CA_PATH}"\n',
            mqtt_ca=_CA_BYTES,
            mqtt_ca_path=_RELEASE_CA_PATH,
        )


def test_release_bundle_rejects_ca_reference_without_public_material() -> None:
    with pytest.raises(ValueError, match="invalid_panel_release_bundle"):
        PanelReleaseBundle(
            local_payload_dir="/trusted/payload",
            version=_VERSION,
            transaction_id=_TRANSACTION_ID,
            environment=f"MQTT_TLS_CA_FILE={_RELEASE_CA_PATH}\n",
        )


def test_release_bundle_rejects_global_or_other_transaction_ca_path() -> None:
    for path in (
        "/var/brilliant-mqtt/tls/mqtt-ca-deadbeefdeadbeef.pem",
        f"/var/brilliant-mqtt/releases/{_VERSION}--{_SETUP_ID.hex}/mqtt-ca.pem",
    ):
        with pytest.raises(ValueError, match="invalid_panel_release_bundle"):
            PanelReleaseBundle(
                local_payload_dir="/trusted/payload",
                version=_VERSION,
                transaction_id=_TRANSACTION_ID,
                environment=f"MQTT_TLS_CA_FILE={path}\n",
                mqtt_ca=_CA_BYTES,
                mqtt_ca_path=path,
            )


def test_release_bundle_ca_binding_uses_only_literal_lf_records() -> None:
    path = f"/var/brilliant-mqtt/releases/{_VERSION}--{_TRANSACTION_ID.hex}/mqtt-ca.pem"

    bundle = PanelReleaseBundle(
        local_payload_dir="/trusted/payload",
        version=_VERSION,
        transaction_id=_TRANSACTION_ID,
        environment=(
            f"BRILLIANT_DEPLOYMENT_ID={_TRANSACTION_ID.hex}\n"
            'MQTT_PASSWORD="before\u2028MQTT_TLS_CA_FILE=not-an-assignment"\n'
            f"MQTT_TLS_CA_FILE={path}\n"
        ),
        mqtt_ca=_CA_BYTES,
        mqtt_ca_path=path,
    )

    assert bundle.mqtt_ca_path == path


async def test_concrete_release_provider_uses_bundled_payload_and_broker_seam(
    hass: HomeAssistant,
) -> None:
    provider = panel_release_provider(hass)

    bundle = await provider(
        _request(),
        _fleet(custom_ca=True),
        _TRANSACTION_ID,
        _SETUP_ID,
    )

    assert bundle.local_payload_dir.endswith("/custom_components/brilliant_mqtt/agent_payload")
    assert bundle.version == "0.18.9"
    assert bundle.transaction_id == _TRANSACTION_ID
    assert bundle.mqtt_ca == _CA_BYTES
    assert bundle.mqtt_ca_path == (
        f"/var/brilliant-mqtt/releases/0.18.9--{_TRANSACTION_ID.hex}/mqtt-ca.pem"
    )
    parsed = panel_ops.parse_env(bundle.environment)
    assert parsed["BRILLIANT_PANEL"] == "office"
    assert parsed["BRILLIANT_DEPLOYMENT_ID"] == _TRANSACTION_ID.hex
    assert parsed["MESH_PRIORITY"] == "2"
    assert parsed["MQTT_USERNAME"] == "SECRET-mqtt-user"
    assert parsed["MQTT_PASSWORD"] == "SECRET-mqtt-password"
    assert parsed["MQTT_TLS_CA_FILE"] == bundle.mqtt_ca_path
    assert repr(bundle) == "PanelReleaseBundle(<redacted>)"


def test_release_bundle_requires_exact_deployment_binding() -> None:
    for environment in (
        "MQTT_PASSWORD=secret\n",
        f"BRILLIANT_DEPLOYMENT_ID={_SETUP_ID.hex}\n",
        (
            f"BRILLIANT_DEPLOYMENT_ID={_TRANSACTION_ID.hex}\n"
            f"BRILLIANT_DEPLOYMENT_ID={_TRANSACTION_ID.hex}\n"
        ),
    ):
        with pytest.raises(ValueError, match="invalid_panel_release_bundle"):
            PanelReleaseBundle(
                local_payload_dir="/trusted/payload",
                version=_VERSION,
                transaction_id=_TRANSACTION_ID,
                environment=environment,
            )


def _fleet(*, custom_ca: bool = False) -> FleetConfig:
    return FleetConfig(
        entry_kind=ENTRY_KIND_FLEET,
        broker=BrokerProfile(
            kind=BrokerKind.EXISTING_BROKER,
            host="mqtt.iot.example",
            port=8883,
            tls_enabled=True,
            _username_value="SECRET-mqtt-user",
            _password_value="SECRET-mqtt-password",
            _ca_pem_value=_CA_BYTES.decode() if custom_ca else None,
        ),
        next_mesh_priority=3,
        ha_control_enabled=False,
        ha_control_label="brilliant",
        room_overrides=MappingProxyType({}),
        ha_control_domains=("light", "switch"),
        max_mirrored_entities=50,
        scene_panel="none",
        scene_actions=MappingProxyType({}),
        schema_version=4,
    )


def _absent_snapshot() -> StoredPanelSnapshot:
    missing = StoredFileSnapshot(content=None, mode=None)
    missing_service = StoredServiceSnapshot(
        unit_file=missing,
        enabled=False,
        active=False,
    )
    return StoredPanelSnapshot(
        layout=StoredPanelLayout.ABSENT,
        active_release_target=None,
        environment_file=missing,
        version_file=missing,
        bridge_service=missing_service,
        wifi_watchdog_service=missing_service,
        bus_watchdog_service=missing_service,
        selected_components=(),
        baseline=RollbackBaseline("c" * 32, "d" * 64, {}),
    )


def _release_link_snapshot() -> StoredPanelSnapshot:
    return StoredPanelSnapshot(
        layout=StoredPanelLayout.RELEASE_LINK,
        active_release_target=(f"/var/brilliant-mqtt/releases/0.6.0--{_TRANSACTION_ID.hex}"),
        environment_file=StoredFileSnapshot(
            content=b"MQTT_PASSWORD=SECRET-old\n",
            mode=0o600,
        ),
        version_file=StoredFileSnapshot(content=b"0.6.0\n", mode=0o644),
        bridge_service=StoredServiceSnapshot(
            unit_file=StoredFileSnapshot(content=b"bridge-unit\n", mode=0o640),
            enabled=True,
            active=True,
        ),
        wifi_watchdog_service=StoredServiceSnapshot(
            unit_file=StoredFileSnapshot(content=b"wifi-unit\n", mode=0o644),
            enabled=True,
            active=False,
        ),
        bus_watchdog_service=StoredServiceSnapshot(
            unit_file=StoredFileSnapshot(content=b"bus-unit\n", mode=0o600),
            enabled=False,
            active=True,
        ),
        selected_components=(
            COMPONENT_BRIDGE,
            COMPONENT_WIFI_WATCHDOG,
            COMPONENT_BUS_WATCHDOG,
        ),
        baseline=RollbackBaseline(
            "c" * 32,
            "d" * 64,
            {
                "bridge": ReleaseIdentity("0.6.0", None, "e" * 64, "b" * 32, "release_link"),
            },
        ),
    )


def _facts() -> PanelFacts:
    return PanelFacts(
        fingerprint=_FINGERPRINT,
        hostname="office-panel",
        model="BHA120US-WH2",
        architecture="armv7l",
        firmware="2026.07",
        python_version="3.8.2",
        init_system="systemd",
        available_bytes=128 * 1024 * 1024,
        available_memory_bytes=64 * 1024 * 1024,
        installed_agent_version=None,
        active_services=(),
        conflicting_services=(),
    )


def _health() -> PanelHealthEvidence:
    return PanelHealthEvidence(
        panel="office",
        agent_version=_VERSION,
        deployment_id=_TRANSACTION_ID.hex,
        state_topic="brilliant/office/load-1/state",
        discovery_topic="homeassistant/light/brilliant_office_load-1/config",
        device_identifier="brilliant_panel_office",
    )


def _record(phase: ProvisioningPhase) -> ProvisioningRecord:
    return ProvisioningRecord(
        transaction_id=_TRANSACTION_ID,
        operation=ProvisioningOperation.INSTALL,
        phase=phase,
        setup_id=_SETUP_ID,
        panel_request=StoredPanelRequest(
            host="office.iot.example",
            ssh_username="root",
            root_password="SECRET-root-password",
            public_key=_PUBLIC_KEY,
            fingerprint=_FINGERPRINT,
            slug="office",
            selected_components=(
                COMPONENT_BRIDGE,
                COMPONENT_BUS_WATCHDOG,
            ),
        ),
        fleet_profile=StoredFleetProfile(
            kind=BrokerKind.EXISTING_BROKER,
            host="mqtt.iot.example",
            port=8883,
            tls_enabled=True,
        ),
        staged_version=_VERSION,
        prior_snapshot=_absent_snapshot(),
        started_at=_STARTED_AT,
        last_error=None,
    )


class _EventShell(FakeShell):
    def __init__(
        self,
        events: list[tuple[object, ...]],
        *,
        pinned: str | None = _PUBLIC_KEY,
    ) -> None:
        super().__init__(pinned=pinned)
        self._events = events
        self.block_close: asyncio.Event | None = None
        self.close_started = asyncio.Event()
        self.fail_close_once = False
        self.close_count = 0

    async def connect(self) -> None:
        self._events.append(("shell_connect",))
        await super().connect()

    async def close(self) -> None:
        self._events.append(("shell_close",))
        self.close_count += 1
        first_close = self.close_count == 1
        if first_close:
            self.close_started.set()
            if self.block_close is not None:
                await self.block_close.wait()
        await super().close()
        if first_close and self.fail_close_once:
            raise RuntimeError("SECRET shell close failure")


@dataclass
class _FakeJournal:
    events: list[tuple[object, ...]]
    record: ProvisioningRecord | None = None
    fail_create: bool = False
    fail_record_error: bool = False
    block_after_create: bool = False
    create_committed: asyncio.Event = field(default_factory=asyncio.Event)
    allow_create: asyncio.Event = field(default_factory=asyncio.Event)
    block_after_transition: ProvisioningPhase | None = None
    transition_committed: asyncio.Event = field(default_factory=asyncio.Event)
    allow_transition: asyncio.Event = field(default_factory=asyncio.Event)
    block_pending_commit: asyncio.Event | None = None
    block_complete_commit: asyncio.Event | None = None
    pending_commit_started: asyncio.Event = field(default_factory=asyncio.Event)
    complete_commit_started: asyncio.Event = field(default_factory=asyncio.Event)
    created_record: ProvisioningRecord | None = None
    track_retained: bool = False
    fail_remove_retained: bool = False
    retained: dict[UUID, RetainedRollback] = field(default_factory=dict)

    async def async_begin_rollover(
        self,
        expected: RetainedRollback,
        successor: ProvisioningRecord,
        authorize: Callable[[], None],
        before_save: Callable[[], None],
    ) -> None:
        raise AssertionError("rollover requires the durable journal")

    async def async_begin_ownerless_finalize(self, expected: RetainedRollback) -> RetainedRollback:
        raise RuntimeError("ownerless_finalization_requires_real_journal")

    async def async_begin_ownerless_unactivated_discard(
        self, expected: RetainedRollback
    ) -> RetainedRollback:
        if self.record is not None:
            raise RuntimeError("ownerless_unactivated_discard_requires_real_journal")
        current = self.retained.get(expected.record.transaction_id)
        if (
            current is None
            or current != expected
            or current.state != "armed"
            or not current.ownerless_unactivated_discard_allowed
        ):
            raise RuntimeError("ownerless_unactivated_discard_requires_real_journal")
        marked = replace(
            current,
            state="finalizing",
            finalization_origin="ownerless_unactivated",
        )
        self.retained[expected.record.transaction_id] = marked
        self.events.append(("journal_unactivated_discard",))
        return marked

    async def async_assert_action(
        self,
        expected: RetainedRollback,
        active: ProvisioningRecord | None,
        authorize: Callable[[], None],
    ) -> None:
        assert self.record == active
        assert self.retained.get(expected.record.transaction_id) == expected
        authorize()

    async def async_retained_records(self) -> tuple[RetainedRollback, ...]:
        return tuple(self.retained.values())

    async def async_retained(self, transaction_id: UUID) -> RetainedRollback | None:
        return self.retained.get(transaction_id)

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
    ) -> None:
        pass

    async def async_begin_restore(
        self,
        transaction_id: UUID,
        root_password: str,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
        manual_action: bool = False,
    ) -> ProvisioningRecord:
        assert self.record is not None
        self.record = replace(
            self.record,
            operation=ProvisioningOperation.ROLLBACK,
            phase=ProvisioningPhase.ROLLBACK_PENDING,
        )

        return self.record

    async def async_remove_retained(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> None:
        if self.fail_remove_retained:
            raise OSError("retained removal failed")
        current = self.retained.get(transaction_id)
        if current is None or current.state != "finalizing":
            return
        del self.retained[transaction_id]
        self.events.append(("journal_remove_retained",))

    async def async_complete_cleanup(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> None:
        self.events.append(("journal_cleanup_complete",))
        self.record = None

    async def async_complete_absent_rollback(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> None:
        self.events.append(("journal_absent_rollback_complete",))
        self.record = None

    async def async_load(self) -> ProvisioningRecord | None:
        self.events.append(("journal_load",))
        return self.record

    async def async_create(self, record: ProvisioningRecord) -> ProvisioningRecord:
        self.events.append(("journal_create", record.phase.value))
        if self.fail_create:
            raise RuntimeError("SECRET journal create failure")
        assert self.record is None
        self.created_record = record
        self.record = record
        if self.track_retained and record.prior_snapshot.baseline is not None:
            self.retained[record.transaction_id] = RetainedRollback(record)
        if self.block_after_create:
            self.create_committed.set()
            await self.allow_create.wait()
        return record

    async def async_transition(
        self,
        transaction_id: UUID,
        phase: ProvisioningPhase,
        *,
        last_error: StoredJournalError | None = None,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord:
        self.events.append(("journal_transition", phase.value))
        if phase is ProvisioningPhase.PENDING_CONFIG_COMMIT:
            self.pending_commit_started.set()
            if self.block_pending_commit is not None:
                await self.block_pending_commit.wait()
        assert self.record is not None
        assert self.record.transaction_id == transaction_id
        allowed = {
            ProvisioningPhase.STAGED: {
                ProvisioningPhase.ACTIVATION_PENDING,
                ProvisioningPhase.ROLLBACK_PENDING,
            },
            ProvisioningPhase.ACTIVATION_PENDING: {
                ProvisioningPhase.ACTIVATED,
                ProvisioningPhase.ROLLBACK_PENDING,
            },
            ProvisioningPhase.ACTIVATED: {
                ProvisioningPhase.VERIFYING,
                ProvisioningPhase.ROLLBACK_PENDING,
            },
            ProvisioningPhase.VERIFYING: {
                ProvisioningPhase.PENDING_CONFIG_COMMIT,
                ProvisioningPhase.ROLLBACK_PENDING,
            },
            ProvisioningPhase.PENDING_CONFIG_COMMIT: {ProvisioningPhase.ROLLBACK_PENDING},
            ProvisioningPhase.COMMITTED: set(),
            ProvisioningPhase.ROLLBACK_PENDING: set(),
            ProvisioningPhase.ROLLED_BACK: set(),
        }
        if phase not in allowed[self.record.phase]:
            raise RuntimeError("invalid journal transition")
        self.record = replace(self.record, phase=phase, last_error=last_error)
        if phase is self.block_after_transition:
            self.transition_committed.set()
            await self.allow_transition.wait()
        return self.record

    async def async_record_error(
        self,
        transaction_id: UUID,
        last_error: StoredJournalError,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord:
        self.events.append(("journal_error", last_error.stage, last_error.code))
        if self.fail_record_error:
            raise RuntimeError("SECRET journal error write failure")
        assert self.record is not None
        assert self.record.transaction_id == transaction_id
        self.record = replace(self.record, last_error=last_error)
        return self.record

    async def async_complete_commit(
        self,
        transaction_id: UUID,
        *,
        subentry_id: str,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord:
        self.events.append(("journal_commit", subentry_id))
        self.complete_commit_started.set()
        if self.block_complete_commit is not None:
            await self.block_complete_commit.wait()
        assert self.record is not None
        assert self.record.transaction_id == transaction_id
        committed = replace(self.record, phase=ProvisioningPhase.COMMITTED)
        self.record = None
        return committed

    async def async_clear_committed(
        self,
        transaction_id: UUID,
        *,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord:
        self.events.append(("journal_clear_committed",))
        assert self.record is not None
        assert self.record.transaction_id == transaction_id
        assert self.record.phase is ProvisioningPhase.COMMITTED
        committed = self.record
        self.record = None
        return committed

    async def async_complete_rollback(
        self,
        transaction_id: UUID,
        *,
        verified: bool,
        expected: RetainedRollback | None = None,
        expected_active: ActiveExpectation = ...,
        authorize: Callable[[], None] | None = None,
    ) -> ProvisioningRecord:
        self.events.append(("journal_rollback_complete", verified))
        assert self.record is not None
        assert self.record.transaction_id == transaction_id
        rolled_back = replace(self.record, phase=ProvisioningPhase.ROLLED_BACK)
        self.record = None
        return rolled_back


@dataclass
class _FakeOperations:
    events: list[tuple[object, ...]]
    snapshot: panel_ops.PanelSnapshot
    fail_at: set[str] = field(default_factory=set)
    block_activation: asyncio.Event | None = None
    block_rollback: asyncio.Event | None = None
    activation_started: asyncio.Event = field(default_factory=asyncio.Event)
    rollback_started: asyncio.Event = field(default_factory=asyncio.Event)
    rolled_back_snapshot: panel_ops.PanelSnapshot | None = None
    reachability: str = "ok"
    snapshot_override: Callable[[PanelShell], Awaitable[panel_ops.PanelSnapshot]] | None = None

    @asynccontextmanager
    async def release_transaction(
        self,
        shell: PanelShell,
        local_payload_dir: str,
        *,
        panel: str,
        components: tuple[str, ...] = (),
        override: Mapping[str, object] | None = None,
        transaction_id: UUID | None = None,
        allow_pre_ordinal_upgrade: bool = False,
    ) -> AsyncIterator[panel_ops.ReleaseAdmission]:
        yield panel_ops.ReleaseAdmission(shell, {}, {}, {"bridge": True}, "c" * 32)

    async def capture_baseline(
        self,
        shell: PanelShell,
        snapshot: panel_ops.PanelSnapshot,
        *,
        replacement_id: UUID | None = None,
    ) -> panel_ops.PanelSnapshot:
        return snapshot

    async def verify_baseline(self, shell: PanelShell, snapshot: panel_ops.PanelSnapshot) -> None:
        pass

    async def finalize_baseline(self, shell: PanelShell, snapshot: panel_ops.PanelSnapshot) -> None:
        del shell, snapshot
        self.events.append(("finalize_baseline",))
        if "finalize_baseline" in self.fail_at:
            raise OSError("finalize io failure")

    async def probe_broker_reachability(
        self,
        shell: PanelShell,
        host: str,
        port: int,
    ) -> str:
        del shell
        self.events.append(("broker_reachability", host, port))
        if "broker_reachability" in self.fail_at:
            raise panel_ops.PanelOpError("broker_reachability_failed")
        return self.reachability

    async def prove_unactivated_capture(
        self,
        shell: PanelShell,
        snapshot: panel_ops.PanelSnapshot,
        *,
        version: str,
        transaction_id: UUID,
    ) -> None:
        del shell, snapshot, version, transaction_id

    async def restart_restored(
        self,
        shell: PanelShell,
        snapshot: panel_ops.PanelSnapshot,
        deployment_id: str,
        *,
        on_service_stopped: Callable[[], None],
    ) -> None:
        on_service_stopped()

    async def snapshot_panel(self, shell: PanelShell) -> panel_ops.PanelSnapshot:
        self.events.append(("snapshot",))
        if self.snapshot_override is not None:
            return await self.snapshot_override(shell)
        return self.snapshot

    async def stage_release(
        self,
        shell: PanelShell,
        local_payload_dir: str,
        version: str,
        environment: str,
        selected_components: tuple[str, ...],
        transaction_id: UUID,
        mqtt_ca: bytes | None = None,
    ) -> StagedRelease:
        del shell
        self.events.append(
            (
                "stage",
                local_payload_dir,
                version,
                selected_components,
                transaction_id,
                mqtt_ca is not None,
            )
        )
        assert "SECRET" in environment
        assert mqtt_ca is None or mqtt_ca == _CA_BYTES
        if "stage" in self.fail_at:
            raise RuntimeError("SECRET stage failure")
        return _staged_release(
            version,
            transaction_id,
            selected_components,
        )

    async def activate_staged(
        self,
        shell: PanelShell,
        staged: StagedRelease,
        *,
        on_services_stopped: Callable[[], None],
    ) -> None:
        del shell
        self.events.append(("activation_stopped", staged.transaction_id))
        on_services_stopped()
        self.events.append(("activate", staged.transaction_id))
        self.activation_started.set()
        if self.block_activation is not None:
            await self.block_activation.wait()
        if "activate" in self.fail_at:
            raise RuntimeError("SECRET activation failure")

    async def restart_candidate(
        self,
        shell: PanelShell,
        staged: StagedRelease,
        *,
        on_service_stopped: Callable[[], None],
    ) -> None:
        del shell
        self.events.append(("restart_stopped", staged.transaction_id))
        on_service_stopped()
        self.events.append(("restart", staged.transaction_id))

    async def rollback_snapshot(
        self,
        shell: PanelShell,
        snapshot: panel_ops.PanelSnapshot,
        staged: StagedRelease,
    ) -> None:
        del shell
        self.rolled_back_snapshot = snapshot
        self.events.append(("rollback", snapshot.layout.value, staged.transaction_id))
        self.rollback_started.set()
        if self.block_rollback is not None:
            await self.block_rollback.wait()
        if "rollback" in self.fail_at:
            raise RuntimeError("SECRET rollback failure")

    async def cleanup_staged(
        self,
        shell: PanelShell,
        staged: StagedRelease,
    ) -> None:
        del shell
        self.events.append(("cleanup_staged", staged.transaction_id))
        if "cleanup" in self.fail_at:
            raise RuntimeError("SECRET cleanup failure")


@dataclass
class _FakeObserver:
    events: list[tuple[object, ...]]
    evidence: PanelHealthEvidence
    fail_subscribe: bool = False
    fail_wait: bool = False
    fail_close: bool = False
    block_close: asyncio.Event | None = None
    close_started: asyncio.Event = field(default_factory=asyncio.Event)

    async def async_subscribe(self) -> None:
        self.events.append(("health_subscribe",))
        if self.fail_subscribe:
            raise RuntimeError("SECRET health subscribe failure")

    def mark_activation_started(
        self,
        expected_version: str,
        expected_deployment_id: str,
    ) -> None:
        self.evidence = replace(
            self.evidence, agent_version=expected_version, deployment_id=expected_deployment_id
        )
        self.events.append(
            (
                "health_boundary",
                expected_version,
                expected_deployment_id,
            )
        )

    async def async_wait(
        self,
        expected_version: str,
        timeout: float = 90.0,  # noqa: ASYNC109 - mirrors observer API
    ) -> PanelHealthEvidence:
        self.events.append(("health_wait", expected_version, timeout))
        if self.fail_wait:
            raise RuntimeError("SECRET health payload")
        return self.evidence

    async def async_close(self) -> None:
        self.events.append(("health_close",))
        self.close_started.set()
        if self.block_close is not None:
            await self.block_close.wait()
        if self.fail_close:
            raise RuntimeError("SECRET observer close failure")


class _FakeRepairReporter:
    def __init__(self, events: list[tuple[object, ...]]) -> None:
        self.events = events
        self.cleared: list[UUID] = []

    async def async_report_rollback_failure(
        self,
        transaction_id: UUID,
        *,
        original_code: str,
        rollback_code: str,
    ) -> None:
        self.events.append(("repair", transaction_id, original_code, rollback_code))

    async def async_clear_rollback_failure(self, transaction_id: UUID) -> None:
        self.cleared.append(transaction_id)


class _Harness:
    def __init__(self) -> None:
        self.events: list[tuple[object, ...]] = []
        self.journal = _FakeJournal(self.events)
        self.operations = _FakeOperations(
            self.events,
            panel_snapshot_from_stored(_absent_snapshot()),
        )
        self.shell = _EventShell(self.events)
        self.observer = _FakeObserver(self.events, _health())
        self.lookup = TransactionLookup(TransactionLookupState.FLOW_PENDING)
        self.ids = iter((_TRANSACTION_ID, _SETUP_ID))
        self.duplicate_found = False
        self.inspection_error: PanelCompatibilityError | None = None
        self.facts = _facts()
        self.inspection_consent: bool | None = None
        self.preflight_error: BaseException | None = None
        self.omit_custom_ca = False
        self.repair_reporter = _FakeRepairReporter(self.events)

    async def fetch_identity(self, host: str) -> HostIdentity:
        self.events.append(("identity", host))
        return HostIdentity(_PUBLIC_KEY, _FINGERPRINT)

    def shell_factory(
        self,
        host: str,
        root_password: str,
        pinned_host_key: str,
    ) -> PanelShell:
        assert host == "office.iot.example"
        assert root_password == "SECRET-root-password"
        assert pinned_host_key == _PUBLIC_KEY
        self.events.append(("shell_factory",))
        return self.shell

    async def inspect(
        self,
        shell: PanelShell,
        identity: HostIdentity,
        *,
        allow_aarch64: bool = False,
    ) -> PanelFacts:
        del shell
        self.inspection_consent = allow_aarch64
        assert identity.fingerprint == _FINGERPRINT
        self.events.append(("inspect",))
        if self.inspection_error is not None:
            raise self.inspection_error
        return self.facts

    async def duplicate(self, fingerprint: str) -> bool:
        self.events.append(("duplicate", fingerprint))
        return self.duplicate_found

    async def release(
        self,
        request: PanelInstallRequest,
        fleet: FleetConfig,
        transaction_id: UUID,
        setup_id: UUID,
    ) -> PanelReleaseBundle:
        del request
        assert fleet.broker.host == "mqtt.iot.example"
        self.events.append(("release", transaction_id, setup_id))
        mqtt_ca = None if not fleet.broker.has_custom_ca or self.omit_custom_ca else _CA_BYTES
        mqtt_ca_path = (
            None
            if mqtt_ca is None
            else (f"/var/brilliant-mqtt/releases/{_VERSION}--{transaction_id.hex}/mqtt-ca.pem")
        )
        return PanelReleaseBundle(
            local_payload_dir="/trusted/payload",
            version=_VERSION,
            transaction_id=transaction_id,
            environment=(
                f"BRILLIANT_DEPLOYMENT_ID={transaction_id.hex}\n"
                "MQTT_PASSWORD=SECRET-mqtt-password\n"
                + (f"MQTT_TLS_CA_FILE={mqtt_ca_path}\n" if mqtt_ca_path is not None else "")
            ),
            mqtt_ca=mqtt_ca,
            mqtt_ca_path=mqtt_ca_path,
        )

    def launcher(
        self,
        shell: PanelShell,
        staged: StagedRelease,
    ) -> PanelPreflightLauncher:
        del shell
        self.events.append(("launcher", staged.transaction_id))

        async def launch(raw_request: str) -> FakePanelProcess:
            assert raw_request
            return FakePanelProcess()

        return launch

    async def async_validate_panel(
        self,
        profile: BrokerProfile,
        launcher: PanelPreflightLauncher,
        setup_id: UUID | None = None,
    ) -> BrokerValidationResult:
        assert callable(launcher)
        assert setup_id is not None
        assert profile.host == "mqtt.iot.example"
        self.events.append(("preflight", setup_id))
        if self.preflight_error is not None:
            raise self.preflight_error
        return BrokerValidationResult(
            setup_id=setup_id,
            completed_stages=tuple(OperationStage),
            elapsed_seconds=1.0,
            stage_elapsed_seconds=(),
        )

    def observer_factory(self, slug: str) -> _FakeObserver:
        assert slug == "office"
        recovering = any(event[0] == "health_factory" for event in self.events)
        self.events.append(("health_factory", slug))
        return _FakeObserver(self.events, _health()) if recovering else self.observer

    async def transaction_lookup(self, transaction_id: UUID) -> TransactionLookup:
        self.events.append(("transaction_lookup", transaction_id))
        return self.lookup

    async def progress(self, update: ProvisioningProgress) -> None:
        self.events.append(("progress", update.stage.value))

    @staticmethod
    def snapshot_to_stored(snapshot: panel_ops.PanelSnapshot) -> StoredPanelSnapshot:
        return stored_snapshot_from_panel(snapshot)

    @staticmethod
    def snapshot_from_stored(snapshot: StoredPanelSnapshot) -> panel_ops.PanelSnapshot:
        return panel_snapshot_from_stored(snapshot)

    def id_factory(self) -> UUID:
        return next(self.ids)

    async def authorize_recovery(self, record: ProvisioningRecord) -> None:
        self.events.append(("authorize_recovery", record.transaction_id))

    def provisioner(
        self,
        operation_lock: asyncio.Lock | None = None,
    ) -> PanelProvisioner:
        return PanelProvisioner(
            operation_lock=operation_lock or asyncio.Lock(),
            journal=self.journal,
            identity_fetcher=self.fetch_identity,
            shell_factory=self.shell_factory,
            inspector=self.inspect,
            duplicate_fingerprint=self.duplicate,
            operations=self.operations,
            snapshot_to_stored=self.snapshot_to_stored,
            snapshot_from_stored=self.snapshot_from_stored,
            staged_release_factory=staged_release_from_journal,
            release_provider=self.release,
            preflight_launcher_factory=self.launcher,
            broker_validator=self,
            health_observer_factory=self.observer_factory,
            transaction_lookup=self.transaction_lookup,
            repair_reporter=self.repair_reporter,
            recovery_authorizer=self.authorize_recovery,
            id_factory=self.id_factory,
            clock=lambda: _STARTED_AT,
            health_timeout=45.0,
        )


async def test_install_has_exact_durable_order_and_returns_canonical_panel_data() -> None:
    harness = _Harness()

    result = await harness.provisioner().async_install(
        _request(feature_overrides={"scene": {"enabled": True}}),
        _fleet(),
        harness.progress,
    )

    assert result.identity == HostIdentity(_PUBLIC_KEY, _FINGERPRINT)
    assert result.facts == _facts()
    assert harness.inspection_consent is False
    assert I350_BUS_CHECK not in harness.shell.commands
    assert CONF_ALLOW_AARCH64 not in result.panel_data
    assert result.version == _VERSION
    assert result.health == _health()
    assert result.transaction_id == _TRANSACTION_ID
    assert result.setup_id == _SETUP_ID
    assert result.panel_data[CONF_IDENTITY_FINGERPRINT] == _FINGERPRINT
    assert result.panel_data[CONF_SSH_HOST_KEY] == _PUBLIC_KEY
    assert result.panel_data[CONF_HOST] == "office.iot.example"
    assert result.panel_data[CONF_SSH_USERNAME] == "root"
    assert result.panel_data[CONF_ROOT_PASSWORD] == "SECRET-root-password"
    assert result.panel_data[CONF_PANEL] == "office"
    assert result.panel_data[CONF_MANAGEMENT_ID] == _FINGERPRINT
    assert result.panel_data[CONF_COMPONENTS] == {
        COMPONENT_BRIDGE: True,
        COMPONENT_WIFI_WATCHDOG: False,
        COMPONENT_BUS_WATCHDOG: True,
    }
    assert result.panel_data[CONF_FEATURE_OVERRIDES] == {"scene": {"enabled": True}}
    assert result.panel_data[CONF_MESH_PRIORITY] == 2
    assert result.panel_data[CONF_PROVISIONING_TRANSACTION_ID] == str(_TRANSACTION_ID)
    assert repr(result.panel_data) == "CanonicalPanelData(<redacted>)"
    assert "SECRET" not in repr(result.panel_data)
    assert repr(result) == (
        "ProvisionedPanel(transaction_id='12345678-1234-4abc-8def-1234567890ab', version='0.7.0')"
    )
    assert "SECRET" not in repr(result)
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.VERIFYING
    assert harness.journal.record.operation is ProvisioningOperation.INSTALL

    significant = [
        event
        for event in harness.events
        if event[0]
        in {
            "journal_load",
            "identity",
            "shell_connect",
            "inspect",
            "duplicate",
            "snapshot",
            "release",
            "stage",
            "preflight",
            "journal_create",
            "journal_transition",
            "health_subscribe",
            "activation_stopped",
            "health_boundary",
            "activate",
            "health_wait",
            "shell_close",
        }
    ]
    assert significant == [
        ("journal_load",),
        ("identity", "office.iot.example"),
        ("shell_connect",),
        ("inspect",),
        ("duplicate", _FINGERPRINT),
        ("release", _TRANSACTION_ID, _SETUP_ID),
        ("snapshot",),
        ("journal_create", ProvisioningPhase.STAGED.value),
        (
            "stage",
            "/trusted/payload",
            _VERSION,
            (COMPONENT_BRIDGE, COMPONENT_BUS_WATCHDOG),
            _TRANSACTION_ID,
            False,
        ),
        ("preflight", _SETUP_ID),
        ("journal_transition", ProvisioningPhase.ACTIVATION_PENDING.value),
        ("health_subscribe",),
        ("activation_stopped", _TRANSACTION_ID),
        ("health_boundary", _VERSION, _TRANSACTION_ID.hex),
        ("activate", _TRANSACTION_ID),
        ("journal_transition", ProvisioningPhase.ACTIVATED.value),
        ("health_wait", _VERSION, 45.0),
        ("journal_transition", ProvisioningPhase.VERIFYING.value),
        ("shell_close",),
    ]


async def test_staging_progress_observes_exact_durable_record_before_panel_write() -> None:
    harness = _Harness()
    record_at_staging: ProvisioningRecord | None = None

    async def progress(update: ProvisioningProgress) -> None:
        nonlocal record_at_staging
        harness.events.append(("progress", update.stage.value))
        if update.stage is ProvisioningProgressStage.STAGING:
            record_at_staging = harness.journal.record
            assert update.transaction_id == _TRANSACTION_ID
            assert update.setup_id == _SETUP_ID

    await harness.provisioner().async_install(
        _request(),
        _fleet(),
        progress,
    )

    assert record_at_staging == _record(ProvisioningPhase.STAGED)
    assert record_at_staging is harness.journal.created_record
    journal_create = harness.events.index(("journal_create", ProvisioningPhase.STAGED.value))
    staging_progress = harness.events.index(("progress", ProvisioningProgressStage.STAGING.value))
    first_panel_write = next(
        index for index, event in enumerate(harness.events) if event[0] == "stage"
    )
    assert journal_create < staging_progress < first_panel_write


async def test_staging_progress_failure_compensates_durable_record_before_panel_write() -> None:
    harness = _Harness()
    record_at_staging: ProvisioningRecord | None = None

    async def failing_progress(update: ProvisioningProgress) -> None:
        nonlocal record_at_staging
        harness.events.append(("progress", update.stage.value))
        if update.stage is ProvisioningProgressStage.STAGING:
            record_at_staging = harness.journal.record
            raise RuntimeError("SECRET progress callback failure")

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            failing_progress,
        )

    assert raised.value.code == "progress_failed"
    assert record_at_staging == _record(ProvisioningPhase.STAGED)
    assert not any(event[0] == "stage" for event in harness.events)
    assert ("cleanup_staged", _TRANSACTION_ID) in harness.events
    assert harness.journal.record is None
    assert (
        harness.events.index(("journal_create", ProvisioningPhase.STAGED.value))
        < harness.events.index(("progress", ProvisioningProgressStage.STAGING.value))
        < harness.events.index(("cleanup_staged", _TRANSACTION_ID))
    )
    assert harness.events[-1] == ("shell_close",)
    assert "SECRET" not in repr(raised.value)
    assert _exception_graph(raised.value) == [raised.value]


def _exception_graph(root: BaseException) -> list[BaseException]:
    found: list[BaseException] = []
    pending = [root]
    seen: set[int] = set()
    while pending:
        error = pending.pop()
        if id(error) in seen:
            continue
        seen.add(id(error))
        found.append(error)
        if error.__context__ is not None:
            pending.append(error.__context__)
        if error.__cause__ is not None:
            pending.append(error.__cause__)
        pending.extend(argument for argument in error.args if isinstance(argument, BaseException))
    return found


@pytest.mark.parametrize(
    "response",
    [
        RunResult(1, "", "SECRET import error"),
        RunResult(0, "", ""),
        RunResult(0, "ok\n", "SECRET warning"),
        RunResult(0, "ok\n", "", interrupted=True),
        TimeoutError("SECRET timeout"),
    ],
)
async def test_i350_bus_check_fails_before_release_or_writes(
    response: RunResult | TimeoutError,
) -> None:
    harness = _Harness()
    harness.facts = replace(_facts(), architecture="aarch64")
    command = I350_BUS_CHECK
    if isinstance(response, TimeoutError):
        harness.shell.run_errors[command] = response
    else:
        harness.shell.responses[command] = response

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            replace(_request(), allow_aarch64=True), _fleet(), harness.progress
        )

    assert raised.value.code == "i350_bus_check_failed"
    assert _exception_graph(raised.value) == [raised.value]
    assert harness.shell.commands == [command]
    assert not any(
        event[0] in {"release", "snapshot", "journal_create"} for event in harness.events
    )
    assert harness.events[-1] == ("shell_close",)


async def test_i350_install_checks_bus_and_persists_consent() -> None:
    harness = _Harness()
    harness.facts = replace(
        _facts(), architecture="aarch64", python_version="3.10.13", firmware="v26.11.18.1"
    )
    harness.shell.responses[I350_BUS_CHECK] = RunResult(0, "ok\n", "")
    result = await harness.provisioner().async_install(
        replace(_request(), allow_aarch64=True), _fleet(), harness.progress
    )
    assert harness.shell.commands.count(I350_BUS_CHECK) == 1
    assert harness.inspection_consent is True
    assert result.panel_data[CONF_ALLOW_AARCH64] is True


@pytest.mark.parametrize("consent", [True, False])
async def test_i350_consent_must_match_install_inspection(consent: bool) -> None:
    harness = _Harness()
    harness.facts = replace(_facts(), architecture="armv7l" if consent else "aarch64")
    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            replace(_request(), allow_aarch64=consent), _fleet(), harness.progress
        )
    assert raised.value.code == "inspection_failed"
    assert harness.shell.commands == []
    assert harness.journal.record is None


async def test_unsupported_toolchain_stops_before_snapshot_journal_or_panel_write() -> None:
    harness = _Harness()
    compatibility_error = PanelCompatibilityError(
        "unsupported_panel_toolchain",
        capability="mv_no_target_directory",
    )
    harness.inspection_error = compatibility_error

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert compatibility_error.capability == "mv_no_target_directory"
    assert str(compatibility_error) == "unsupported_panel_toolchain"
    assert raised.value.code == "unsupported_panel_toolchain"
    assert raised.value.capability == "mv_no_target_directory"
    assert "mv_no_target_directory" in repr(raised.value)
    forbidden = {
        "snapshot",
        "release",
        "journal_create",
        "journal_transition",
        "journal_error",
        "stage",
        "preflight",
        "health_subscribe",
        "activation_stopped",
        "activate",
        "rollback",
        "cleanup_staged",
    }
    assert not any(event[0] in forbidden for event in harness.events)
    assert harness.events[-1] == ("shell_close",)
    assert _exception_graph(raised.value) == [raised.value]
    assert "SECRET" not in repr(raised.value)
    assert "SECRET" not in repr(compatibility_error)


def test_provisioning_error_rejects_capability_on_unrelated_code() -> None:
    with pytest.raises(ValueError, match="^invalid_panel_provisioning_error_code$"):
        PanelProvisioningError(
            "inspection_failed",
            capability="SECRET-untrusted-tool-output",
        )


async def test_duplicate_identity_is_rejected_before_snapshot_or_any_write() -> None:
    harness = _Harness()
    harness.duplicate_found = True

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "duplicate_panel"
    assert not any(event[0] in {"snapshot", "stage", "journal_create"} for event in harness.events)
    assert harness.events[-1] == ("shell_close",)
    assert _exception_graph(raised.value) == [raised.value]


async def test_install_rejects_unpinned_shell_before_password_authentication() -> None:
    harness = _Harness()
    harness.shell = _EventShell(harness.events, pinned=None)

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "panel_authentication_failed"
    assert not any(event[0] == "shell_connect" for event in harness.events)
    assert not any(event[0] in {"snapshot", "stage"} for event in harness.events)
    assert _exception_graph(raised.value) == [raised.value]


async def test_pre_activation_failure_cleans_only_inactive_candidate() -> None:
    harness = _Harness()
    harness.preflight_error = RuntimeError("SECRET profile host password and environment")

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "preflight_failed"
    assert (
        "cleanup_staged",
        _TRANSACTION_ID,
    ) in harness.events
    assert not any(event[0] == "rollback" for event in harness.events)
    assert any(event[0] == "journal_create" for event in harness.events)
    assert harness.journal.record is None
    assert "SECRET" not in repr(raised.value)
    assert _exception_graph(raised.value) == [raised.value]


async def test_unreachable_broker_fails_before_baseline_or_journal() -> None:
    harness = _Harness()
    harness.journal.track_retained = True
    harness.operations.reachability = "dns"

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "preflight_failed"
    assert raised.value.detail is not None
    assert raised.value.detail.code == "broker_connect_failed"
    assert raised.value.detail.connect_cause == "dns"
    assert raised.value.detail.broker_endpoint == "mqtt.iot.example:8883"
    assert "SECRET" not in raised.value.detail.broker_endpoint
    assert harness.journal.record is None
    assert harness.journal.retained == {}
    assert ("broker_reachability", "mqtt.iot.example", 8883) in harness.events
    assert not any(
        event[0] in {"snapshot", "journal_create", "stage", "preflight"} for event in harness.events
    )
    assert "SECRET" not in repr(raised.value)


async def test_broker_preflight_failure_discards_unactivated_baseline() -> None:
    harness = _Harness()
    harness.journal.track_retained = True
    harness.preflight_error = OperationError.for_code(
        OperationStage.FLEET_AUTH,
        "broker_connect_failed",
    )

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "preflight_failed"
    assert raised.value.detail is not None
    assert raised.value.detail.code == "broker_connect_failed"
    assert harness.journal.record is None
    assert harness.journal.retained == {}
    assert ("finalize_baseline",) in harness.events
    assert ("journal_unactivated_discard",) in harness.events
    assert ("journal_remove_retained",) in harness.events
    assert not any(event[0] == "rollback" for event in harness.events)


async def test_broker_preflight_discard_keeps_baseline_when_live_service_drifts() -> None:
    """A changed bridge active state is the same proof the ownerless path requires."""
    harness = _Harness()
    harness.journal.track_retained = True
    captured = panel_snapshot_from_stored(_release_link_snapshot())
    drifted = replace(captured, bridge_service=replace(captured.bridge_service, active=False))

    async def live_snapshot(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        seen = sum(1 for event in harness.events if event[0] == "snapshot")
        return captured if seen == 1 else drifted

    harness.operations.snapshot_override = live_snapshot
    harness.preflight_error = OperationError.for_code(
        OperationStage.FLEET_AUTH,
        "broker_connect_failed",
    )

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "preflight_failed"
    assert raised.value.cleanup_code is None
    assert sum(1 for event in harness.events if event[0] == "snapshot") >= 2
    assert not any(event[0] == "finalize_baseline" for event in harness.events)
    retained = harness.journal.retained[_TRANSACTION_ID]
    assert retained.state == "armed"
    assert retained.record.prior_snapshot.bridge_service.active is True


@pytest.mark.parametrize("fault", ["finalize", "remove"])
async def test_broker_preflight_retained_cleanup_failure_stays_actionable_and_retries(
    fault: str,
) -> None:
    """Finalize or removal failure stays visible after the active journal is cleared."""
    harness = _Harness()
    harness.journal.track_retained = True
    harness.preflight_error = OperationError.for_code(
        OperationStage.FLEET_AUTH,
        "broker_connect_failed",
    )
    if fault == "finalize":
        harness.operations.fail_at.add("finalize_baseline")
    else:
        harness.journal.fail_remove_retained = True

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "preflight_failed"
    assert raised.value.cleanup_code == "cleanup_failed"
    assert (
        "repair",
        _TRANSACTION_ID,
        "preflight_failed",
        "cleanup_failed",
    ) in harness.events
    retained = harness.journal.retained[_TRANSACTION_ID]
    assert retained.state == "finalizing"
    assert retained.finalization_origin == "ownerless_unactivated"
    assert retained.ownerless_unactivated_discard_allowed
    assert harness.journal.record is None

    harness.operations.fail_at.discard("finalize_baseline")
    harness.journal.fail_remove_retained = False
    provisioner = harness.provisioner()

    async def unowned(_retained: RetainedRollback) -> bool:
        return False

    provisioner._retained_owner_exists = unowned
    await provisioner.async_discard_unactivated_ownerless_baseline(
        retained,
        "office.iot.example",
        "SECRET-root-password",
        HostIdentity(_PUBLIC_KEY, _FINGERPRINT),
    )
    assert _TRANSACTION_ID not in harness.journal.retained


async def test_broker_preflight_postclear_retained_read_failure_stays_actionable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed storage read during the cleanup handoff retains recovery and repair."""
    harness = _Harness()
    harness.journal.track_retained = True
    harness.preflight_error = OperationError.for_code(
        OperationStage.FLEET_AUTH,
        "broker_connect_failed",
    )
    original_read = harness.journal.async_retained

    async def fail_after_clear(transaction_id: UUID) -> RetainedRollback | None:
        if ("journal_cleanup_complete",) in harness.events:
            raise ProvisioningJournalError("journal_load_failed")
        return await original_read(transaction_id)

    monkeypatch.setattr(harness.journal, "async_retained", fail_after_clear)
    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(_request(), _fleet(), harness.progress)

    assert harness.journal.record is None
    retained = harness.journal.retained[_TRANSACTION_ID]
    assert retained.state == "armed"
    assert raised.value.code == "preflight_failed"
    assert raised.value.detail is not None
    assert raised.value.detail.code == "broker_connect_failed"
    assert raised.value.cleanup_code == "cleanup_failed"
    assert ("repair", _TRANSACTION_ID, "preflight_failed", "cleanup_failed") in harness.events
    assert ("finalize_baseline",) not in harness.events

    monkeypatch.setattr(harness.journal, "async_retained", original_read)
    provisioner = harness.provisioner()

    async def unowned(_retained: RetainedRollback) -> bool:
        return False

    provisioner._retained_owner_exists = unowned
    await provisioner.async_discard_unactivated_ownerless_baseline(
        retained,
        "office.iot.example",
        "SECRET-root-password",
        HostIdentity(_PUBLIC_KEY, _FINGERPRINT),
    )
    assert _TRANSACTION_ID not in harness.journal.retained


async def test_non_broker_preflight_failure_keeps_armed_baseline() -> None:
    harness = _Harness()
    harness.journal.track_retained = True
    harness.preflight_error = OperationError.for_code(
        OperationStage.PANEL_TO_HA,
        "panel_to_ha_timeout",
    )

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.detail is not None
    assert raised.value.detail.code == "panel_to_ha_timeout"
    assert harness.journal.record is None
    retained = next(iter(harness.journal.retained.values()))
    assert retained.state == "armed"
    assert not any(event[0] == "finalize_baseline" for event in harness.events)


async def test_custom_ca_stage_failure_cleans_transaction_owned_release() -> None:
    harness = _Harness()
    harness.operations.fail_at.add("stage")

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(custom_ca=True),
            harness.progress,
        )

    assert raised.value.code == "stage_failed"
    stage_event = next(event for event in harness.events if event[0] == "stage")
    assert stage_event[-1] is True
    assert ("cleanup_staged", _TRANSACTION_ID) in harness.events
    assert "/var/brilliant-mqtt/tls/" not in repr(harness.events)
    assert harness.journal.record is None
    assert _exception_graph(raised.value) == [raised.value]


async def test_stage_and_cleanup_double_failure_remains_durable() -> None:
    harness = _Harness()
    harness.operations.fail_at.update({"stage", "cleanup"})

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "stage_failed"
    assert raised.value.cleanup_code == "cleanup_failed"
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.STAGED
    assert harness.journal.record.last_error == StoredJournalError(
        stage="stage",
        code="stage_failed",
    )
    assert ("cleanup_staged", _TRANSACTION_ID) in harness.events
    assert harness.events.index(("journal_error", "stage", "stage_failed")) < (
        harness.events.index(("cleanup_staged", _TRANSACTION_ID))
    )
    assert (
        "repair",
        _TRANSACTION_ID,
        "stage_failed",
        "cleanup_failed",
    ) in harness.events
    assert not any(event[0] in {"activate", "rollback"} for event in harness.events)
    assert _exception_graph(raised.value) == [raised.value]


async def test_staged_diagnostic_write_failure_cannot_skip_candidate_cleanup() -> None:
    harness = _Harness()
    harness.journal.fail_record_error = True
    harness.operations.fail_at.update({"stage", "cleanup"})

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "stage_failed"
    assert raised.value.cleanup_code == "cleanup_failed"
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.STAGED
    assert harness.journal.record.last_error is None
    assert ("cleanup_staged", _TRANSACTION_ID) in harness.events
    assert harness.events.index(("journal_error", "stage", "stage_failed")) < (
        harness.events.index(("cleanup_staged", _TRANSACTION_ID))
    )
    assert (
        "repair",
        _TRANSACTION_ID,
        "stage_failed",
        "cleanup_failed",
    ) in harness.events
    assert not any(event[0] in {"activate", "rollback"} for event in harness.events)
    assert "SECRET" not in repr(raised.value)
    assert _exception_graph(raised.value) == [raised.value]


async def test_staged_diagnostic_write_failure_is_retried_after_safe_cleanup() -> None:
    harness = _Harness()
    harness.journal.fail_record_error = True
    harness.operations.fail_at.add("stage")

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "stage_failed"
    assert raised.value.cleanup_code is None
    assert harness.journal.record is None
    assert ("cleanup_staged", _TRANSACTION_ID) in harness.events
    assert not any(event[0] in {"repair", "rollback"} for event in harness.events)
    assert "SECRET" not in repr(raised.value)


async def test_journal_create_failure_prevents_all_panel_staging_writes() -> None:
    harness = _Harness()
    harness.journal.fail_create = True

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(custom_ca=True),
            harness.progress,
        )

    assert raised.value.code == "journal_failed"
    assert not any(event[0] in {"stage", "cleanup_staged"} for event in harness.events)
    assert harness.journal.record is None
    assert _exception_graph(raised.value) == [raised.value]


async def test_preflight_cleanup_failure_stays_durable_and_is_surfaced() -> None:
    harness = _Harness()
    failure = OperationError.for_code(
        OperationStage.PANEL_TO_HA,
        "panel_to_ha_timeout",
    )
    harness.preflight_error = failure
    harness.operations.fail_at.add("cleanup")

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "preflight_failed"
    assert raised.value.cleanup_code == "cleanup_failed"
    assert raised.value.detail is not None
    assert raised.value.detail.code == failure.code
    assert raised.value.detail.documentation_slug == failure.documentation_slug
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.STAGED
    assert harness.journal.record.last_error == StoredJournalError(
        stage="preflight",
        code="preflight_failed",
    )
    assert ("cleanup_staged", _TRANSACTION_ID) in harness.events
    assert harness.events.index(
        ("journal_error", "preflight", "preflight_failed")
    ) < harness.events.index(("cleanup_staged", _TRANSACTION_ID))
    assert (
        "repair",
        _TRANSACTION_ID,
        "preflight_failed",
        "cleanup_failed",
    ) in harness.events
    assert not any(event[0] == "rollback" for event in harness.events)
    assert "SECRET" not in repr(raised.value)
    assert _exception_graph(raised.value) == [raised.value]


@pytest.mark.parametrize(
    ("failure", "retryable"),
    [
        (
            OperationError.for_code(
                OperationStage.PANEL_TO_HA,
                "panel_to_ha_timeout",
            ),
            True,
        ),
        (
            OperationError.for_code(
                OperationStage.DISCOVERY_WRITE,
                "discovery_write_denied",
            ),
            False,
        ),
    ],
)
async def test_preflight_preserves_safe_actionable_mqtt_failure_metadata(
    failure: OperationError,
    retryable: bool,
) -> None:
    harness = _Harness()
    harness.preflight_error = failure

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "preflight_failed"
    detail = raised.value.detail
    assert detail is not None
    assert detail.stage is failure.stage
    assert detail.code == failure.code
    assert detail.retryable is retryable
    assert detail.summary_key == failure.summary_key
    assert detail.documentation_slug == failure.documentation_slug
    assert detail.redacted_detail == failure.redacted_detail
    assert not isinstance(detail, BaseException)
    assert _exception_graph(raised.value) == [raised.value]


async def test_activation_failure_durably_rolls_back_and_clears_journal() -> None:
    harness = _Harness()
    harness.operations.fail_at.add("activate")

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "activation_failed"
    rollback_pending = (
        "journal_transition",
        ProvisioningPhase.ROLLBACK_PENDING.value,
    )
    assert rollback_pending in harness.events
    assert (
        "rollback",
        StoredPanelLayout.ABSENT.value,
        _TRANSACTION_ID,
    ) in harness.events
    assert ("journal_absent_rollback_complete",) in harness.events
    assert harness.events.index(rollback_pending) < next(
        index for index, event in enumerate(harness.events) if event[0] == "rollback"
    )
    assert harness.journal.record is None
    assert _exception_graph(raised.value) == [raised.value]


async def test_health_subscription_failure_after_boundary_uses_exact_rollback() -> None:
    harness = _Harness()
    harness.observer.fail_subscribe = True

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "health_subscribe_failed"
    assert any(event[0] == "rollback" for event in harness.events)
    assert harness.journal.record is None
    assert _exception_graph(raised.value) == [raised.value]


async def test_install_cancellation_waits_for_exact_rollback_and_preserves_cancel() -> None:
    harness = _Harness()
    harness.operations.block_activation = asyncio.Event()
    harness.operations.block_rollback = asyncio.Event()
    task = asyncio.create_task(
        harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )
    )
    await harness.operations.activation_started.wait()

    task.cancel()
    await harness.operations.rollback_started.wait()
    await asyncio.sleep(0)

    assert task.done() is False
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.ROLLBACK_PENDING
    task.cancel()
    await asyncio.sleep(0)
    assert task.done() is False
    harness.operations.block_rollback.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert harness.journal.record is None
    assert harness.events[-1] == ("shell_close",)


async def test_cancel_after_staged_journal_commit_settles_then_cleans_candidate() -> None:
    harness = _Harness()
    harness.journal.block_after_create = True
    task = asyncio.create_task(
        harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )
    )
    await harness.journal.create_committed.wait()

    task.cancel()
    await asyncio.sleep(0)

    assert not task.done()
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.STAGED
    harness.journal.allow_create.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert not any(event[0] == "stage" for event in harness.events)
    assert ("cleanup_staged", _TRANSACTION_ID) in harness.events
    assert harness.journal.record is None
    assert harness.events[-1] == ("shell_close",)


async def test_cancel_during_staging_progress_compensates_durable_record() -> None:
    harness = _Harness()
    progress_started = asyncio.Event()
    phase_at_staging: ProvisioningPhase | None = None

    async def blocking_progress(update: ProvisioningProgress) -> None:
        nonlocal phase_at_staging
        harness.events.append(("progress", update.stage.value))
        if update.stage is ProvisioningProgressStage.STAGING:
            phase_at_staging = (
                None if harness.journal.record is None else harness.journal.record.phase
            )
            progress_started.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(
        harness.provisioner().async_install(
            _request(),
            _fleet(),
            blocking_progress,
        )
    )
    await asyncio.wait_for(progress_started.wait(), timeout=1.0)

    task.cancel()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert phase_at_staging is ProvisioningPhase.STAGED
    assert not any(event[0] == "stage" for event in harness.events)
    assert ("cleanup_staged", _TRANSACTION_ID) in harness.events
    assert harness.journal.record is None
    assert harness.events[-1] == ("shell_close",)


@pytest.mark.parametrize(
    ("phase", "expected_compensation"),
    [
        (ProvisioningPhase.ACTIVATION_PENDING, "cleanup_staged"),
        (ProvisioningPhase.ACTIVATED, "rollback"),
        (ProvisioningPhase.VERIFYING, "rollback"),
    ],
)
async def test_cancel_after_durable_phase_write_uses_safe_predecessor_compensation(
    phase: ProvisioningPhase,
    expected_compensation: str,
) -> None:
    harness = _Harness()
    harness.journal.block_after_transition = phase
    task = asyncio.create_task(
        harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )
    )
    await harness.journal.transition_committed.wait()

    task.cancel()
    await asyncio.sleep(0)
    harness.journal.allow_transition.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert any(event[0] == expected_compensation for event in harness.events)
    assert harness.journal.record is None
    assert harness.events[-1] == ("shell_close",)


async def test_settle_preserves_same_turn_cancellation_race() -> None:
    for _ in range(20):
        loop = asyncio.get_running_loop()
        operation: asyncio.Future[None] = loop.create_future()
        task = asyncio.create_task(_settle(operation))
        await asyncio.sleep(0)
        loop.call_soon(operation.set_result, None)
        loop.call_soon(task.cancel)

        outcome = await task

        assert outcome.cancellation is not None
        assert outcome.error is None


async def test_settle_classifies_dependency_cancellation_as_child_failure() -> None:
    async def internally_cancelled() -> None:
        raise asyncio.CancelledError("inner-cleanup")

    outcome = await _settle(internally_cancelled())

    assert isinstance(outcome.error, asyncio.CancelledError)
    assert outcome.error.args == ("inner-cleanup",)
    assert outcome.cancellation is None
    owner = asyncio.current_task()
    assert owner is not None
    assert owner.cancelling() == 0


@pytest.mark.parametrize("delivered", [False, True])
async def test_settle_distinguishes_pending_cancel_from_earlier_delivery(delivered: bool) -> None:
    async def attempt() -> None:
        owner = asyncio.current_task()
        assert owner is not None
        owner.cancel("before entry")
        if delivered:
            with pytest.raises(asyncio.CancelledError):
                await asyncio.sleep(0)
        result = await _settle(asyncio.sleep(0))
        assert (result.cancellation is None) is delivered
        assert result.error is None

    await asyncio.create_task(attempt())


@pytest.mark.parametrize("failure", [RuntimeError, asyncio.CancelledError])
async def test_settle_consumes_late_failure_after_cancel(failure: type[BaseException]) -> None:
    loop = asyncio.get_running_loop()
    original = loop.get_exception_handler()
    contexts: list[dict[str, Any]] = []
    started = asyncio.Event()
    release = asyncio.Event()

    async def operation() -> None:
        started.set()
        await release.wait()
        raise failure("late child failure")

    loop.set_exception_handler(lambda _loop, context: contexts.append(context))
    try:
        task = asyncio.create_task(_settle(operation()))
        await started.wait()
        task.cancel("owner")
        await asyncio.sleep(0)
        release.set()
        outcome = await task
        await asyncio.sleep(0)
        assert outcome.cancellation is not None and outcome.cancellation.args == ("owner",)
        assert isinstance(outcome.error, failure)
        assert not contexts
    finally:
        loop.set_exception_handler(original)


async def test_settle_preserves_latest_repeated_caller_cancellation() -> None:
    started = asyncio.Event()
    release = asyncio.Event()

    async def operation() -> None:
        started.set()
        await release.wait()

    task = asyncio.create_task(_settle(operation()))
    await started.wait()
    task.cancel("first-control")
    await asyncio.sleep(0)
    task.cancel("newest-control")
    await asyncio.sleep(0)
    release.set()

    outcome = await task

    assert outcome.error is None
    assert outcome.cancellation is not None
    assert outcome.cancellation.args == ("newest-control",)


async def test_cancel_during_observer_close_rolls_back_despite_repeated_cancel() -> None:
    harness = _Harness()
    harness.observer.block_close = asyncio.Event()
    harness.operations.block_rollback = asyncio.Event()
    task = asyncio.create_task(
        harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )
    )
    await harness.observer.close_started.wait()

    task.cancel()
    task.cancel()
    harness.observer.block_close.set()
    await asyncio.wait_for(harness.operations.rollback_started.wait(), timeout=1.0)

    assert task.done() is False
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.ROLLBACK_PENDING
    task.cancel()
    await asyncio.sleep(0)
    assert task.done() is False
    harness.operations.block_rollback.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert harness.journal.record is None
    assert harness.events[-1] == ("shell_close",)


async def test_observer_close_failure_rolls_back_without_leaking_context() -> None:
    harness = _Harness()
    harness.observer.fail_close = True

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "cleanup_failed"
    assert any(event[0] == "rollback" for event in harness.events)
    assert harness.journal.record is None
    assert _exception_graph(raised.value) == [raised.value]


async def test_synchronous_observer_close_failure_is_redacted_and_rolls_back() -> None:
    harness = _Harness()

    def fail_close() -> None:
        raise RuntimeError("SECRET synchronous close failure")

    harness.observer.async_close = fail_close  # type: ignore[method-assign,assignment]

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "cleanup_failed"
    assert any(event[0] == "rollback" for event in harness.events)
    assert harness.journal.record is None
    assert harness.events[-1] == ("shell_close",)
    assert _exception_graph(raised.value) == [raised.value]


async def test_rollback_progress_cancellation_cannot_skip_exact_rollback() -> None:
    harness = _Harness()
    harness.operations.fail_at.add("activate")

    async def cancelling_progress(update: ProvisioningProgress) -> None:
        harness.events.append(("progress", update.stage.value))
        if update.stage.value == "rolling_back":
            raise asyncio.CancelledError("SECRET progress cancellation")

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            cancelling_progress,
        )

    assert raised.value.code == "activation_failed"
    assert any(event[0] == "rollback" for event in harness.events)
    assert harness.journal.record is None
    assert _exception_graph(raised.value) == [raised.value]


async def test_hung_rollback_progress_is_bounded_after_durable_intent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _Harness()
    harness.operations.fail_at.add("activate")
    progress_started = asyncio.Event()
    release_progress = asyncio.Event()
    phase_at_progress: ProvisioningPhase | None = None
    monkeypatch.setattr(
        panel_provisioner,
        "_PROGRESS_TIMEOUT_SECONDS",
        0.01,
        raising=False,
    )

    async def hanging_progress(update: ProvisioningProgress) -> None:
        nonlocal phase_at_progress
        harness.events.append(("progress", update.stage.value))
        if update.stage.value == "rolling_back":
            phase_at_progress = (
                None if harness.journal.record is None else harness.journal.record.phase
            )
            progress_started.set()
            await release_progress.wait()

    task = asyncio.create_task(
        harness.provisioner().async_install(
            _request(),
            _fleet(),
            hanging_progress,
        )
    )
    raised: PanelProvisioningError | None = None
    try:
        await asyncio.wait_for(progress_started.wait(), timeout=1.0)
        done, _ = await asyncio.wait({task}, timeout=1.0)
        completed_without_external_release = task in done
    finally:
        release_progress.set()
        try:
            await task
        except PanelProvisioningError as error:
            raised = error

    assert completed_without_external_release
    assert raised is not None
    assert raised.code == "activation_failed"
    assert phase_at_progress is ProvisioningPhase.ROLLBACK_PENDING
    assert any(event[0] == "rollback" for event in harness.events)
    assert harness.journal.record is None
    assert _exception_graph(raised) == [raised]


async def test_cancel_during_final_shell_close_reconnects_and_rolls_back() -> None:
    harness = _Harness()
    harness.shell.block_close = asyncio.Event()
    harness.operations.block_rollback = asyncio.Event()
    task = asyncio.create_task(
        harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )
    )
    await harness.shell.close_started.wait()

    task.cancel()
    task.cancel()
    harness.shell.block_close.set()
    await asyncio.wait_for(harness.operations.rollback_started.wait(), timeout=1.0)

    assert task.done() is False
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.ROLLBACK_PENDING
    task.cancel()
    harness.operations.block_rollback.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert harness.journal.record is None
    assert harness.shell.close_count == 2
    assert harness.events[-1] == ("shell_close",)


async def test_final_shell_close_failure_does_not_rollback_verified_panel() -> None:
    harness = _Harness()
    harness.shell.fail_close_once = True

    result = await harness.provisioner().async_install(
        _request(),
        _fleet(),
        harness.progress,
    )

    assert result.health == _health()
    assert not any(event[0] == "rollback" for event in harness.events)
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.VERIFYING
    assert harness.shell.close_count == 1
    assert sum(event[0] == "shell_factory" for event in harness.events) == 1
    assert not any(event[0] in {"cleanup_staged", "repair"} for event in harness.events)


async def test_rollback_failure_stays_pending_and_reports_only_fixed_codes() -> None:
    harness = _Harness()
    harness.operations.fail_at.update({"activate", "rollback"})

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "activation_failed"
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.ROLLBACK_PENDING
    assert (
        "repair",
        _TRANSACTION_ID,
        "activation_failed",
        "rollback_failed",
    ) in harness.events
    assert "SECRET" not in repr(raised.value)
    assert _exception_graph(raised.value) == [raised.value]


def test_panel_snapshot_adapters_round_trip_concrete_panel_ops_dto() -> None:
    stored = _release_link_snapshot()

    operational = panel_snapshot_from_stored(stored)

    assert stored_snapshot_from_panel(operational) == stored
    assert repr(operational) == "PanelSnapshot(<redacted>)"


def test_panel_snapshot_adapters_round_trip_bridge_less_legacy_residue() -> None:
    absent_file = StoredFileSnapshot(content=None, mode=None)
    absent_service = StoredServiceSnapshot(
        unit_file=absent_file,
        enabled=False,
        active=False,
    )
    stored = StoredPanelSnapshot(
        layout=StoredPanelLayout.LEGACY_FIXED,
        active_release_target=None,
        environment_file=absent_file,
        version_file=absent_file,
        bridge_service=absent_service,
        wifi_watchdog_service=StoredServiceSnapshot(
            unit_file=StoredFileSnapshot(
                content=b"orphaned-wifi-unit",
                mode=0o644,
            ),
            enabled=True,
            active=False,
        ),
        bus_watchdog_service=absent_service,
        selected_components=(COMPONENT_WIFI_WATCHDOG,),
    )

    operational = panel_snapshot_from_stored(stored)

    assert stored_snapshot_from_panel(operational) == stored
    assert operational.selected_components == (COMPONENT_WIFI_WATCHDOG,)


async def test_upgrade_failure_rolls_back_exact_distinct_snapshot() -> None:
    harness = _Harness()
    expected = panel_snapshot_from_stored(_release_link_snapshot())
    harness.operations.snapshot = expected
    harness.operations.fail_at.add("activate")

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(
                selected_components=(
                    COMPONENT_BRIDGE,
                    COMPONENT_WIFI_WATCHDOG,
                    COMPONENT_BUS_WATCHDOG,
                )
            ),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "activation_failed"
    assert harness.journal.created_record is not None
    assert harness.journal.created_record.operation is ProvisioningOperation.UPGRADE
    assert harness.operations.rolled_back_snapshot == expected
    assert harness.journal.record is None


async def test_post_activation_rollback_prunes_candidate_before_journal_clear() -> None:
    harness = _Harness()
    harness.operations.fail_at.add("activate")

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    rollback = next(index for index, event in enumerate(harness.events) if event[0] == "rollback")
    cleanup = next(
        index for index, event in enumerate(harness.events) if event[0] == "cleanup_staged"
    )
    journal_clear = next(
        index
        for index, event in enumerate(harness.events)
        if event[0] == "journal_absent_rollback_complete"
    )
    assert rollback < cleanup < journal_clear
    assert raised.value.code == "activation_failed"
    assert harness.journal.record is None


async def test_post_rollback_candidate_cleanup_failure_stays_durable() -> None:
    harness = _Harness()
    harness.operations.fail_at.update({"activate", "cleanup"})

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "activation_failed"
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.ROLLBACK_PENDING
    assert (
        "repair",
        _TRANSACTION_ID,
        "activation_failed",
        "rollback_failed",
    ) in harness.events
    assert _exception_graph(raised.value) == [raised.value]


async def test_concrete_panel_preflight_launcher_matches_orchestration_seam() -> None:
    shell = FakeShell()
    await shell.connect()
    launcher: PanelPreflightLauncher = panel_ops.panel_preflight_launcher(
        shell,
        _staged_release(
            _VERSION,
            _TRANSACTION_ID,
            (COMPONENT_BRIDGE, COMPONENT_BUS_WATCHDOG),
        ),
    )
    request = PreflightRequest(
        setup_id=_SETUP_ID,
        panel_nonce="panel-nonce",
        ha_nonce="ha-nonce",
        timeout_seconds=10.0,
    )

    process = await launcher(request.to_json())

    assert process is shell.started_processes[0]
    assert isinstance(process, FakePanelProcess)


async def test_custom_tls_ca_is_owned_by_release_before_preflight() -> None:
    harness = _Harness()

    await harness.provisioner().async_install(
        _request(),
        _fleet(custom_ca=True),
        harness.progress,
    )

    journal = next(
        index for index, event in enumerate(harness.events) if event[0] == "journal_create"
    )
    stage = next(index for index, event in enumerate(harness.events) if event[0] == "stage")
    preflight = next(index for index, event in enumerate(harness.events) if event[0] == "preflight")
    assert journal < stage < preflight
    assert harness.events[stage][-1] is True
    assert not any(event[0] == "stage_ca" for event in harness.events)


async def test_custom_tls_bundle_cannot_silently_omit_public_ca() -> None:
    harness = _Harness()
    harness.omit_custom_ca = True

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(custom_ca=True),
            harness.progress,
        )

    assert raised.value.code == "release_prepare_failed"
    assert not any(event[0] == "stage" for event in harness.events)
    assert _exception_graph(raised.value) == [raised.value]


@pytest.mark.parametrize(
    ("phase", "expected_operation"),
    [
        (ProvisioningPhase.STAGED, "cleanup_staged"),
        (ProvisioningPhase.ACTIVATION_PENDING, "rollback"),
        (ProvisioningPhase.ROLLBACK_PENDING, "rollback"),
    ],
)
async def test_recovery_cleans_or_rolls_back_interrupted_mutation_phases(
    phase: ProvisioningPhase,
    expected_operation: str,
) -> None:
    harness = _Harness()
    harness.journal.record = _record(phase)

    await harness.provisioner().async_recover(harness.progress)

    assert any(event[0] == expected_operation for event in harness.events)
    assert harness.journal.record is None
    assert harness.events[-1] == ("shell_close",)
    if phase is ProvisioningPhase.STAGED:
        assert not any(event[0] == "rollback" for event in harness.events)


async def test_successful_recovery_retry_clears_prior_transaction_repair() -> None:
    """A non-fixable rollback issue cannot survive the retry that resolves it."""
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.ROLLBACK_PENDING)
    harness.operations.fail_at.add("rollback")

    with pytest.raises(PanelProvisioningError, match="rollback_failed"):
        await harness.provisioner().async_recover(harness.progress)

    assert harness.repair_reporter.cleared == []
    assert any(event[0] == "repair" for event in harness.events)

    harness.operations.fail_at.remove("rollback")
    await harness.provisioner().async_recover(harness.progress)

    assert harness.journal.record is None
    assert harness.repair_reporter.cleared == [_TRANSACTION_ID]


async def test_recovery_rejects_unpinned_shell_before_password_authentication() -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.ACTIVATION_PENDING)
    harness.shell = _EventShell(harness.events, pinned=None)

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_recover(harness.progress)

    assert raised.value.code == "panel_identity_mismatch"
    assert not any(event[0] == "shell_connect" for event in harness.events)
    assert not any(event[0] == "rollback" for event in harness.events)
    assert harness.journal.record is not None
    assert harness.journal.record.last_error == StoredJournalError(
        stage="recovery", code="panel_identity_mismatch"
    )
    assert _exception_graph(raised.value) == [raised.value]


@pytest.mark.parametrize(
    "phase",
    [ProvisioningPhase.ACTIVATED, ProvisioningPhase.VERIFYING],
)
async def test_recovery_subscribes_before_restart_and_leaves_flow_pending(
    phase: ProvisioningPhase,
) -> None:
    harness = _Harness()
    harness.journal.record = _record(phase)

    await harness.provisioner().async_recover(harness.progress)

    positions = {
        name: next(index for index, event in enumerate(harness.events) if event[0] == name)
        for name in (
            "health_subscribe",
            "restart_stopped",
            "health_boundary",
            "restart",
            "health_wait",
        )
    }
    assert (
        positions["health_subscribe"]
        < positions["restart_stopped"]
        < positions["health_boundary"]
        < positions["restart"]
        < positions["health_wait"]
    )
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT
    assert harness.events[-1] == ("shell_close",)


async def test_recovery_verified_candidate_commits_only_exact_transaction_match() -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.ACTIVATED)
    harness.lookup = TransactionLookup(
        TransactionLookupState.MATCHED,
        subentry_id="panel-subentry-id",
    )

    await harness.provisioner().async_recover(harness.progress)

    assert ("journal_commit", "panel-subentry-id") in harness.events
    assert harness.journal.record is None


@pytest.mark.parametrize(
    "phase",
    (ProvisioningPhase.ACTIVATED, ProvisioningPhase.VERIFYING),
)
async def test_recovery_aborted_candidate_rolls_back_without_restart_or_health(
    phase: ProvisioningPhase,
) -> None:
    harness = _Harness()
    harness.journal.record = _record(phase)
    harness.lookup = TransactionLookup(TransactionLookupState.FLOW_ABORTED_OR_ABSENT)

    await harness.provisioner().async_recover(harness.progress)

    assert not any(
        isinstance(event[0], str) and event[0].startswith("health_") for event in harness.events
    )
    assert not any(
        isinstance(event[0], str) and event[0].startswith("restart") for event in harness.events
    )
    assert any(event[0] == "rollback" for event in harness.events)
    assert harness.journal.record is None


async def test_recovery_health_failure_rolls_back_instead_of_leaving_candidate() -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.ACTIVATED)
    harness.observer.fail_wait = True

    await harness.provisioner().async_recover(harness.progress)

    assert any(event[0] == "rollback" for event in harness.events)
    assert harness.journal.record is None
    assert harness.events[-1] == ("shell_close",)


@pytest.mark.parametrize(
    ("lookup", "expected_phase", "operation"),
    [
        (
            TransactionLookup(
                TransactionLookupState.MATCHED,
                subentry_id="panel-subentry-id",
            ),
            None,
            "journal_commit",
        ),
        (
            TransactionLookup(TransactionLookupState.FLOW_PENDING),
            ProvisioningPhase.PENDING_CONFIG_COMMIT,
            None,
        ),
        (
            TransactionLookup(TransactionLookupState.FLOW_ABORTED_OR_ABSENT),
            None,
            "rollback",
        ),
    ],
)
async def test_pending_commit_recovery_uses_authoritative_tri_state_lookup(
    lookup: TransactionLookup,
    expected_phase: ProvisioningPhase | None,
    operation: str | None,
) -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.PENDING_CONFIG_COMMIT)
    harness.lookup = lookup

    await harness.provisioner().async_recover(harness.progress)

    if expected_phase is None:
        assert harness.journal.record is None
    else:
        assert harness.journal.record is not None
        assert harness.journal.record.phase is expected_phase
    if operation is not None:
        assert any(event[0] == operation for event in harness.events)
    if lookup.state is TransactionLookupState.FLOW_PENDING:
        assert not any(event[0] == "rollback" for event in harness.events)


@pytest.mark.parametrize(
    ("phase", "terminal_event"),
    [
        (ProvisioningPhase.COMMITTED, "journal_clear_committed"),
        (ProvisioningPhase.ROLLED_BACK, "journal_rollback_complete"),
    ],
)
async def test_terminal_recovery_retries_journal_cleanup(
    phase: ProvisioningPhase,
    terminal_event: str,
) -> None:
    harness = _Harness()
    harness.journal.record = _record(phase)
    harness.lookup = TransactionLookup(
        TransactionLookupState.MATCHED,
        subentry_id="panel-subentry-id",
    )

    await harness.provisioner().async_recover(harness.progress)

    assert any(event[0] == terminal_event for event in harness.events)
    assert harness.journal.record is None
    assert not any(event[0] == "shell_connect" for event in harness.events)


async def test_committed_recovery_needs_no_removed_transaction_marker() -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.COMMITTED)
    harness.lookup = TransactionLookup(TransactionLookupState.FLOW_ABORTED_OR_ABSENT)

    await harness.provisioner().async_recover(harness.progress)

    assert ("journal_clear_committed",) in harness.events
    assert harness.journal.record is None
    assert not any(event[0] == "transaction_lookup" for event in harness.events)
    assert not any(event[0] == "shell_connect" for event in harness.events)


async def test_pending_and_commit_hooks_preserve_exact_transaction_identity() -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.VERIFYING)
    provisioner = harness.provisioner()

    await provisioner.async_mark_pending_config_commit(_TRANSACTION_ID)
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT
    assert harness.repair_reporter.cleared == []

    await provisioner.async_complete_config_commit(
        _TRANSACTION_ID,
        subentry_id="panel-subentry-id",
    )
    assert harness.journal.record is None
    assert ("journal_commit", "panel-subentry-id") in harness.events
    assert harness.repair_reporter.cleared == [_TRANSACTION_ID]


async def test_pending_hook_is_idempotent_only_for_exact_pending_transaction() -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.PENDING_CONFIG_COMMIT)

    await harness.provisioner().async_mark_pending_config_commit(_TRANSACTION_ID)

    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT
    assert not any(event[0] == "journal_transition" for event in harness.events)


@pytest.mark.parametrize(
    ("record", "transaction_id"),
    [
        (None, _TRANSACTION_ID),
        (_record(ProvisioningPhase.PENDING_CONFIG_COMMIT), _OTHER_TRANSACTION_ID),
        (_record(ProvisioningPhase.STAGED), _TRANSACTION_ID),
        (_record(ProvisioningPhase.COMMITTED), _TRANSACTION_ID),
    ],
    ids=["missing", "wrong_transaction", "staged", "committed"],
)
async def test_pending_hook_idempotency_fails_closed(
    record: ProvisioningRecord | None,
    transaction_id: UUID,
) -> None:
    harness = _Harness()
    harness.journal.record = record

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_mark_pending_config_commit(transaction_id)

    assert raised.value.code == "commit_failed"


async def test_queued_recovery_may_advance_before_original_pending_hook() -> None:
    """A queued installer can recover VERIFYING before the original flow resumes."""
    harness = _Harness()
    operation_lock = asyncio.Lock()
    original = harness.provisioner(operation_lock)
    contender = harness.provisioner(operation_lock)
    result = await original.async_install(
        _request(),
        _fleet(),
        harness.progress,
    )
    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.VERIFYING

    harness.journal.block_pending_commit = asyncio.Event()
    contender_task = asyncio.create_task(
        contender.async_install(
            _request(),
            _fleet(),
            harness.progress,
        )
    )
    await harness.journal.pending_commit_started.wait()
    mark_task = asyncio.create_task(
        original.async_mark_pending_config_commit(result.transaction_id)
    )
    await asyncio.sleep(0)
    assert mark_task.done() is False

    harness.journal.block_pending_commit.set()
    with pytest.raises(PanelProvisioningError) as raised:
        await contender_task
    assert raised.value.code == "transaction_in_progress"
    await mark_task

    final_record = await harness.journal.async_load()
    assert final_record is not None
    assert final_record.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT
    assert (
        sum(
            event
            == (
                "journal_transition",
                ProvisioningPhase.PENDING_CONFIG_COMMIT.value,
            )
            for event in harness.events
        )
        == 1
    )


async def test_pending_commit_hook_settles_write_under_repeated_cancel() -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.VERIFYING)
    harness.journal.block_pending_commit = asyncio.Event()
    task = asyncio.create_task(
        harness.provisioner().async_mark_pending_config_commit(_TRANSACTION_ID)
    )
    await harness.journal.pending_commit_started.wait()

    task.cancel()
    task.cancel()
    await asyncio.sleep(0)
    assert task.done() is False
    harness.journal.block_pending_commit.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert harness.journal.record is not None
    assert harness.journal.record.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT


async def test_complete_commit_hook_settles_write_under_repeated_cancel() -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.PENDING_CONFIG_COMMIT)
    harness.journal.block_complete_commit = asyncio.Event()
    task = asyncio.create_task(
        harness.provisioner().async_complete_config_commit(
            _TRANSACTION_ID,
            subentry_id="panel-subentry-id",
        )
    )
    await harness.journal.complete_commit_started.wait()

    task.cancel()
    task.cancel()
    await asyncio.sleep(0)
    assert task.done() is False
    harness.journal.block_complete_commit.set()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert harness.journal.record is None
    assert ("journal_commit", "panel-subentry-id") in harness.events
    assert harness.repair_reporter.cleared == [_TRANSACTION_ID]


async def test_install_never_starts_second_transaction_while_recovery_is_pending() -> None:
    harness = _Harness()
    harness.journal.record = _record(ProvisioningPhase.PENDING_CONFIG_COMMIT)

    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(
            _request(),
            _fleet(),
            harness.progress,
        )

    assert raised.value.code == "transaction_in_progress"
    assert not any(event[0] == "identity" for event in harness.events)


async def test_install_bounds_wait_for_shared_lock_without_releasing_owner(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from custom_components.brilliant_mqtt import panel_provisioner

    monkeypatch.setattr(panel_provisioner, "INSTALL_LOCK_TIMEOUT_SECONDS", 0.001, raising=False)
    harness = _Harness()
    lock = asyncio.Lock()
    async with lock:
        with pytest.raises(PanelProvisioningError, match="transaction_in_progress"):
            async with asyncio.timeout(1):
                await harness.provisioner(lock).async_install(
                    _request(), _fleet(), harness.progress
                )
        assert lock.locked()
    assert harness.events == []


async def test_install_existing_journal_recovery_has_deadline_and_settles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from custom_components.brilliant_mqtt import panel_provisioner

    monkeypatch.setattr(panel_provisioner, "RECOVERY_TIMEOUT_SECONDS", 0.001)
    harness = _Harness()
    record = _record(ProvisioningPhase.PENDING_CONFIG_COMMIT)
    harness.journal.record = record
    provisioner = harness.provisioner()
    settled = asyncio.Event()
    release = asyncio.Event()

    async def stalled(*_args: object) -> None:
        try:
            await release.wait()
            raise RuntimeError("released test recovery")
        finally:
            settled.set()

    monkeypatch.setattr(provisioner, "_async_recover_record", stalled)
    task = asyncio.create_task(provisioner.async_install(_request(), _fleet(), harness.progress))
    try:
        await asyncio.sleep(0.02)
        assert task.done(), "existing journal recovery must obey its deadline"
        with pytest.raises(PanelProvisioningError, match="rollback_deadline_exceeded"):
            await task
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
    assert settled.is_set()
    assert harness.journal.record == record
    assert not provisioner._lock.locked()
    assert not any(event[0] == "identity" for event in harness.events)


@pytest.mark.parametrize(
    ("raised_code", "expected"),
    [
        ("snapshot_probe_failed", "snapshot_probe_failed"),
        ("service_crash_looping", "service_crash_looping"),
        ("baseline_capture_interrupted", "baseline_capture_interrupted"),
        ("snapshot_payload_invalid", "snapshot_failed"),
    ],
)
async def test_snapshot_probe_failure_is_safe_and_actionable(
    monkeypatch: pytest.MonkeyPatch, raised_code: str, expected: str
) -> None:
    harness = _Harness()

    async def failed(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        raise panel_ops.PanelOpError(f"{raised_code}: SECRET remote output")

    monkeypatch.setattr(harness.operations, "snapshot_panel", failed)
    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(_request(), _fleet(), harness.progress)
    assert raised.value.code == expected
    assert "SECRET" not in str(raised.value)
    assert harness.journal.record is None


@pytest.mark.parametrize("with_service", [True, False])
async def test_snapshot_probe_refusal_keeps_only_bounded_service_state(
    monkeypatch: pytest.MonkeyPatch, with_service: bool
) -> None:
    """#226: the unsettled unit and systemd state survive; command failures carry none."""
    harness = _Harness()
    service = panel_ops.UnsettledService("bridge", "activating", "auto-restart")

    async def failed(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        if with_service:
            raise panel_ops.SnapshotProbeUnsettled(service)
        raise panel_ops.PanelOpError("snapshot_probe_failed: SECRET remote output")

    monkeypatch.setattr(harness.operations, "snapshot_panel", failed)
    with pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(_request(), _fleet(), harness.progress)
    assert raised.value.code == "snapshot_probe_failed"
    assert raised.value.service_state == (service if with_service else None)
    assert "SECRET" not in repr(raised.value)


def test_service_state_is_only_valid_for_a_snapshot_probe_refusal() -> None:
    service = panel_ops.UnsettledService("bridge", "activating", "auto-restart")
    with pytest.raises(ValueError, match="invalid_panel_provisioning_error_code"):
        PanelProvisioningError("snapshot_failed", service_state=service)


async def test_snapshot_probe_refusal_preserves_probe_detail_and_logs_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """#406: fresh onboarding logs and preserves allowlisted snapshot probe detail."""
    harness = _Harness()
    detail = panel_ops.SnapshotProbeDetail(step="layout", exit_status=46, reason="sample_gap")

    async def failed(_shell: PanelShell) -> panel_ops.PanelSnapshot:
        err = panel_ops.PanelOpError(
            "snapshot_probe_failed", exit_status=46, stderr="SECRET 192.0.2.9"
        )
        err.probe_detail = detail
        raise err

    monkeypatch.setattr(harness.operations, "snapshot_panel", failed)
    with caplog.at_level("WARNING"), pytest.raises(PanelProvisioningError) as raised:
        await harness.provisioner().async_install(_request(), _fleet(), harness.progress)

    assert raised.value.code == "snapshot_probe_failed"
    assert raised.value.service_state is None
    assert raised.value.probe_detail == detail
    assert "SECRET" not in repr(raised.value)
    assert "192.0.2.9" not in caplog.text
    assert "SECRET" not in caplog.text
    assert "step=layout" in caplog.text
    assert "exit_status=46" in caplog.text
    assert "reason=sample_gap" in caplog.text

    with pytest.raises(ValueError, match="invalid_panel_provisioning_error_code"):
        PanelProvisioningError("snapshot_failed", probe_detail=detail)


async def test_cancelling_install_waiter_preserves_shared_lock_owner() -> None:
    harness = _Harness()
    lock = asyncio.Lock()
    async with lock:
        task = asyncio.create_task(
            harness.provisioner(lock).async_install(_request(), _fleet(), harness.progress)
        )
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert lock.locked()
        assert harness.events == []
    assert not lock.locked()


async def _unused_preflight(_raw_request: str) -> FakePanelProcess:
    return FakePanelProcess()


async def test_install_journal_disk_failure_keeps_captured_baseline_recoverable(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from unittest.mock import AsyncMock

    from custom_components.brilliant_mqtt.provisioning_journal import JOURNAL_STORAGE_KEY, Store
    from tests.test_provisioning_journal import _install_real_store

    _install_real_store(hass, monkeypatch, tmp_path)
    original_write = Store._async_write_data

    async def fail_journal(store: Store, data: dict[str, object]) -> None:
        if store.key == JOURNAL_STORAGE_KEY:
            raise OSError("journal disk failure")
        await original_write(store, data)

    monkeypatch.setattr(Store, "_async_write_data", fail_journal)
    harness = _Harness()
    journal = ProvisioningJournal(hass)
    monkeypatch.setattr(harness, "journal", journal)
    finalize = AsyncMock()
    stage = AsyncMock()
    capture = AsyncMock(wraps=harness.operations.capture_baseline)
    harness.ids = iter((_TRANSACTION_ID, _SETUP_ID, _OTHER_TRANSACTION_ID, _SETUP_ID))
    monkeypatch.setattr(harness.operations, "finalize_baseline", finalize)
    monkeypatch.setattr(harness.operations, "stage_release", stage)
    monkeypatch.setattr(harness.operations, "capture_baseline", capture)
    provisioner = harness.provisioner()

    with pytest.raises(PanelProvisioningError) as raised:
        await provisioner.async_install(_request(), _fleet(), harness.progress)

    assert raised.value.code == "journal_failed"
    restarted = ProvisioningJournal(hass)
    assert await restarted.async_load() is None
    retained = await restarted.async_retained(_TRANSACTION_ID)
    assert retained is not None and retained.ownerless_unactivated_discard_allowed
    assert retained.record.prior_snapshot.baseline == harness.operations.snapshot.baseline
    finalize.assert_not_awaited()
    stage.assert_not_awaited()
    monkeypatch.setattr(Store, "_async_write_data", original_write)
    with pytest.raises(PanelProvisioningError, match="baseline_retained_finalize_first"):
        await provisioner.async_install(_request(), _fleet(), harness.progress)
    assert capture.await_count == 1
    assert await restarted.async_retained_records() == (retained,)
    monkeypatch.setattr(provisioner, "_retained_owner_exists", AsyncMock(return_value=False))
    await provisioner.async_discard_unactivated_ownerless_baseline(
        retained, _request().host, _request().root_password, HostIdentity(_PUBLIC_KEY, _FINGERPRINT)
    )
    assert await restarted.async_retained_records() == ()
    assert finalize.await_count == 1


async def test_ownerless_discard_marker_does_not_block_another_panels_recovery(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from unittest.mock import AsyncMock

    from tests.test_config_flow import _OTHER_FINGERPRINT, _OTHER_PUBLIC_KEY
    from tests.test_provisioning_journal import _install_real_store

    _install_real_store(hass, monkeypatch, tmp_path)
    journal = ProvisioningJournal(hass)
    first = _record(ProvisioningPhase.STAGED)
    await journal.async_create(first)
    await journal.async_complete_cleanup(first.transaction_id)
    retained = await journal.async_retained(first.transaction_id)
    assert retained is not None
    marked = await journal.async_begin_ownerless_unactivated_discard(retained)
    other = replace(
        first,
        transaction_id=_OTHER_TRANSACTION_ID,
        operation=ProvisioningOperation.UPDATE,
        panel_request=replace(
            first.panel_request,
            host="second.local",
            slug="second",
            public_key=_OTHER_PUBLIC_KEY,
            fingerprint=_OTHER_FINGERPRINT,
        ),
    )
    await journal.async_create(other)
    harness = _Harness()
    monkeypatch.setattr(harness, "journal", journal)
    provisioner = harness.provisioner()
    resolver = AsyncMock(side_effect=AssertionError("ownerless marker needs fresh authority"))
    monkeypatch.setattr(provisioner, "_credential_resolver", resolver)
    recovered: list[ProvisioningRecord] = []

    async def recover(record: ProvisioningRecord, _progress: object) -> None:
        recovered.append(record)
        await journal.async_complete_cleanup(record.transaction_id)

    monkeypatch.setattr(provisioner, "_async_recover_record", recover)
    await provisioner.async_recover()
    assert recovered == [other]
    assert await journal.async_load() is None
    assert await journal.async_retained(first.transaction_id) == marked
    resolver.assert_not_awaited()
    monkeypatch.setattr(provisioner, "_retained_owner_exists", AsyncMock(return_value=False))
    await provisioner.async_discard_unactivated_ownerless_baseline(
        marked, _request().host, _request().root_password, HostIdentity(_PUBLIC_KEY, _FINGERPRINT)
    )
    assert await journal.async_retained(first.transaction_id) is None
    assert await journal.async_retained(other.transaction_id) is not None


@pytest.mark.parametrize("journal_write_fails", (False, True))
@pytest.mark.parametrize("finalize_fault", (None, "error", "cancel", "owner_during_proof"))
async def test_discard_unactivated_baseline_requires_matching_capture_and_no_candidate(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    journal_write_fails: bool,
    finalize_fault: str | None,
) -> None:
    from unittest.mock import AsyncMock

    from custom_components.brilliant_mqtt.provisioning_journal import (
        JOURNAL_STORAGE_KEY,
        ProvisioningJournalError,
        Store,
    )
    from tests.test_provisioning_journal import _install_real_store

    _install_real_store(hass, monkeypatch, tmp_path)
    journal = ProvisioningJournal(hass)
    record = _record(ProvisioningPhase.STAGED)
    if journal_write_fails:
        original_write = Store._async_write_data

        async def fail_journal(store: Store, data: dict[str, object]) -> None:
            if store.key == JOURNAL_STORAGE_KEY:
                raise OSError("journal disk failure")
            await original_write(store, data)

        monkeypatch.setattr(Store, "_async_write_data", fail_journal)
        with pytest.raises(ProvisioningJournalError):
            await journal.async_create(record)
        monkeypatch.setattr(Store, "_async_write_data", original_write)
        journal = ProvisioningJournal(hass)
    else:
        await journal.async_create(record)
        await journal.async_complete_cleanup(record.transaction_id)
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "armed"
    events: list[str] = []
    shell = FakeShell(pinned=_PUBLIC_KEY)

    class _Ops:
        async def snapshot_panel(self, _shell: PanelShell) -> panel_ops.PanelSnapshot:
            events.append("snapshot")
            return panel_snapshot_from_stored(record.prior_snapshot)

        async def prove_unactivated_capture(
            self,
            _shell: PanelShell,
            snapshot: panel_ops.PanelSnapshot,
            *,
            version: str,
            transaction_id: UUID,
        ) -> None:
            events.append(f"prove:{version}:{transaction_id}")
            assert snapshot.baseline == record.prior_snapshot.baseline
            if finalize_fault == "owner_during_proof":
                provisioner._retained_owner_exists = AsyncMock(return_value=True)

        async def finalize_baseline(
            self, _shell: PanelShell, _snapshot: panel_ops.PanelSnapshot
        ) -> None:
            events.append("finalize")
            if finalize_fault == "error":
                raise panel_ops.PanelOpError("baseline_finalize_failed")
            if finalize_fault == "cancel":
                raise asyncio.CancelledError

    class _Reporter:
        async def async_report_rollback_failure(self, *_args: object, **_kwargs: object) -> None:
            return None

        async def async_clear_rollback_failure(self, transaction_id: UUID) -> None:
            events.append(f"clear:{transaction_id}")

    provisioner = PanelProvisioner(
        operation_lock=asyncio.Lock(),
        journal=journal,
        identity_fetcher=AsyncMock(return_value=HostIdentity(_PUBLIC_KEY, _FINGERPRINT)),
        shell_factory=lambda *_args: shell,
        inspector=AsyncMock(),
        duplicate_fingerprint=AsyncMock(return_value=False),
        operations=cast(Any, _Ops()),
        snapshot_to_stored=stored_snapshot_from_panel,
        snapshot_from_stored=panel_snapshot_from_stored,
        staged_release_factory=staged_release_from_journal,
        release_provider=AsyncMock(),
        preflight_launcher_factory=lambda *_args: _unused_preflight,
        broker_validator=AsyncMock(),
        health_observer_factory=lambda _slug: AsyncMock(),
        transaction_lookup=AsyncMock(),
        repair_reporter=_Reporter(),
        retained_owner_exists=AsyncMock(return_value=False),
    )
    identity = HostIdentity(_PUBLIC_KEY, _FINGERPRINT)

    async def discard(expected: RetainedRollback) -> None:
        await provisioner.async_discard_unactivated_ownerless_baseline(
            expected, "office.iot.example", "SECRET-root-password", identity
        )

    if finalize_fault == "owner_during_proof":
        with pytest.raises(PanelProvisioningError, match="ownerless_recovery_unavailable"):
            await discard(retained)
        assert "finalize" not in events
        assert await journal.async_retained_records() == (retained,)
        assert not shell.connected
        return
    if finalize_fault is not None:
        expected = asyncio.CancelledError if finalize_fault == "cancel" else panel_ops.PanelOpError
        with pytest.raises(expected):
            await discard(retained)
        restarted = ProvisioningJournal(hass)
        marked = await restarted.async_retained(record.transaction_id)
        assert marked is not None and marked.state == "finalizing"
        assert marked.ownerless_unactivated_discard_allowed
        assert not shell.connected
        finalize_fault = None
        await discard(marked)
    else:
        await discard(retained)

    assert await journal.async_load() is None
    assert await journal.async_retained_records() == ()
    assert events[0] == "snapshot"
    assert events[1] == f"prove:{_VERSION}:{record.transaction_id}"
    assert "finalize" in events
    assert shell.connect_count == (2 if events.count("finalize") == 2 else 1)
    assert not shell.connected


async def test_discard_refuses_when_panel_no_longer_matches_the_capture(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from unittest.mock import AsyncMock

    from tests.test_provisioning_journal import _install_real_store

    _install_real_store(hass, monkeypatch, tmp_path)
    caplog.set_level("WARNING")
    journal = ProvisioningJournal(hass)
    record = _record(ProvisioningPhase.STAGED)
    await journal.async_create(record)
    await journal.async_complete_cleanup(record.transaction_id)
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None
    events: list[str] = []

    class _Ops:
        async def snapshot_panel(self, _shell: PanelShell) -> panel_ops.PanelSnapshot:
            return panel_snapshot_from_stored(_release_link_snapshot())

        async def prove_unactivated_capture(self, *_args: object, **_kwargs: object) -> None:
            events.append("prove")

        async def finalize_baseline(self, *_args: object, **_kwargs: object) -> None:
            events.append("finalize")

    class _Reporter:
        async def async_report_rollback_failure(self, *_args: object, **_kwargs: object) -> None:
            return None

        async def async_clear_rollback_failure(self, _transaction_id: UUID) -> None:
            return None

    provisioner = PanelProvisioner(
        operation_lock=asyncio.Lock(),
        journal=journal,
        identity_fetcher=AsyncMock(return_value=HostIdentity(_PUBLIC_KEY, _FINGERPRINT)),
        shell_factory=lambda *_args: FakeShell(pinned=_PUBLIC_KEY),
        inspector=AsyncMock(),
        duplicate_fingerprint=AsyncMock(return_value=False),
        operations=cast(Any, _Ops()),
        snapshot_to_stored=stored_snapshot_from_panel,
        snapshot_from_stored=panel_snapshot_from_stored,
        staged_release_factory=staged_release_from_journal,
        release_provider=AsyncMock(),
        preflight_launcher_factory=lambda *_args: _unused_preflight,
        broker_validator=AsyncMock(),
        health_observer_factory=lambda _slug: AsyncMock(),
        transaction_lookup=AsyncMock(),
        repair_reporter=_Reporter(),
        retained_owner_exists=AsyncMock(return_value=False),
    )

    with pytest.raises(PanelProvisioningError) as raised:
        await provisioner.async_discard_unactivated_ownerless_baseline(
            retained,
            "office.iot.example",
            "SECRET-root-password",
            HostIdentity(_PUBLIC_KEY, _FINGERPRINT),
        )

    assert raised.value.code == "unactivated_baseline_not_proven"
    assert events == []
    assert raised.value.storage_reason is not None
    assert raised.value.storage_reason.startswith("snapshot mismatch:")
    assert "layout" in raised.value.storage_reason
    assert "SECRET" not in raised.value.storage_reason
    assert "MQTT_PASSWORD" not in raised.value.storage_reason
    assert "snapshot mismatch" in caplog.text
    assert "SECRET" not in caplog.text
    still = await journal.async_retained(record.transaction_id)
    assert still is not None and still.state == "armed"


def test_unactivated_probe_reasons_name_each_stage_without_secrets() -> None:
    from custom_components.brilliant_mqtt.panel_provisioner import _probe_failure_reason

    password = "SECRET-root-password"
    secrets = (password,)
    read_failed = panel_ops.PanelOpError(
        "baseline_read_failed",
        exit_status=1,
        stderr=f"AttributeError: lexists {password}",
    )
    read_reason = _probe_failure_reason(read_failed, secrets)
    assert read_reason.startswith("panel command failed: exit 1:")
    assert "lexists" in read_reason
    assert password not in read_reason

    restored = panel_ops.PanelOpError(
        "baseline_check_restored_failed",
        exit_status=2,
        stderr="ManifestError: baseline_restore_mismatch",
    )
    restored_reason = _probe_failure_reason(restored, secrets)
    assert restored_reason == "check_restored failed: baseline_restore_mismatch"

    verify = panel_ops.PanelOpError("baseline_verify_failed", stderr="baseline_digest_mismatch")
    assert _probe_failure_reason(verify, ()).startswith("verify_baseline failed:")
    assert "baseline_digest_mismatch" in _probe_failure_reason(verify, ())

    present = panel_ops.PanelOpError("baseline_candidate_present")
    assert _probe_failure_reason(present, ()) == "candidate release directory present"


@pytest.mark.parametrize(
    ("raised", "expected"),
    [
        (lambda: panel_provisioner_writer_error(), "panel_writer_unsettled"),
        (lambda: TimeoutError("SECRET host 10.0.0.9"), "TimeoutError"),
        (lambda: panel_ops.PanelOpError("shell_closed: SECRET detail"), "PanelOpError"),
        # Identifier-shaped messages must not pass through as a code.
        (lambda: panel_provisioner_writer_error("SecretValue01"), "PanelWriterError"),
        (lambda: panel_ops.PanelOpError("PrivateLabel.local: guard failed"), "PanelOpError"),
        (lambda: OSError("SecretValue01"), "OSError"),
    ],
)
async def test_snapshot_probe_keeps_a_secret_free_transport_error_name(
    raised: Callable[[], Exception], expected: str
) -> None:
    """#214: a transport or guard failure must stay distinguishable from an exit."""

    class RaisingShell:
        async def run(self, command: str) -> RunResult:
            raise raised()

    with pytest.raises(panel_ops.PanelOpError) as caught:
        await panel_ops.snapshot_panel(cast(PanelShell, RaisingShell()))
    assert str(caught.value) == "snapshot_probe_failed"
    assert caught.value.exit_status is None
    assert caught.value.transport_error == expected


def panel_provisioner_writer_error(code: str = "panel_writer_unsettled") -> Exception:
    from custom_components.brilliant_mqtt.mutation_fence import PanelWriterError

    return PanelWriterError(code)


def test_unactivated_snapshot_probe_reason_names_the_failing_branch() -> None:
    """#214: a bare ``snapshot_probe_failed`` hid which probe branch refused."""
    from custom_components.brilliant_mqtt.panel_provisioner import _probe_failure_reason

    password = "SECRET-root-password"
    timing = panel_ops.PanelOpError(
        "snapshot_probe_failed", exit_status=panel_ops.SNAPSHOT_TIMING_EXIT
    )
    assert _probe_failure_reason(timing, (password,)) == (
        f"panel proof failed: snapshot_probe_failed: exit {panel_ops.SNAPSHOT_TIMING_EXIT}"
    )

    traceback = panel_ops.PanelOpError(
        "snapshot_probe_failed", exit_status=1, stderr=f"OSError: {password}"
    )
    reason = _probe_failure_reason(traceback, (password,))
    assert reason.startswith("panel proof failed: snapshot_probe_failed: exit 1: OSError")
    assert password not in reason

    transport = panel_ops.PanelOpError("snapshot_probe_failed")
    assert _probe_failure_reason(transport, ()) == (
        "panel proof failed: snapshot_probe_failed: no exit status"
    )

    guard = panel_ops.PanelOpError("snapshot_probe_failed")
    guard.transport_error = "panel_writer_unsettled"
    assert _probe_failure_reason(guard, ()) == (
        "panel proof failed: snapshot_probe_failed: no exit status (panel_writer_unsettled)"
    )

    unsettled = panel_ops.SnapshotProbeUnsettled(
        panel_ops.UnsettledService(COMPONENT_BRIDGE, "activating", "start")
    )
    assert _probe_failure_reason(unsettled, ()) == (
        f"panel proof failed: snapshot_probe_failed: {COMPONENT_BRIDGE} activating/start"
    )


async def test_discard_logs_panel_command_failure_without_secrets(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from unittest.mock import AsyncMock

    from tests.test_provisioning_journal import _install_real_store

    _install_real_store(hass, monkeypatch, tmp_path)
    caplog.set_level("WARNING")
    journal = ProvisioningJournal(hass)
    record = _record(ProvisioningPhase.STAGED)
    await journal.async_create(record)
    await journal.async_complete_cleanup(record.transaction_id)
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None
    password = record.panel_request.root_password

    class _Ops:
        async def snapshot_panel(self, _shell: PanelShell) -> panel_ops.PanelSnapshot:
            return panel_snapshot_from_stored(record.prior_snapshot)

        async def prove_unactivated_capture(self, *_args: object, **_kwargs: object) -> None:
            raise panel_ops.PanelOpError(
                "baseline_read_failed",
                exit_status=1,
                stderr=(
                    "AttributeError: 'PosixPath' object has no attribute 'lexists' " + password
                ),
            )

        async def finalize_baseline(self, *_args: object, **_kwargs: object) -> None:
            return None

    class _Reporter:
        async def async_report_rollback_failure(self, *_args: object, **_kwargs: object) -> None:
            return None

        async def async_clear_rollback_failure(self, _transaction_id: UUID) -> None:
            return None

    provisioner = PanelProvisioner(
        operation_lock=asyncio.Lock(),
        journal=journal,
        identity_fetcher=AsyncMock(return_value=HostIdentity(_PUBLIC_KEY, _FINGERPRINT)),
        shell_factory=lambda *_args: FakeShell(pinned=_PUBLIC_KEY),
        inspector=AsyncMock(),
        duplicate_fingerprint=AsyncMock(return_value=False),
        operations=cast(Any, _Ops()),
        snapshot_to_stored=stored_snapshot_from_panel,
        snapshot_from_stored=panel_snapshot_from_stored,
        staged_release_factory=staged_release_from_journal,
        release_provider=AsyncMock(),
        preflight_launcher_factory=lambda *_args: _unused_preflight,
        broker_validator=AsyncMock(),
        health_observer_factory=lambda _slug: AsyncMock(),
        transaction_lookup=AsyncMock(),
        repair_reporter=_Reporter(),
        retained_owner_exists=AsyncMock(return_value=False),
    )

    with pytest.raises(PanelProvisioningError) as raised:
        await provisioner.async_discard_unactivated_ownerless_baseline(
            retained,
            record.panel_request.host,
            password,
            HostIdentity(_PUBLIC_KEY, _FINGERPRINT),
        )

    assert raised.value.code == "unactivated_baseline_not_proven"
    assert raised.value.storage_reason is not None
    assert raised.value.storage_reason.startswith("panel command failed: exit 1:")
    assert "lexists" in raised.value.storage_reason
    assert password not in raised.value.storage_reason
    assert password not in caplog.text
    assert "panel command failed: exit 1" in caplog.text
    still = await journal.async_retained(record.transaction_id)
    assert still is not None and still.state == "armed"


async def test_discard_resumes_after_the_marker_without_reproof(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from unittest.mock import AsyncMock

    from tests.test_provisioning_journal import _install_real_store

    _install_real_store(hass, monkeypatch, tmp_path)
    journal = ProvisioningJournal(hass)
    record = _record(ProvisioningPhase.STAGED)
    await journal.async_create(record)
    await journal.async_complete_cleanup(record.transaction_id)
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None
    marked = await journal.async_begin_ownerless_unactivated_discard(retained)
    events: list[str] = []

    class _Ops:
        async def snapshot_panel(self, _shell: PanelShell) -> panel_ops.PanelSnapshot:
            events.append("snapshot")
            return panel_snapshot_from_stored(record.prior_snapshot)

        async def prove_unactivated_capture(self, *_args: object, **_kwargs: object) -> None:
            events.append("prove")

        async def finalize_baseline(self, *_args: object, **_kwargs: object) -> None:
            events.append("finalize")

    class _Reporter:
        async def async_report_rollback_failure(self, *_args: object, **_kwargs: object) -> None:
            return None

        async def async_clear_rollback_failure(self, _transaction_id: UUID) -> None:
            return None

    provisioner = PanelProvisioner(
        operation_lock=asyncio.Lock(),
        journal=journal,
        identity_fetcher=AsyncMock(return_value=HostIdentity(_PUBLIC_KEY, _FINGERPRINT)),
        shell_factory=lambda *_args: FakeShell(pinned=_PUBLIC_KEY),
        inspector=AsyncMock(),
        duplicate_fingerprint=AsyncMock(return_value=False),
        operations=cast(Any, _Ops()),
        snapshot_to_stored=stored_snapshot_from_panel,
        snapshot_from_stored=panel_snapshot_from_stored,
        staged_release_factory=staged_release_from_journal,
        release_provider=AsyncMock(),
        preflight_launcher_factory=lambda *_args: _unused_preflight,
        broker_validator=AsyncMock(),
        health_observer_factory=lambda _slug: AsyncMock(),
        transaction_lookup=AsyncMock(),
        repair_reporter=_Reporter(),
        retained_owner_exists=AsyncMock(return_value=False),
    )

    await provisioner.async_discard_unactivated_ownerless_baseline(
        marked,
        "office.iot.example",
        "SECRET-root-password",
        HostIdentity(_PUBLIC_KEY, _FINGERPRINT),
    )

    assert events == ["finalize"]
    assert await journal.async_retained_records() == ()
