"""Direct admin capture reconciliation using HA registries and no live service."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
import voluptuous as vol
from homeassistant.auth.models import User
from homeassistant.core import Context, HomeAssistant, ServiceResponse
from homeassistant.exceptions import HomeAssistantError, Unauthorized
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import issue_registry as ir
from homeassistant.setup import async_setup_component
from pytest_homeassistant_custom_component.typing import MqttMockHAClient

from custom_components.brilliant_mqtt import capture_proof, panel_ops
from custom_components.brilliant_mqtt import capture_reconciliation as action
from custom_components.brilliant_mqtt import manager as manager_module
from custom_components.brilliant_mqtt.const import DOMAIN
from custom_components.brilliant_mqtt.manager import PanelManager
from custom_components.brilliant_mqtt.provisioning_journal import (
    JOURNAL_STORAGE_KEY,
    ProvisioningJournal,
)
from custom_components.brilliant_mqtt.release_identity import ReleaseIdentity
from custom_components.brilliant_mqtt.shell import AsyncsshShell, HostIdentity, RunResult
from tests.test_canary_rollback import durable_store as durable_store
from tests.test_fleet_manager import (
    _OFFICE_FINGERPRINT,
    _OFFICE_PUBLIC_KEY,
    _OTHER_FINGERPRINT,
    _OTHER_PUBLIC_KEY,
)
from tests.test_provisioning_journal import _baselined_record
from tests.test_services import _setup_fleet_entry

pytestmark = pytest.mark.allow_lingering_timers
_PIN = HostIdentity(_OFFICE_PUBLIC_KEY, _OFFICE_FINGERPRINT)
_TAG_DIGESTS = {
    "bridge": "11838c57d4eae8a7a6a72e4e47d1673e4d40230d2975cb7cc76a1f5b3a9fb940",
    "wifi_watchdog": "7146c9c81da9c75159be4b1d65edf65c493a2a0a0e5bb919631c04bd86b45e3a",
    "bus_watchdog": "11675050dbfe4beb2835f0a7d93e7557da40cdd245b7391d160636a662f9c73a",
}


class _Transport(AsyncsshShell):
    def __init__(self, manager: PanelManager) -> None:
        super().__init__("office.example.com", "synthetic", _OFFICE_PUBLIC_KEY)
        self.manager = manager
        self.opened = False
        self.moved = False
        self.steps: list[str] = []
        self.fault = ""
        self.sent = asyncio.Event()

    async def connect(self) -> None:
        self.opened = True

    async def close(self) -> None:
        self.opened = False

    async def run(self, command: str) -> RunResult:
        assert self.manager._ssh_lock.locked() and self.manager._repairing and self.opened
        assert "BRILLIANT_CAPTURE_PROOF" in command and "office-secret" not in command
        if "mode = 'preflight'" in command:
            self.steps.append("preflight")
            if self.fault == "revoke":
                self.manager._shutting_down = True
            if self.fault == "offline":
                self.manager.availability = "offline"
            if self.fault == "bad_proof":
                return RunResult(1, "sensitive output", "untrusted detail")
            return RunResult(0, "capture_inventory_conflict\n" if self.moved else "eligible\n", "")
        if "mode = 'isolate'" in command:
            self.steps.append("isolate")
            assert not self.moved
            self.moved = True
            self.sent.set()
            if self.fault == "lost":
                raise OSError("untrusted detail")
            if self.fault == "hang":
                await asyncio.Event().wait()
            return RunResult(0, "isolated\n", "")
        assert "mode = 'verify_only'" in command
        self.steps.append("verify_only")
        if self.fault == "misleading":
            return RunResult(0, "capture_move_refused\n", "")
        if self.fault == "conflict" or not self.moved:
            return RunResult(0, "capture_inventory_conflict\n", "")
        return RunResult(0, "verified\n", "")


class _Case:
    def __init__(self, hass: HomeAssistant, manager: PanelManager, admin: User) -> None:
        self.hass = hass
        self.manager = manager
        self.shell = _Transport(manager)
        self.context = Context(user_id=admin.id)
        self.journal = ProvisioningJournal(hass)
        self.pin = AsyncMock(return_value=_PIN)
        self.request: dict[str, Any] = {
            "update_entity": er.async_get(hass).async_get_entity_id(
                "update", DOMAIN, "SHA256:office_agent_update"
            ),
            "capture_id": "1" * 32,
            "fingerprint": _OFFICE_FINGERPRINT,
            "deployment_id": "2" * 32,
            "historical_deployment_id": "5" * 32,
            "manifest_sha256": "3" * 64,
            "archive_sha256": "4" * 64,
            "historical_bridge_sha256": capture_proof.HISTORICAL,
            "current_bridge_sha256": capture_proof.CURRENT,
        }
        manager.availability = "online"
        manager.meta = {"agent_version": "0.17.1", "deployment_id": self.request["deployment_id"]}

    async def call(self, mode: str = "preflight", **extra: Any) -> ServiceResponse:
        return await self.hass.services.async_call(
            DOMAIN,
            "reconcile_capture",
            {**self.request, "mode": mode, **extra},
            context=self.context,
            blocking=True,
            return_response=True,
        )

    async def isolate(self) -> ServiceResponse:
        return await self.call("isolate", confirm_unused_backup=True)

    def intent(self, **changes: object) -> Path:
        owner = self.manager.management_id
        checkpoint = {
            "request": "8" * 32,
            "audit": "9" * 32,
            "owner": owner,
            "panel": "office",
            "components": list(self.manager._identity_components()),
            "stage": "connect",
            "deadline": time.time() - 400,
            "attempt": 1,
            "max_attempts": 5,
            "candidate": {
                name: ReleaseIdentity("0.17.2", 14, digest, None, "candidate").as_dict()
                for name, digest in _TAG_DIGESTS.items()
            },
            **changes,
        }
        path = Path(self.hass.config.path(".storage")) / (
            "brilliant_mqtt.update." + hashlib.sha256(owner.encode()).hexdigest()
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(checkpoint))
        path.chmod(0o600)
        self.request["intent_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        return path


@pytest.fixture
async def case(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    hass_admin_user: User,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[_Case]:
    entry = await _setup_fleet_entry(hass)
    await asyncio.to_thread(Path(hass.config.path(".storage")).mkdir, parents=True, exist_ok=True)
    entry.runtime_data.broker_available = True
    trial = _Case(hass, entry.runtime_data.panels["panel-office"], hass_admin_user)
    monkeypatch.setattr(action, "async_verify_host_identity", trial.pin)
    monkeypatch.setattr(trial.manager, "_shell", lambda: trial.shell)
    try:
        yield trial
    finally:
        assert not trial.shell.opened
        assert not trial.manager._ssh_lock.locked() and not trial.manager._repairing
        assert await hass.config_entries.async_unload(entry.entry_id)


async def test_registration_alone_makes_no_contact(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    contact = AsyncMock()
    monkeypatch.setattr(action, "async_verify_host_identity", contact)
    monkeypatch.setattr(AsyncsshShell, "connect", contact)
    monkeypatch.setattr(PanelManager, "async_update_agent", contact)
    assert await async_setup_component(hass, DOMAIN, {})
    assert hass.services.has_service(DOMAIN, "reconcile_capture")
    contact.assert_not_awaited()


async def test_direct_admin_only_one_entity_and_exact_consent(
    case: _Case, hass_read_only_user: User
) -> None:
    admin = case.context
    for context in (
        Context(),
        Context(user_id=hass_read_only_user.id),
        Context(user_id=admin.user_id, parent_id=Context().id),
    ):
        case.context = context
        with pytest.raises(Unauthorized):
            await case.isolate()
    case.context = admin
    with pytest.raises(HomeAssistantError, match="capture_evidence_required"):
        await case.call("isolate")
    with pytest.raises(HomeAssistantError, match="capture_evidence_required"):
        await case.call(historical_deployment_id=case.request["deployment_id"])
    for field in ("manifest_sha256", "archive_sha256", "update_entity", "capture_id"):
        value = case.request.pop(field)
        with pytest.raises(vol.Invalid):
            await case.isolate()
        case.request[field] = value
    invalid: list[dict[str, Any]] = [
        {"confirm_unused_backup": 1},
        {"device_id": "other"},
        {"capture_id": "../somewhere"},
        {"update_entity": [case.request["update_entity"]]},
        {"fingerprint": "wrong"},
    ]
    for extra in invalid:
        with pytest.raises(vol.Invalid):
            await case.call("isolate", **extra)
    for field in ("historical_bridge_sha256", "current_bridge_sha256"):
        with pytest.raises(HomeAssistantError, match="capture_evidence_required"):
            await case.call(**{field: "a" * 64})
    case.pin.assert_not_awaited()


async def test_only_matching_current_physical_owner_can_proceed(case: _Case) -> None:
    async with case.manager._ssh_lock:
        with pytest.raises(HomeAssistantError, match="capture_busy"):
            await case.isolate()
    case.manager._repairing = True
    with pytest.raises(HomeAssistantError, match="capture_busy"):
        await case.isolate()
    case.manager._repairing = False
    with pytest.raises(HomeAssistantError):
        await case.call(fingerprint=_OTHER_FINGERPRINT)
    with pytest.raises(HomeAssistantError):
        await case.call(deployment_id="0" * 32)
    case.pin.assert_not_awaited()
    case.pin.return_value = HostIdentity(_OTHER_PUBLIC_KEY, _OTHER_FINGERPRINT)
    with pytest.raises(HomeAssistantError, match="capture_owner_changed"):
        await case.isolate()
    assert not case.shell.steps


async def test_expired_exact_request_does_not_need_current_ha_payload(case: _Case) -> None:
    for stage in ("connect", "admission"):
        path = await asyncio.to_thread(case.intent, stage=stage)
        before = await asyncio.to_thread(path.read_bytes)
        assert await case.call() == {"status": "eligible", "capture_id": "1" * 32}
        assert await asyncio.to_thread(path.read_bytes) == before
    assert case.shell.steps == ["preflight", "preflight"]
    assert await case.isolate() == {"status": "isolated", "capture_id": "1" * 32}
    assert case.shell.steps[-3:] == ["preflight", "isolate", "verify_only"]
    with pytest.raises(HomeAssistantError, match="capture_inventory_conflict"):
        await case.isolate()
    assert case.shell.steps.count("isolate") == 1


async def test_refused_0180_admission_survives_ha_upgrade(case: _Case) -> None:
    digests = {
        **_TAG_DIGESTS,
        "bridge": "2ff2bd22249b15def0012ed9982c6cb6b338c3bf2001feb82883acdccb897963",
        "bus_watchdog": "31cad07d8207c9daa7d43412ade6d42da06c4c4224233c34a05aea0a3e67e044",
    }
    candidate = {
        name: ReleaseIdentity("0.18.0", 15, digest, None, "candidate").as_dict()
        for name, digest in digests.items()
    }
    for name in candidate:
        mixed = {**candidate, name: {**candidate[name], "digest": "f" * 64}}
        await asyncio.to_thread(case.intent, stage="admission", candidate=mixed)
        with pytest.raises(HomeAssistantError, match="capture_intent_conflict"):
            await case.call()
    case.pin.assert_not_awaited()
    path = await asyncio.to_thread(case.intent, stage="admission", candidate=candidate)
    before = await asyncio.to_thread(path.read_bytes)
    assert await case.isolate() == {"status": "isolated", "capture_id": "1" * 32}
    assert await asyncio.to_thread(path.read_bytes) == before


async def test_refused_update_on_this_build_does_not_wedge_reconciliation(
    case: _Case,
) -> None:
    """A refused update rewrites the intent with the bundled candidate, not the tag's."""
    bundled = await panel_ops.candidate_identities(str(manager_module._payload_dir()))
    candidate = {name: identity.as_dict() for name, identity in bundled.items()}
    for stage in ("connect", "admission"):
        await asyncio.to_thread(case.intent, stage=stage, candidate=candidate)
        assert await case.call() == {"status": "eligible", "capture_id": "1" * 32}
    for name in candidate:
        drifted = {**candidate, name: {**candidate[name], "digest": "f" * 64}}
        await asyncio.to_thread(case.intent, stage="admission", candidate=drifted)
        with pytest.raises(HomeAssistantError, match="capture_intent_conflict"):
            await case.call()
    unexpired = time.time() + 300
    await asyncio.to_thread(case.intent, candidate=candidate, deadline=unexpired)
    with pytest.raises(HomeAssistantError, match="capture_intent_conflict"):
        await case.call()


async def test_pending_or_mismatched_update_intents_refuse_without_contact(case: _Case) -> None:
    drift = {**_TAG_DIGESTS, "bridge": "f" * 64}
    changes: list[dict[str, object]] = [
        {"stage": stage} for stage in ("baseline", "publishing", "transfer", "noop", "complete")
    ]
    changes.extend(
        [
            {"attempt": 6},
            {"deadline": time.time() + 300},
            {"owner": "other"},
            {"panel": "kitchen"},
            {"transaction": None},
            {"candidate": {}},
            {
                "candidate": {
                    name: ReleaseIdentity("0.17.2", 14, digest, None, "candidate").as_dict()
                    for name, digest in drift.items()
                }
            },
        ]
    )
    for change in changes:
        await asyncio.to_thread(case.intent, **change)
        with pytest.raises(HomeAssistantError, match="capture_intent_conflict"):
            await case.isolate()
    await asyncio.to_thread(case.intent)
    case.request["intent_sha256"] = "0" * 64
    with pytest.raises(HomeAssistantError, match="capture_intent_conflict"):
        await case.isolate()
    case.pin.assert_not_awaited()


@pytest.mark.parametrize("suffix", ["", ".retained", ".retained.corrupt.example"])
async def test_invalid_storage_never_treated_as_absent(case: _Case, suffix: str) -> None:
    path = Path(case.hass.config.path(".storage", JOURNAL_STORAGE_KEY + suffix))
    await asyncio.to_thread(path.write_bytes, b"{not-json")
    await asyncio.to_thread(path.chmod, 0o600)
    with pytest.raises(HomeAssistantError, match="capture_recovery_pending"):
        await case.isolate()
    assert await asyncio.to_thread(path.read_bytes) == b"{not-json"
    case.pin.assert_not_awaited()


@pytest.mark.parametrize(
    ("issue", "blocks"),
    [
        ("provisioning_rollback_" + "a" * 32, False),
        ("provisioning_rollback_malformed", True),
        ("canary_new_address_" + "a" * 32, True),
        ("fleet_storage_error", True),
        ("storage_corruption_" + JOURNAL_STORAGE_KEY, True),
    ],
)
async def test_repair_history_after_restart(
    case: _Case, monkeypatch: pytest.MonkeyPatch, issue: str, blocks: bool
) -> None:
    registry = ir.async_get(case.hass)
    ir.async_create_issue(
        case.hass,
        DOMAIN,
        issue,
        is_fixable=False,
        severity=ir.IssueSeverity.ERROR,
        translation_key="needs_attention",
    )
    entry = registry.issues[DOMAIN, issue]
    registry.async_ignore(DOMAIN, issue, True)
    with pytest.raises(HomeAssistantError, match="capture_recovery_pending"):
        await case.isolate()
    case.pin.assert_not_awaited()

    # Exercise HA's actual reload of nonpersistent repair metadata.
    history = {"issues": [entry.to_json()]}
    monkeypatch.setattr(registry._store, "async_load", AsyncMock(return_value=history))
    await registry._async_load()
    previous = registry.issues[DOMAIN, issue]
    assert not previous.active and not previous.is_persistent
    if blocks:
        with pytest.raises(HomeAssistantError, match="capture_recovery_pending"):
            await case.call()
        case.pin.assert_not_awaited()
    else:
        assert await case.call() == {"status": "eligible", "capture_id": "1" * 32}
    assert registry.issues[DOMAIN, issue] is previous


async def test_intent_changed_after_preflight(case: _Case, monkeypatch: pytest.MonkeyPatch) -> None:
    path = await asyncio.to_thread(case.intent)
    run = case.shell.run

    async def change(command: str) -> RunResult:
        result = await run(command)
        await asyncio.to_thread(path.write_bytes, b"{}")
        return result

    monkeypatch.setattr(case.shell, "run", change)
    with pytest.raises(HomeAssistantError, match="capture_intent_conflict"):
        await case.isolate()
    assert case.shell.steps == ["preflight"]


@pytest.mark.parametrize(
    "fault", ["offline", "revoke", "bad_proof", "lost", "conflict", "hang", "misleading"]
)
async def test_revocation_or_uncertain_result_never_replays(case: _Case, fault: str) -> None:
    case.shell.fault = fault
    if fault == "hang":
        async with asyncio.timeout(10):
            task = asyncio.create_task(case.isolate())
            await case.shell.sent.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    else:
        with pytest.raises(HomeAssistantError) as failure:
            await case.isolate()
        assert "untrusted detail" not in str(failure.value)
        assert "sensitive output" not in str(failure.value)
        if fault in {"lost", "conflict", "misleading"}:
            assert str(failure.value) == "capture_move_uncertain"
    if fault in {"offline", "revoke", "bad_proof"}:
        assert case.shell.steps == ["preflight"]
    else:
        case.shell.fault = ""
        assert await case.call("verify_only") == {"status": "verified", "capture_id": "1" * 32}
        assert case.shell.steps.count("isolate") == 1


@pytest.mark.parametrize("kind", ["active", "same", "other", "id", "digest", "armed", "deployment"])
async def test_journal_and_retained_provenance(case: _Case, kind: str) -> None:
    record = _baselined_record()
    if kind != "same":
        record = replace(
            record,
            panel_request=replace(
                record.panel_request,
                host="kitchen.example.com",
                slug="kitchen",
                public_key=_OTHER_PUBLIC_KEY,
                fingerprint=_OTHER_FINGERPRINT,
            ),
        )
    if kind == "active":
        await case.journal.async_create(record)
    else:
        await case.journal.async_arm(record)
        if kind != "armed":
            await case.journal.async_retained_state(record.transaction_id, "soak")
    before = await case.journal.async_retained_records()
    if kind == "id":
        case.request["capture_id"] = "c" * 32
    if kind == "digest":
        case.request["manifest_sha256"] = "d" * 64
    if kind == "deployment":
        case.request["historical_deployment_id"] = record.transaction_id.hex
    if kind == "other":
        assert await case.isolate() == {"status": "isolated", "capture_id": "1" * 32}
    else:
        with pytest.raises(HomeAssistantError, match="capture_recovery_pending"):
            await case.isolate()
        case.pin.assert_not_awaited()
    assert await case.journal.async_retained_records() == before
    assert await case.journal.async_load() == (record if kind == "active" else None)
