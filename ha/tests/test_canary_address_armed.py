"""Changed-address rollback of an `armed` update baseline with no active journal (#353)."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import issue_registry as ir

from custom_components.brilliant_mqtt import fleet_manager
from custom_components.brilliant_mqtt.canary_actions import address_issue_id
from custom_components.brilliant_mqtt.const import (
    CONF_IDENTITY_FINGERPRINT,
    CONF_SSH_HOST_KEY,
    DOMAIN,
)
from custom_components.brilliant_mqtt.entry_data import FleetPanelStore
from custom_components.brilliant_mqtt.fleet_manager import FleetManager
from custom_components.brilliant_mqtt.manager import PanelManager
from custom_components.brilliant_mqtt.panel_provisioner import _allows_address_action
from custom_components.brilliant_mqtt.provisioning_journal import (
    ProvisioningJournal,
    ProvisioningJournalError,
    ProvisioningOperation,
    ProvisioningPhase,
    RetainedRollback,
)
from custom_components.brilliant_mqtt.repairs import async_create_fix_flow
from custom_components.brilliant_mqtt.shell import HostIdentity
from tests.test_canary_address_action import _setup
from tests.test_fleet_manager import _OTHER_FINGERPRINT, _OTHER_PUBLIC_KEY
from tests.test_panel_provisioner import _Harness, _record, _release_link_snapshot
from tests.test_provisioning_journal import _install_real_store


@pytest.fixture(autouse=True)
def durable_store(hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _install_real_store(hass, monkeypatch, tmp_path)


async def _armed_update(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, *, absent: bool = False
) -> tuple[PanelManager, ProvisioningJournal, _Harness, list[tuple[str, str]], RetainedRollback]:
    """An armed UPDATE replacement whose journal is gone and whose owner moved."""
    manager, _provisioner, journal, harness, contacts = await _setup(hass, monkeypatch)
    retained = (await journal.async_retained_records())[0]
    snapshot = (
        _record(ProvisioningPhase.STAGED).prior_snapshot
        if absent
        else retained.record.prior_snapshot
    )
    row = replace(
        retained,
        record=replace(
            retained.record, operation=ProvisioningOperation.UPDATE, prior_snapshot=snapshot
        ),
        state="armed",
    )
    await journal._async_retained_save({str(row.record.transaction_id): row})
    assert await journal.async_load() is None
    return manager, journal, harness, contacts, row


@pytest.mark.parametrize("route", ["service", "repair"])
@pytest.mark.parametrize("layout", ["release", "absent"])
async def test_armed_update_on_moved_address_is_restored_then_explicitly_finalized(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, route: str, layout: str
) -> None:
    manager, journal, harness, contacts, row = await _armed_update(
        hass, monkeypatch, absent=layout == "absent"
    )
    transaction = row.record.transaction_id
    if route == "service":
        await manager.async_canary_operation("rollback", str(transaction))
    else:
        store = cast(FleetPanelStore, manager.store)
        await FleetManager(hass, store.entry)._async_prepare_provisioning()
        issue = ir.async_get(hass).async_get_issue(DOMAIN, address_issue_id(row))
        assert issue is not None and issue.is_fixable
        assert contacts == []
        flow = await async_create_fix_flow(hass, issue.issue_id, issue.data)
        flow.hass = hass
        result = await flow.async_step_init({"action": "rollback"})
        assert result["type"] == "abort" and result["reason"] == "rollback_complete"
    assert contacts == [("new.example", "office-secret")]
    assert ("identity", "new.example") in harness.events
    assert ("finalize_baseline",) not in harness.events
    restored = await journal.async_retained(transaction)
    assert restored is not None and restored.state == "restored"
    assert restored.record == row.record
    assert restored.finalization_origin is None
    assert (restored.recovery_deployment_id is None) is (layout == "absent")
    assert await journal.async_load() is None

    # Finalization is never implied by the restore: it needs its own explicit action.
    await manager.async_canary_operation("finalize", str(transaction))
    assert contacts == [("new.example", "office-secret")] * 2
    assert ("finalize_baseline",) in harness.events
    assert await journal.async_retained(transaction) is None
    assert await journal.async_load() is None


async def test_interrupted_armed_restore_resumes_from_its_manual_marker(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager, journal, harness, contacts, row = await _armed_update(hass, monkeypatch)
    transaction = row.record.transaction_id
    with monkeypatch.context() as patch:
        patch.setattr(
            ProvisioningJournal,
            "_async_retained_state",
            AsyncMock(side_effect=asyncio.CancelledError),
        )
        with pytest.raises(asyncio.CancelledError):
            await manager.async_canary_operation("rollback", str(transaction))
    # Cut between the manual-only journal and the retained restore intent.
    active = await journal.async_load()
    assert active is not None
    assert active == row.manual_restore_record(active.panel_request.root_password)
    assert await journal.async_retained(transaction) == row
    harness.events.clear()
    contacts.clear()
    await manager.async_canary_operation("rollback", str(transaction))
    assert contacts == [("new.example", "office-secret")]
    assert "rollback" in [event[0] for event in harness.events]
    assert await journal.async_load() is None
    restored = await journal.async_retained(transaction)
    assert restored is not None and restored.state == "restored"


@pytest.mark.parametrize("problem", ["identity", "pin", "fingerprint"])
async def test_armed_update_with_mismatched_identity_or_pin_refuses_before_login(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, problem: str
) -> None:
    manager, journal, harness, contacts, row = await _armed_update(hass, monkeypatch)
    store = cast(FleetPanelStore, manager.store)
    if problem == "identity":
        monkeypatch.setattr(
            fleet_manager._get_recovery_provisioner(hass),
            "_identity_fetcher",
            AsyncMock(return_value=HostIdentity(_OTHER_PUBLIC_KEY, _OTHER_FINGERPRINT)),
        )
        code = "panel_identity_mismatch"
    else:
        key = CONF_SSH_HOST_KEY if problem == "pin" else CONF_IDENTITY_FINGERPRINT
        value = _OTHER_PUBLIC_KEY if problem == "pin" else _OTHER_FINGERPRINT
        hass.config_entries.async_update_subentry(
            store.entry, store.subentry, data={**store.data, key: value}
        )
        code = "canary_owner_changed"
    with pytest.raises(HomeAssistantError, match=code):
        await manager.async_canary_operation("rollback", str(row.record.transaction_id))
    assert contacts == []
    assert ("shell_connect",) not in harness.events
    if problem != "identity":
        assert not [event for event in harness.events if event[0] == "identity"]
    assert await journal.async_retained(row.record.transaction_id) == row
    assert await journal.async_load() is None


@pytest.mark.parametrize(
    "problem", ["own_journal", "other_journal", "evidence", "install", "upgrade", "phase"]
)
async def test_armed_record_outside_the_narrow_shape_is_refused(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, problem: str
) -> None:
    manager, journal, harness, contacts, row = await _armed_update(hass, monkeypatch)
    transaction = row.record.transaction_id
    active = None
    if problem == "own_journal":
        # The interrupted update itself, not a manual-only restore marker.
        active = row.record
        await journal._async_save(active)
    elif problem == "other_journal":
        active = replace(
            _record(ProvisioningPhase.STAGED),
            transaction_id=UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
        )
        await journal._async_save(active)
    else:
        if problem == "evidence":
            row = replace(row, recovery_deployment_id="b" * 32)
        elif problem in {"install", "upgrade"}:
            operation = (
                ProvisioningOperation.INSTALL
                if problem == "install"
                else ProvisioningOperation.UPGRADE
            )
            row = replace(row, record=replace(row.record, operation=operation))
        else:
            row = replace(row, record=replace(row.record, phase=ProvisioningPhase.VERIFYING))
        await journal._async_retained_save({str(transaction): row})
    with pytest.raises(
        HomeAssistantError,
        match="canary_action_unavailable|canary_record_changed|journal_transaction",
    ):
        await manager.async_canary_operation("rollback", str(transaction))
    assert contacts == []
    assert ("shell_connect",) not in harness.events
    assert await journal.async_retained(transaction) == row
    assert await journal.async_load() == active


async def test_armed_record_cannot_carry_a_finalization_origin(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    _manager, _journal, _harness, _contacts, row = await _armed_update(hass, monkeypatch)
    for origin in ("manual_address", "ownerless_restored", "ownerless_unactivated"):
        with pytest.raises(ProvisioningJournalError):
            replace(row, finalization_origin=origin)
    # The address gate rejects the shape independently of the row invariant.
    shaped = object.__new__(RetainedRollback)
    for name in ("record", "state", "recovery_deployment_id"):
        object.__setattr__(shaped, name, getattr(row, name))
    object.__setattr__(shaped, "finalization_origin", "manual_address")
    assert not _allows_address_action(shaped, "rollback", resuming=False)
    assert not _allows_address_action(shaped, "rollback", resuming=True)


async def test_armed_update_is_never_finalized_at_a_changed_address(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager, journal, harness, contacts, row = await _armed_update(hass, monkeypatch)
    assert not _allows_address_action(row, "finalize", resuming=False)
    assert not _allows_address_action(row, "finalize", resuming=True)
    with pytest.raises(HomeAssistantError, match="canary_action_unavailable"):
        await manager.async_canary_operation("finalize", str(row.record.transaction_id))
    assert contacts == []
    assert ("finalize_baseline",) not in harness.events
    assert await journal.async_retained(row.record.transaction_id) == row


async def test_manual_restore_intent_admits_only_the_armed_update_shape(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    _manager, journal, _harness, _contacts, row = await _armed_update(hass, monkeypatch)
    transaction = row.record.transaction_id
    onboarding = replace(row, record=replace(row.record, operation=ProvisioningOperation.INSTALL))
    await journal._async_retained_save({str(transaction): onboarding})
    with pytest.raises(ProvisioningJournalError, match="invalid_journal_transition"):
        await journal.async_begin_restore(
            transaction, "fresh", expected=onboarding, authorize=lambda: None, manual_action=True
        )
    assert await journal.async_load() is None
    assert await journal.async_retained(transaction) == onboarding
    # The ordinary (non-manual) restore intent still never starts from `armed`.
    await journal._async_retained_save({str(transaction): row})
    with pytest.raises(ProvisioningJournalError, match="invalid_journal_transition"):
        await journal.async_begin_restore(transaction, "fresh", expected=row)
    assert await journal.async_load() is None
    assert await journal.async_retained(transaction) == row


@pytest.mark.parametrize(
    "operation",
    [ProvisioningOperation.INSTALL, ProvisioningOperation.UPGRADE, ProvisioningOperation.UPDATE],
)
@pytest.mark.parametrize(
    ("state", "evidence", "resuming", "allowed"),
    [
        ("soak", None, False, True),
        ("soak", None, True, True),
        ("soak", "c", False, False),
        ("restore_requested", None, False, False),
        ("restore_requested", None, True, True),
        ("restore_requested", "c", True, False),
        ("restored", "c", False, False),
        ("restored", "c", True, True),
        ("restored", None, True, False),
        ("rollback_failed", None, True, False),
        ("finalizing", None, True, False),
    ],
)
def test_existing_rollback_address_cases_are_unchanged(
    operation: ProvisioningOperation,
    state: str,
    evidence: str | None,
    resuming: bool,
    allowed: bool,
) -> None:
    record = replace(
        _record(ProvisioningPhase.STAGED),
        operation=operation,
        prior_snapshot=_release_link_snapshot(),
    )
    row = RetainedRollback(record, state, evidence and evidence * 32)
    assert _allows_address_action(row, "rollback", resuming=resuming) is allowed
