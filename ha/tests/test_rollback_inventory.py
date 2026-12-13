"""Protect a verified rollback before releasing the occupied update slot."""

from __future__ import annotations

import asyncio
import os
from dataclasses import replace
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import issue_registry as ir

from custom_components.brilliant_mqtt import panel_ops, panel_provisioner
from custom_components.brilliant_mqtt.canary_actions import address_issue_id
from custom_components.brilliant_mqtt.const import CONF_HOST, DOMAIN
from custom_components.brilliant_mqtt.entry_data import FleetPanelStore
from custom_components.brilliant_mqtt.provisioning_journal import ProvisioningJournal
from custom_components.brilliant_mqtt.release_identity import RollbackBaseline
from custom_components.brilliant_mqtt.shell import PanelShell
from tests.canary_rehearsal import RehearsalShell
from tests.test_canary_address_action import _setup
from tests.test_canary_address_action import durable_store as durable_store


@pytest.mark.parametrize("release", [True, False])
async def test_check_real_capture_then_reject_ambiguous_slot(tmp_path: Path, release: bool) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install(release=release)
    await panel_ops.check_rollback_slot(shell)
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    baseline = snapshot.baseline
    assert baseline is not None
    await panel_ops.check_rollback_slot(shell, baseline)
    with pytest.raises(panel_ops.PanelOpError, match="baseline_admission_occupied"):
        await panel_ops.check_rollback_slot(shell)
    parent = shell.panel / ".rollback"
    capture = parent / baseline.identifier
    marker = capture / "complete.json"
    archive = capture / "baseline.tar"
    original = marker.read_bytes(), archive.read_bytes()

    async def blocked() -> None:
        with pytest.raises(
            panel_ops.PanelOpError, match="baseline_(inventory_ambiguous|read_failed)"
        ):
            await panel_ops.check_rollback_slot(shell, baseline)

    for name in (uuid4().hex, ".other.tmp", ".other.finalizing", "backup", "not-hex"):
        extra = parent / name
        extra.mkdir()
        await blocked()
        with pytest.raises(panel_ops.PanelOpError, match="baseline_inventory_ambiguous"):
            await panel_ops.check_rollback_slot(shell)
        extra.rmdir()
    alias = parent / "canary-alias"
    alias.symlink_to(capture)
    await blocked()
    alias.unlink()
    for path in (marker, archive):
        saved = tmp_path / path.name
        path.rename(saved)
        await blocked()
        path.symlink_to(saved)
        await blocked()
        path.unlink()
        os.mkfifo(path, 0o600)
        await asyncio.wait_for(blocked(), 3)
        path.unlink()
        saved.rename(path)
        path.chmod(0o644)
        await blocked()
        path.chmod(0o600)
        saved.hardlink_to(path)
        await blocked()
        saved.unlink()
    for altered in (
        replace(baseline, digest="0" * 64),
        replace(baseline, identifier=uuid4().hex),
        replace(baseline, identities={}),
    ):
        with pytest.raises(panel_ops.PanelOpError):
            await panel_ops.check_rollback_slot(shell, altered)
    other = shell.panel / "releases" / "other"
    other.mkdir(parents=True)
    pin = other / ".rollback-retained"
    pin.write_text(baseline.identifier)
    pin.chmod(0o600)
    await blocked()
    pin.unlink()
    if release:
        expected_pin = code / ".rollback-retained"
        expected_pin.write_text(uuid4().hex)
        await blocked()
        expected_pin.unlink()
        await blocked()
        expected_pin.write_text(baseline.identifier)
        expected_pin.chmod(0o600)
    assert (marker.read_bytes(), archive.read_bytes()) == original
    await panel_ops.check_rollback_slot(shell, baseline)
    archive.write_bytes(b"tampered")
    await blocked()
    assert archive.read_bytes() == b"tampered"


@pytest.mark.parametrize("moved", [False, True])
async def test_extra_capture_preserves_rollback_and_no_restart_retirement(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, moved: bool
) -> None:
    manager, provisioner, journal, harness, _contacts = await _setup(hass, monkeypatch)
    row = (await journal.async_retained_records())[0]
    request = row.record.panel_request
    transaction = row.record.transaction_id
    store = cast(FleetPanelStore, manager.store)
    if not moved:
        store.update_data({**store.data, CONF_HOST: request.host})
    shell = RehearsalShell(tmp_path / "panel")
    shell._pinned = request.public_key
    shell.install()
    prior = await panel_ops.snapshot_panel(shell)
    older = await panel_ops.capture_baseline(shell, prior)
    current = await panel_ops.capture_baseline(shell, prior)
    row = replace(
        row,
        record=replace(
            row.record, prior_snapshot=panel_provisioner.stored_snapshot_from_panel(current)
        ),
    )
    await journal._async_retained_save({str(transaction): row})
    provisioner._shell_factory = lambda *_args: shell
    provisioner._credential_resolver = AsyncMock(return_value="synthetic")
    provisioner._operations = panel_ops
    with pytest.raises(HomeAssistantError, match="baseline_retirement_blocked"):
        await manager.async_canary_operation("finalize", str(transaction))
    assert await journal.async_retained(transaction) == row
    assert await journal.async_load() is None
    assert not shell.connected and not provisioner._lock.locked()
    assert not any("'finalize')" in command for command in shell.commands)
    assert not await provisioner.async_recover(expected_record=row.record)
    issue = address_issue_id(row) if moved else f"canary_inventory_{transaction.hex}"
    assert ir.async_get(hass).async_get_issue(DOMAIN, issue) is not None
    for snapshot in (older, current):
        await panel_ops.verify_baseline(shell, snapshot)
    assert ("finalize_baseline",) not in harness.events


@pytest.mark.parametrize("fault", ["cancel", "duplicate", "read"])
async def test_no_durable_intent_after_failed_retirement_proof(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    manager, provisioner, journal, harness, _contacts = await _setup(hass, monkeypatch)
    row = (await journal.async_retained_records())[0]
    store = cast(FleetPanelStore, manager.store)
    store.update_data({**store.data, CONF_HOST: row.record.panel_request.host})
    provisioner._credential_resolver = AsyncMock(return_value="synthetic")

    async def check(transport: PanelShell, expected: RollbackBaseline) -> None:
        assert provisioner._lock.locked()
        assert expected == row.record.prior_snapshot.baseline
        if fault == "cancel":
            raise asyncio.CancelledError
        if fault == "read":
            raise panel_ops.PanelOpError("baseline_read_failed", stderr="private")
        other = replace(row, record=replace(row.record, transaction_id=uuid4()))
        await journal._async_retained_save(
            {str(item.record.transaction_id): item for item in (row, other)}
        )

    monkeypatch.setattr(panel_provisioner, "check_rollback_slot", check)
    failure = asyncio.CancelledError if fault == "cancel" else HomeAssistantError
    with pytest.raises(failure) as caught:
        await manager.async_canary_operation("finalize", str(row.record.transaction_id))
    if fault != "cancel":
        assert "baseline_retirement_blocked" in str(caught.value)
        assert "private" not in str(caught.value)
    assert not provisioner._lock.locked() and not harness.shell.connected
    assert ("finalize_baseline",) not in harness.events
    restarted = ProvisioningJournal(hass)
    assert await restarted.async_retained(row.record.transaction_id) == row
    assert await restarted.async_load() is None
