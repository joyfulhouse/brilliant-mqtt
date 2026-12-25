"""#226: a removed panel must stay addable while its rollback baseline is in soak."""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.const import CONF_NAME
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.brilliant_mqtt import fleet_manager, panel_ops
from custom_components.brilliant_mqtt.canary_actions import async_run_canary
from custom_components.brilliant_mqtt.const import (
    CONF_HOST,
    CONF_MESH_PRIORITY,
    CONF_MQTT_HOST,
    CONF_PANEL,
    CONF_PROVISIONING_TRANSACTION_ID,
    CONF_ROOT_PASSWORD,
    CONF_SCENE_PANEL,
    FLEET_SCENE_OWNER_UNASSIGNED,
    SUBENTRY_TYPE_PANEL,
)
from custom_components.brilliant_mqtt.entry_data import FleetConfig, FleetPanelStore, PanelConfig
from custom_components.brilliant_mqtt.flow import gateway
from custom_components.brilliant_mqtt.provisioning_journal import (
    ProvisioningJournal,
    ProvisioningOperation,
    RetainedRollback,
)
from tests.canary_rehearsal import RehearsalShell
from tests.test_canary_rollback import _ConversionShell, _legacy_onboarding_provisioner
from tests.test_canary_rollback import durable_store as durable_store
from tests.test_config_flow import (
    _OTHER_FINGERPRINT,
    _OTHER_PUBLIC_KEY,
    _PANEL_INPUT,
    _facts,
    _fleet_entry,
    _identity,
    _subentry,
)
from tests.test_config_flow import (
    _close_leftover_subentry_flows as _close_leftover_subentry_flows,
)
from tests.test_config_flow import (
    _prove_config_entry_persistence as _prove_config_entry_persistence,
)
from tests.test_panel_provisioner import _Harness, _request


def _panel_files(shell: RehearsalShell) -> dict[str, bytes]:
    return {
        str(path.relative_to(shell.root)): path.read_bytes()
        for path in shell.root.rglob("*")
        if path.is_file() and shell.bin not in path.parents and path.suffix != ".pyc"
    }


async def _installed_soak(
    hass: HomeAssistant, tmp_path: Path
) -> tuple[MockConfigEntry, _ConversionShell, RetainedRollback]:
    """Install one real payload, commit it, and remove the panel in Home Assistant."""
    entry = _fleet_entry(hass)
    shell = _ConversionShell(tmp_path / "panel")
    shell.state.write_text(json.dumps({"brilliant-mqtt": [False, False]}))
    (shell.root / "etc").mkdir(exist_ok=True)
    harness = _Harness()
    provisioner = _legacy_onboarding_provisioner(hass, shell, harness)
    result = await provisioner.async_install(
        _request(), FleetConfig.from_entry(entry), harness.progress
    )
    await provisioner.async_mark_pending_config_commit(result.transaction_id)
    owner = _subentry()
    hass.config_entries.async_add_subentry(entry, owner)
    await provisioner.async_complete_config_commit(
        result.transaction_id, subentry_id=owner.subentry_id
    )
    assert hass.config_entries.async_remove_subentry(entry, owner.subentry_id)
    journal = ProvisioningJournal(hass)
    assert await journal.async_load() is None
    (retained,) = await journal.async_retained_records()
    assert retained.state == "soak"
    return entry, shell, retained


async def _start_readd(
    hass: HomeAssistant, entry: MockConfigEntry, *, host: str = _PANEL_INPUT[CONF_HOST]
) -> dict[str, Any]:
    form = await hass.config_entries.subentries.async_init(
        (entry.entry_id, SUBENTRY_TYPE_PANEL), context={"source": "user"}
    )
    result: Any = await hass.config_entries.subentries.async_configure(
        form["flow_id"], {**_PANEL_INPUT, CONF_HOST: host}
    )
    return dict(result)


@pytest.fixture(autouse=True)
def _reachable_panel(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gateway, "async_fetch_host_identity", AsyncMock(return_value=_identity()))
    monkeypatch.setattr(gateway, "_async_inspect_candidate", AsyncMock(return_value=_facts()))


@pytest.mark.parametrize("case", ["install", "update", "moved", "integration", "crash_loop"])
async def test_removed_panel_in_soak_can_be_added_again(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    entry, shell, retained = await _installed_soak(hass, tmp_path)
    journal = ProvisioningJournal(hass)
    if case == "update":
        # A later agent update leaves the same soak under another operation.
        retained = replace(
            retained, record=replace(retained.record, operation=ProvisioningOperation.UPDATE)
        )
        await journal._async_retained_save({str(retained.record.transaction_id): retained})
    if case == "integration":
        assert await hass.config_entries.async_remove(entry.entry_id)
        entry = _fleet_entry(hass)
    if case == "crash_loop":
        shell.crash_loop("brilliant-mqtt")
    host = "moved.iot.example" if case == "moved" else _PANEL_INPUT[CONF_HOST]
    before = _panel_files(shell)
    monkeypatch.setattr(gateway, "FleetAsyncsshShell", lambda *_args: shell)

    form = await _start_readd(hass, entry, host=host)
    assert form["step_id"] == "panel_reattach", form["errors"]
    assert str(retained.record.transaction_id) in repr(form["description_placeholders"])
    assert _PANEL_INPUT[CONF_ROOT_PASSWORD] not in repr(form)
    unchecked = await hass.config_entries.subentries.async_configure(
        form["flow_id"], {CONF_NAME: "Office", "confirm_reattach": False}
    )
    assert unchecked["errors"] == {"base": "confirmation_required"}
    created = await hass.config_entries.subentries.async_configure(
        form["flow_id"], {CONF_NAME: "Hallway", "confirm_reattach": True}
    )

    assert (created["type"], created["reason"]) == (FlowResultType.ABORT, "panel_reattached")
    (panel,) = entry.subentries.values()
    config = PanelConfig.from_subentry(panel)
    assert (config.name, config.host, config.panel) == ("Hallway", host, "office")
    assert config.root_password == _PANEL_INPUT[CONF_ROOT_PASSWORD]
    assert config.mesh_priority == _request().mesh_priority
    assert dict(config.components) == {
        "bridge": True,
        "wifi_watchdog": False,
        "bus_watchdog": True,
    }
    assert CONF_PROVISIONING_TRANSACTION_ID not in panel.data
    # Only the missing owner came back: panel files, baseline and journal are untouched.
    assert _panel_files(shell) == before
    assert await journal.async_retained_records() == (retained,)
    assert await journal.async_load() is None

    # The new owner has the ordinary, explicit canary actions again.
    monkeypatch.setattr(fleet_manager, "AsyncsshShell", lambda *_args: shell)
    monkeypatch.setattr(
        fleet_manager, "async_verify_host_identity", AsyncMock(return_value=_identity())
    )
    await async_run_canary(
        hass, FleetPanelStore(hass, entry, panel), "finalize", retained.record.transaction_id
    )
    assert await journal.async_retained_records() == ()
    assert not await panel_ops.baseline_retained(shell)


@pytest.mark.allow_lingering_timers
@pytest.mark.parametrize(
    ("case", "slow"),
    [
        ("new_fleet", False),
        ("new_fleet", True),
        ("only_panel", False),
        ("scene_owner", False),
        ("other_owner", False),
    ],
)
async def test_fleet_loads_and_rolls_back_a_panel_that_was_added_again(
    hass: HomeAssistant,
    mqtt_mock: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    slow: bool,
) -> None:
    """A fleet refuses to load without its scene owner, which may be the removed panel."""
    entry, shell, retained = await _installed_soak(hass, tmp_path)
    monkeypatch.setattr(gateway, "FleetAsyncsshShell", lambda *_args: shell)
    monkeypatch.setattr(fleet_manager, "AsyncsshShell", lambda *_args: shell)
    monkeypatch.setattr(
        fleet_manager, "async_verify_host_identity", AsyncMock(return_value=_identity())
    )
    entries = hass.config_entries
    if case == "new_fleet":
        assert await entries.async_remove(entry.entry_id)
        entry = _fleet_entry(hass)
    else:
        # Removing a panel leaves the fleet's scene owner as it was.
        owner = "panel-kitchen" if case == "other_owner" else "panel-office"
        entries.async_update_entry(entry, data={**entry.data, CONF_SCENE_PANEL: owner})
    if case in {"scene_owner", "other_owner"}:
        other = _subentry(
            slug="kitchen",
            fingerprint=_OTHER_FINGERPRINT,
            public_key=_OTHER_PUBLIC_KEY,
            priority=2,
            subentry_id="panel-kitchen",
        )
        entries.async_add_subentry(entry, other)
    loads = case in {"new_fleet", "other_owner"}
    assert await entries.async_setup(entry.entry_id) is loads
    if slow:
        load = ProvisioningJournal.async_load

        async def slow_load(self: ProvisioningJournal) -> Any:
            await asyncio.sleep(0.05)
            return await load(self)

        monkeypatch.setattr(ProvisioningJournal, "async_load", slow_load)

    form = await _start_readd(hass, entry)
    await entries.subentries.async_configure(
        form["flow_id"], {CONF_NAME: "Office", "confirm_reattach": True}
    )
    await hass.async_block_till_done()

    (panel_id,) = (p.subentry_id for p in entry.subentries.values() if p.title == "Office")
    owner = "panel-kitchen" if case == "other_owner" else panel_id
    assert entry.data[CONF_SCENE_PANEL] == owner != FLEET_SCENE_OWNER_UNASSIGNED
    assert entry.state is ConfigEntryState.LOADED
    registry = er.async_get(hass)
    entities = er.async_entries_for_config_entry(registry, entry.entry_id)
    assert {"button", "update"} <= {
        entity.domain for entity in entities if entity.config_subentry_id == panel_id
    }
    assert await entries.async_reload(entry.entry_id)
    manager = entry.runtime_data.panels[panel_id]
    await manager.async_canary_operation("rollback", str(retained.record.transaction_id))
    (after,) = await ProvisioningJournal(hass).async_retained_records()
    assert after.state == "restored"
    assert await entries.async_unload(entry.entry_id)


@pytest.mark.parametrize(
    ("installed", "expected"),
    [("MESH_PRIORITY=0", 0), ("", 0), ("MESH_PRIORITY=7", 7), ("MESH_PRIORITY=99999999", 1)],
)
async def test_added_panel_keeps_its_installed_mesh_priority(
    hass: HomeAssistant,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    installed: str,
    expected: int,
) -> None:
    """0 means that the panel must never publish the mesh."""
    entry, shell, _retained = await _installed_soak(hass, tmp_path)
    monkeypatch.setattr(gateway, "FleetAsyncsshShell", lambda *_args: shell)
    env = shell.root / "etc/brilliant-mqtt.env"
    text, count = re.subn(r"(?m)^MESH_PRIORITY=.*$", installed, env.read_text())
    assert count == 1
    env.write_text(text)
    form = await _start_readd(hass, entry)
    await hass.config_entries.subentries.async_configure(
        form["flow_id"], {CONF_NAME: "Office", "confirm_reattach": True}
    )
    (panel,) = entry.subentries.values()
    assert panel.data[CONF_MESH_PRIORITY] == expected


@pytest.mark.parametrize("change", ["deployment", "slug", "journal", "state", "owner", "broker"])
async def test_reattach_refuses_anything_but_the_exact_retained_install(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    entry, shell, retained = await _installed_soak(hass, tmp_path)
    journal = ProvisioningJournal(hass)
    monkeypatch.setattr(gateway, "FleetAsyncsshShell", lambda *_args: shell)
    form = await _start_readd(hass, entry)
    assert form["step_id"] == "panel_reattach", form["errors"]
    env = shell.root / "etc/brilliant-mqtt.env"
    if change == "deployment":
        env.write_text(env.read_text().replace(retained.record.transaction_id.hex, "e" * 32))
    elif change == "slug":
        env.write_text(env.read_text().replace("=office", "=kitchen").replace('"office"', '"k"'))
    elif change == "journal":
        await journal.async_create(
            replace(
                retained.record,
                panel_request=replace(retained.record.panel_request, root_password="old"),
            )
        )
    elif change == "state":
        await journal.async_retained_state(retained.record.transaction_id, "restore_requested")
    elif change == "owner":
        hass.config_entries.async_add_subentry(entry, _subentry())
    else:
        hass.config_entries.async_update_entry(
            entry, data={**entry.data, CONF_MQTT_HOST: "other.iot.example"}
        )
    before = (await journal.async_load(), await journal.async_retained_records())
    result = await hass.config_entries.subentries.async_configure(
        form["flow_id"], {CONF_NAME: "Office", "confirm_reattach": True}
    )
    assert result["step_id"] == "panel_connect"
    assert result["errors"] == {"base": "ownerless_recovery_unavailable"}
    assert len(entry.subentries) == (1 if change == "owner" else 0)
    assert (await journal.async_load(), await journal.async_retained_records()) == before
    assert await panel_ops.baseline_retained(shell)


async def test_reattach_never_duplicates_a_slug_or_mesh_priority(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry, shell, _retained = await _installed_soak(hass, tmp_path)
    monkeypatch.setattr(gateway, "FleetAsyncsshShell", lambda *_args: shell)
    other = _subentry(
        slug="kitchen",
        fingerprint=_OTHER_FINGERPRINT,
        public_key=_OTHER_PUBLIC_KEY,
        priority=_request().mesh_priority,
        subentry_id="panel-kitchen",
    )
    hass.config_entries.async_add_subentry(entry, other)
    form = await _start_readd(hass, entry)
    created = await hass.config_entries.subentries.async_configure(
        form["flow_id"], {CONF_NAME: "Office", "confirm_reattach": True}
    )
    assert created["reason"] == "panel_reattached"
    priorities = [panel.data[CONF_MESH_PRIORITY] for panel in entry.subentries.values()]
    assert len(set(priorities)) == 2

    # The panel keeps publishing under its installed slug, so a clash must be refused.
    (added,) = (p for p in entry.subentries.values() if p.data[CONF_PANEL] == "office")
    hass.config_entries.async_remove_subentry(entry, added.subentry_id)
    hass.config_entries.async_update_subentry(
        entry, entry.subentries["panel-kitchen"], data={**other.data, CONF_PANEL: "office"}
    )
    form = await _start_readd(hass, entry)
    refused = await hass.config_entries.subentries.async_configure(
        form["flow_id"], {CONF_NAME: "Office", "confirm_reattach": True}
    )
    assert refused["errors"] == {"base": "ownerless_recovery_unavailable"}
    assert set(entry.subentries) == {"panel-kitchen"}
