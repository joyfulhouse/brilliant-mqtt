"""Offline HA options -> pinned shell -> independent helper -> persistent journal."""

import asyncio
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

import pytest
from homeassistant.components import mqtt
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.brilliant_mqtt import fleet_manager, plugin_bundled, plugin_registry
from custom_components.brilliant_mqtt.entry_data import PanelConfig
from custom_components.brilliant_mqtt.fleet_manager import FleetManager
from custom_components.brilliant_mqtt.flow import options
from custom_components.brilliant_mqtt.panel_ops import PanelOpError
from custom_components.brilliant_mqtt.plugin_catalog import PluginCatalog
from custom_components.brilliant_mqtt.plugin_lifecycle import PluginError, PluginJournal, choices
from custom_components.brilliant_mqtt.plugin_manifest import PluginValidationError
from tests.test_config_flow import (
    _PUBLIC_KEY,
    _drain_progress,
    _fleet_entry,
    _start_fleet_options_step,
    _subentry,
)
from tests.test_plugin_catalog import catalog_document
from tests.test_plugin_lifecycle import Helper
from tests.test_plugin_manifest import encoded, policy
from tests.test_plugin_staging import _FILES, _bundle, _reviewed
from tests.test_provisioning_journal import _install_real_store


async def plugin_form(hass: HomeAssistant, entry: MockConfigEntry) -> str:
    advanced = await _start_fleet_options_step(hass, entry, "advanced")
    form = await hass.config_entries.options.async_configure(
        advanced["flow_id"], {"next_step_id": "plugins"}
    )
    assert form["step_id"] == "plugins"
    return form["flow_id"]


async def test_opt_in_only_saves_choice_no_device_or_network(hass: HomeAssistant) -> None:
    panel = _subentry(slug="hall")
    entry = _fleet_entry(hass, panel)
    hass.config_entries.async_update_entry(entry, options={"auto_repair": False})
    configure = hass.config_entries.options.async_configure
    with patch.object(fleet_manager, "AsyncsshShell") as shell:
        flow = await plugin_form(hass, entry)
        saved = await configure(flow, {"plugins_enabled": True})
        assert saved["type"] is FlowResultType.CREATE_ENTRY
        assert entry.options == {"plugins_enabled": True, "auto_repair": False}
        flow = await plugin_form(hass, entry)
        result = await configure(flow, {"plugins_enabled": True, "panel": panel.subentry_id})
        assert result["reason"] == "plugin_unavailable"
        shell.assert_not_called()


@pytest.fixture
def reviewed(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> tuple[PluginCatalog, dict[str, Any], Helper]:
    _install_real_store(hass, monkeypatch, tmp_path)
    bundle = _bundle()
    release = _reviewed(bundle)
    raw = catalog_document(release.raw)
    raw["entries"][0].update(
        artifact_size_bytes=len(bundle), artifact_sha256=release.artifact.sha256
    )
    catalog = PluginCatalog(1, (release,))
    helper = Helper()
    monkeypatch.setattr(plugin_bundled, "BUNDLED_CATALOG", encoded(raw))
    monkeypatch.setattr(plugin_bundled, "BUNDLED_MANIFESTS", {release.manifest_sha256: release.raw})
    monkeypatch.setattr(plugin_bundled, "BUNDLED_POLICY", policy())
    monkeypatch.setattr(plugin_registry, "INVENTORIES", {release.manifest_sha256: _FILES})
    monkeypatch.setattr(plugin_registry, "adapter_for", Mock(return_value=helper))
    monkeypatch.setattr(plugin_registry, "fetch_artifact", AsyncMock(return_value=bundle))
    monkeypatch.setattr(
        fleet_manager, "async_core_code_policy", AsyncMock(return_value="bootstrap")
    )
    for module in (fleet_manager, options):
        monkeypatch.setattr(module, "configured_plugin_catalog", Mock(return_value=catalog))
    return catalog, raw, helper


async def test_confirmed_install_uses_exact_pinned_panel_and_blocks_core(
    hass: HomeAssistant, reviewed: tuple[PluginCatalog, dict[str, Any], Helper]
) -> None:
    catalog, _, helper = reviewed
    panel = _subentry(slug="hall")
    entry = _fleet_entry(hass, panel)
    hass.config_entries.async_update_entry(entry, options={"plugins_enabled": True})
    manager = FleetManager(hass, entry)
    entry.runtime_data = manager
    configure = hass.config_entries.options.async_configure
    with (
        patch.object(manager, "_async_setup_manager", return_value=True),
        patch.object(fleet_manager, "AsyncsshShell", return_value=AsyncMock()) as shell,
        patch.object(mqtt, "async_subscribe_connection_status", return_value=Mock()),
        patch.object(mqtt, "is_connected", return_value=False),
        patch.object(fleet_manager, "async_purge_stale_discovery_configs", new=AsyncMock()),
    ):
        await manager.async_setup()
        try:
            flow = await plugin_form(hass, entry)
            panel_input = {"plugins_enabled": True, "panel": panel.subentry_id}
            form = await configure(flow, panel_input)
            assert form["step_id"] == "plugin_action"
            pin = catalog.manifests[0].manifest_sha256
            confirm = await configure(flow, {"action": f"install:{pin}"})
            assert confirm["step_id"] == "plugin_confirm"
            details = confirm["description_placeholders"]
            assert details and "microphone" in details["details"] and details["pin"] == pin
            denied = await configure(flow, {"confirm": False})
            assert denied["errors"] and not helper.calls
            shell.assert_not_called()
            progress = await configure(flow, {"confirm": True})
            assert progress["type"] is FlowResultType.SHOW_PROGRESS
            result = await _drain_progress(hass.config_entries.options, flow)
            assert result["reason"] == "plugin_complete"
            assert len(helper.calls) == 1
            assert shell.call_args.args[2] == _PUBLIC_KEY
            shell.return_value.close.assert_awaited_once()
            state = await PluginJournal(hass, "hall").load()
            assert state.active and state.current == pin
            with pytest.raises(PanelOpError):
                await manager.panels[panel.subentry_id]._async_require_plugin_handback()
            opt_out = await configure(await plugin_form(hass, entry), {"plugins_enabled": False})
            assert opt_out["reason"] == "plugin_disable_first"
            flow = await plugin_form(hass, entry)
            await configure(flow, panel_input)
            await configure(flow, {"action": "disable:"})
            await configure(flow, {"confirm": True})
            assert (await _drain_progress(hass.config_entries.options, flow))[
                "reason"
            ] == "plugin_complete"
            assert not (await PluginJournal(hass, "hall").load()).active
        finally:
            await manager.async_shutdown()


async def test_cancellation_does_not_release_ssh_or_allow_stale_second_writer(
    hass: HomeAssistant, reviewed: tuple[PluginCatalog, dict[str, Any], Helper]
) -> None:
    catalog, _, helper = reviewed
    subentry = _subentry(slug="hall")
    panel = PanelConfig.from_subentry(subentry)
    entry = _fleet_entry(hass, subentry)
    manager = FleetManager(hass, entry)
    manager._runtime_owned_panel_ids.add(subentry.subentry_id)
    operation = choices(catalog, await PluginJournal(hass, "hall").load())[0]
    started = asyncio.Event()
    finish = asyncio.Event()
    apply = helper.apply

    async def wait(request: dict[str, object], tree: Path | None) -> dict[str, object]:
        started.set()
        await finish.wait()
        return await apply(request, tree)

    with (
        patch.object(helper, "apply", wait),
        patch.object(manager, "_rebind_snapshot"),
        patch.object(fleet_manager, "AsyncsshShell", return_value=AsyncMock()),
    ):
        first = asyncio.create_task(
            manager.async_manage_plugin(subentry.subentry_id, panel, operation)
        )
        await asyncio.wait_for(started.wait(), 3)
        first.cancel()
        second = asyncio.create_task(
            manager.async_manage_plugin(subentry.subentry_id, panel, operation)
        )
        await asyncio.sleep(0)
        assert manager._ssh_lock.locked() and not second.done()
        finish.set()
        with pytest.raises(asyncio.CancelledError):
            await first
        with pytest.raises(PluginError):
            await second
        assert len(helper.calls) == 1 and not manager._ssh_lock.locked()


@pytest.mark.parametrize("change", ["downgrade", "reissue", "publisher", "minimum", "revoked"])
async def test_sticky_trust_survives_restart(
    hass: HomeAssistant,
    reviewed: tuple[PluginCatalog, dict[str, Any], Helper],
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    catalog, raw, _ = reviewed
    raw["revision"] = 2
    raw["revoked_artifact_sha256"] = ["a" * 64]
    monkeypatch.setattr(plugin_bundled, "BUNDLED_CATALOG", encoded(raw))
    await plugin_registry.accept_catalog(hass, replace(catalog, revision=2))
    raw["revision"] = 3
    record = raw["entries"][0]
    if change == "downgrade":
        raw["revision"] = 1
    elif change == "reissue":
        raw.update(revision=2, revoked_publisher_keys=["another_key"])
    elif change == "publisher":
        record["publisher_key_id"] = "another_key"
    elif change == "minimum":
        record["minimum_safe_version"] = "1.0.0"
    else:
        raw["revoked_artifact_sha256"] = []
    monkeypatch.setattr(plugin_bundled, "BUNDLED_CATALOG", encoded(raw))
    with pytest.raises((PluginError, PluginValidationError)):
        await plugin_registry.accept_catalog(hass, replace(catalog, revision=raw["revision"]))
