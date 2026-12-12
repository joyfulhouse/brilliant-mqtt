"""Readiness after qualification changes, and dashboard-specific refusal copy (#283)."""

import json
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest
from homeassistant.core import HomeAssistant

from custom_components.brilliant_mqtt import kiosk_adapter, plugin_bundled
from custom_components.brilliant_mqtt.entry_data import PanelConfig
from custom_components.brilliant_mqtt.fleet_manager import FleetManager
from custom_components.brilliant_mqtt.plugin_catalog import PluginCatalog
from custom_components.brilliant_mqtt.plugin_dashboard import ASSIGNMENTS
from custom_components.brilliant_mqtt.plugin_lifecycle import PluginJournal, PluginState
from tests.test_config_flow import _FINGERPRINT, _fleet_entry, _subentry
from tests.test_plugin_dashboard import dashboard_form, kiosk_bundle
from tests.test_provisioning_journal import _install_real_store

__all__ = ["kiosk_bundle"]

Bundle = tuple[PluginCatalog, bytes, dict[str, Any]]


def _active(pin: str) -> PluginState:
    return PluginState(
        "hall",
        fingerprint=_FINGERPRINT,
        plugin_id="ha_kiosk",
        adapter="ha_kiosk",
        publisher="maintainer",
        current=pin,
        current_version="0.1.0",
        active=True,
        revision=1,
        boot_id="boot-1",
        firmware_profile="fake_firmware",
        generation=1,
        transaction_id=str(uuid4()),
    )


@pytest.mark.parametrize("withdrawn", [False, "review", "receipt"])
async def test_setup_hands_back_an_active_kiosk_that_lost_qualification(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    kiosk_bundle: Bundle,
    withdrawn: str | bool,
) -> None:
    """An integration update that revokes the client keeps the helper pin for handback."""
    _install_real_store(hass, monkeypatch, tmp_path)
    catalog = kiosk_bundle[0]
    pin = catalog.manifests[0].manifest_sha256
    review = kiosk_adapter.Review("a" * 64, "fake_firmware", "armv7l", frozenset({pin}))
    review = replace(review, fingerprint=_FINGERPRINT)
    if withdrawn == "review":
        review = replace(review, manifests=frozenset())
    elif withdrawn == "receipt":
        monkeypatch.setattr(plugin_bundled, "KIOSK_INVENTORIES", {})
    monkeypatch.setattr(kiosk_adapter, "_REVIEWS", {"hall": review})
    subentry = _subentry(slug="hall")
    entry = _fleet_entry(hass, subentry)
    hass.config_entries.async_update_entry(entry, options={"plugins_enabled": True})
    await PluginJournal(hass, "hall").save(_active(pin))
    manager = FleetManager(hass, entry)
    assert manager.plugin_catalog == catalog
    manager._panel_configs[subentry.subentry_id] = PanelConfig.from_subentry(subentry)
    with patch.object(manager, "_async_restore_plugin", new=AsyncMock()) as restore:
        await manager._async_review_plugins()
        await hass.async_block_till_done()
    if withdrawn:
        assert restore.await_args is not None
        operation = restore.await_args.args[2]
        assert operation.action == "recover" and not operation.target
    else:
        restore.assert_not_awaited()


async def test_dashboard_edit_refusal_names_the_dashboard_step(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _install_real_store(hass, monkeypatch, tmp_path)
    subentry = _subentry(slug="hall")
    entry = _fleet_entry(hass, subentry)
    record = {
        "panel": "hall",
        "fingerprint": _FINGERPRINT,
        "path": "/lovelace/0",
        "manifest_sha256": "",
    }
    hass.config_entries.async_update_entry(
        entry, options={ASSIGNMENTS: {subentry.subentry_id: record}}
    )
    await PluginJournal(hass, "hall").save(_active("c" * 64))
    flow = await dashboard_form(hass, entry, subentry.subentry_id)
    refused = await hass.config_entries.options.async_configure(flow, {"path": "/lovelace/1"})
    reason = refused["reason"]
    assert reason == "dashboard_disable_first"
    strings = Path(__file__).parents[2] / "custom_components/brilliant_mqtt/strings.json"
    copy = json.loads(strings.read_text())["options"]["abort"][reason]
    assert "opting out" not in copy and "dashboard" in copy
