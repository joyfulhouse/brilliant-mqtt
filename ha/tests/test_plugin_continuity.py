"""Identity, trust and repair continuity across rebind, opt-out and refused selections."""

from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.helpers import issue_registry as ir

from custom_components.brilliant_mqtt import fleet_manager, plugin_bundled, plugin_registry
from custom_components.brilliant_mqtt.const import DOMAIN
from custom_components.brilliant_mqtt.entry_data import PanelConfig
from custom_components.brilliant_mqtt.fleet_manager import FleetManager
from custom_components.brilliant_mqtt.plugin_catalog import PluginCatalog
from custom_components.brilliant_mqtt.plugin_lifecycle import (
    PluginError,
    PluginJournal,
    PluginState,
    async_rollout,
    choices,
)
from custom_components.brilliant_mqtt.plugin_manifest import PluginValidationError
from tests.test_config_flow import (
    _FINGERPRINT,
    _OTHER_FINGERPRINT,
    _OTHER_PUBLIC_KEY,
    _PUBLIC_KEY,
    _fleet_entry,
    _subentry,
)
from tests.test_plugin_flow import reviewed
from tests.test_plugin_lifecycle import Helper, Rig
from tests.test_plugin_manifest import encoded
from tests.test_plugin_staging import _FILES
from tests.test_provisioning_journal import _install_real_store

__all__ = ["reviewed"]

Reviewed = tuple[PluginCatalog, dict[str, Any], Helper]


def _manager(
    hass: HomeAssistant, fingerprint: str = _FINGERPRINT, public_key: str = _PUBLIC_KEY
) -> tuple[FleetManager, str, PanelConfig]:
    subentry = _subentry(slug="hall", fingerprint=fingerprint, public_key=public_key)
    manager = FleetManager(hass, _fleet_entry(hass, subentry))
    manager._runtime_owned_panel_ids.add(subentry.subentry_id)
    return manager, subentry.subentry_id, PanelConfig.from_subentry(subentry)


async def _manage(
    manager: FleetManager, panel_id: str, panel: PanelConfig, catalog: PluginCatalog, action: str
) -> PluginState:
    state = await PluginJournal(manager.hass, "hall").load()
    operation = next(item for item in choices(catalog, state) if item.action == action)
    return await manager.async_manage_plugin(panel_id, panel, operation)


def _recovery_issue(hass: HomeAssistant) -> ir.IssueEntry | None:
    return ir.async_get(hass).async_get_issue(DOMAIN, "plugin_recovery_hall")


async def test_verified_removal_survives_identity_rebind(
    hass: HomeAssistant, reviewed: Reviewed
) -> None:
    """Rebind is allowed after verified removal, so the new pin must manage the panel."""
    catalog, _, helper = reviewed
    with (
        patch.object(FleetManager, "_rebind_snapshot"),
        patch.object(fleet_manager, "AsyncsshShell", return_value=AsyncMock()),
    ):
        manager, panel_id, panel = _manager(hass)
        await _manage(manager, panel_id, panel, catalog, "install")
        removed = await _manage(manager, panel_id, panel, catalog, "remove")
        assert not removed.blocks_core and removed.fingerprint == panel.identity_fingerprint
        rebound, panel_id, panel = _manager(
            hass, fingerprint=_OTHER_FINGERPRINT, public_key=_OTHER_PUBLIC_KEY
        )
        reinstalled = await _manage(rebound, panel_id, panel, catalog, "install")
        assert reinstalled.active and reinstalled.fingerprint == _OTHER_FINGERPRINT
        await _manage(rebound, panel_id, panel, catalog, "remove")
        assert not (await _manage(rebound, panel_id, panel, catalog, "purge")).plugin_id
    assert len(helper.calls) == 5 and _recovery_issue(hass) is None


async def test_installed_plugin_stays_bound_to_its_pinned_identity(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _install_real_store(hass, monkeypatch, tmp_path)
    rig = Rig(hass)
    for action in ("install", "disable"):
        state = await rig.run(action)
        rig.helper.calls.clear()
        for operation in choices(rig.catalog, state):
            with pytest.raises(PluginError):
                await async_rollout(
                    rig.journal,
                    rig.helper,
                    operation,
                    rig.catalog,
                    _FILES,
                    rig.fetch,
                    lambda: True,
                    fingerprint="rebound",
                )
        assert rig.helper.calls == [] and await rig.journal.load() == state


async def test_refused_selection_does_not_raise_unclearable_repair(
    hass: HomeAssistant, reviewed: Reviewed
) -> None:
    """Nothing was journaled or mutated, so no ownership review can be required."""
    catalog, _, helper = reviewed
    shell = AsyncMock()
    shell.connect.side_effect = OSError("offline")
    with (
        patch.object(FleetManager, "_rebind_snapshot"),
        patch.object(fleet_manager, "AsyncsshShell", return_value=shell),
    ):
        manager, panel_id, panel = _manager(hass)
        with pytest.raises(PluginError):
            await _manage(manager, panel_id, panel, catalog, "install")
    assert not helper.calls and not (await PluginJournal(hass, "hall").load()).blocks_core
    assert _recovery_issue(hass) is None


async def test_trust_high_water_advances_while_opted_out(
    hass: HomeAssistant, reviewed: Reviewed, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An integration rollback after an opted-out upgrade must not revive a revocation."""
    catalog, raw, _ = reviewed
    pin = catalog.manifests[0].manifest_sha256
    rev1 = encoded(raw)
    await plugin_registry.accept_catalog(hass, catalog)
    upgraded = {**raw, "revision": 2, "entries": [], "revoked_manifest_sha256": [pin]}
    monkeypatch.setattr(plugin_bundled, "BUNDLED_CATALOG", encoded(upgraded))
    monkeypatch.setattr(plugin_bundled, "BUNDLED_MANIFESTS", {})
    manager, _, _ = _manager(hass)
    manager.plugin_catalog = None  # opted out across the upgrade
    await manager._async_review_plugins()
    monkeypatch.setattr(plugin_bundled, "BUNDLED_CATALOG", rev1)
    monkeypatch.setattr(plugin_bundled, "BUNDLED_MANIFESTS", {pin: catalog.manifests[0].raw})
    with pytest.raises((PluginError, PluginValidationError)):
        await plugin_registry.accept_catalog(hass, plugin_bundled.load_catalog())
