"""A journaled room intent that fails before the old session retires still hands back."""

import asyncio
from dataclasses import replace
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest
from homeassistant.core import HomeAssistant

from custom_components.brilliant_mqtt import fleet_manager, kiosk_adapter
from custom_components.brilliant_mqtt.entry_data import PanelConfig
from custom_components.brilliant_mqtt.fleet_manager import FleetManager
from custom_components.brilliant_mqtt.plugin_catalog import PluginCatalog
from custom_components.brilliant_mqtt.plugin_dashboard import ASSIGNMENTS, assignment_for
from custom_components.brilliant_mqtt.plugin_lifecycle import (
    PluginError,
    PluginJournal,
    PluginOperation,
    PluginState,
    RoomHandoff,
)
from custom_components.brilliant_mqtt.room_relay import RoomBinding
from tests.test_config_flow import _FINGERPRINT, _fleet_entry, _subentry
from tests.test_plugin_dashboard import kiosk_bundle
from tests.test_provisioning_journal import _install_real_store

__all__ = ["kiosk_bundle"]


class Session:
    """A live room as the manager tracks it; only lifecycle calls matter here."""

    def __init__(self, transaction_id: str) -> None:
        self.binding = RoomBinding(
            "hall", _FINGERPRINT, "/lovelace/0", "c" * 64, 2, transaction_id, str(uuid4())
        )
        self.closed = asyncio.Event()

    def valid(self) -> bool:
        return not self.closed.is_set()

    def close(self) -> None:
        self.closed.set()

    async def wait_closed(self) -> None:
        await self.closed.wait()


async def test_intent_failure_before_retire_recovers_the_journaled_operation(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    kiosk_bundle: tuple[PluginCatalog, bytes, dict[str, Any]],
) -> None:
    """E.g. the prepared host stream drops between durable intent and activation."""
    _install_real_store(hass, monkeypatch, tmp_path)
    catalog = kiosk_bundle[0]
    pin = catalog.manifests[0].manifest_sha256
    review = kiosk_adapter.Review(
        "a" * 64, "fake_firmware", "armv7l", frozenset({pin}), _FINGERPRINT
    )
    monkeypatch.setattr(kiosk_adapter, "_REVIEWS", {"hall": review})
    subentry = _subentry(slug="hall")
    panel_id = subentry.subentry_id
    panel = PanelConfig.from_subentry(subentry)
    entry = _fleet_entry(hass, subentry)
    plan = {"panel": "hall", "fingerprint": _FINGERPRINT, "path": "/lovelace/0"}
    hass.config_entries.async_update_entry(
        entry,
        options={
            "plugins_enabled": True,
            ASSIGNMENTS: {panel_id: {**plan, "manifest_sha256": pin}},
        },
    )
    dashboard = assignment_for(entry, panel_id)
    assert dashboard is not None
    journal = PluginJournal(hass, "hall")
    live = PluginState(
        "hall",
        fingerprint=_FINGERPRINT,
        plugin_id="ha_kiosk",
        adapter="ha_kiosk",
        publisher="maintainer",
        current="c" * 64,
        current_version="0.0.9",
        active=True,
        revision=1,
        boot_id=str(uuid4()),
        firmware_profile="fake_firmware",
        generation=2,
        transaction_id=str(uuid4()),
    )
    await journal.save(live)
    update = PluginOperation(live, "update", pin)
    intent = replace(live, pending="update", target=pin, transaction_id=str(uuid4()))

    applied: list[str] = []

    async def fail_after_intent(*args: Any) -> PluginState:
        applied.append("apply")
        handoff = args[-1]
        assert isinstance(handoff, RoomHandoff)
        handoff.relay = cast(Any, Session(intent.transaction_id))
        await journal.save(intent)
        raise PluginError("room_unavailable")

    manager = FleetManager(hass, entry, room_streams=(AsyncMock(), AsyncMock()))
    entry.runtime_data = manager
    manager._runtime_owned_panel_ids.add(panel_id)
    old = Session(live.transaction_id)
    manager._rooms[panel_id] = cast(Any, old)
    restores: list[PluginOperation] = []

    async def record(_panel_id: str, _panel: PanelConfig, operation: PluginOperation) -> None:
        restores.append(operation)

    with (
        patch.object(manager, "_rebind_snapshot"),
        patch.object(manager, "_async_restore_plugin", record),
        patch.object(fleet_manager, "AsyncsshShell", return_value=AsyncMock()),
        patch.object(fleet_manager, "async_core_code_policy", return_value="bootstrap"),
        patch.object(fleet_manager, "apply_plugin", fail_after_intent),
        patch.object(fleet_manager, "choices", lambda _catalog, _state: [update]),
    ):
        watcher = asyncio.create_task(
            manager._async_watch_room(panel_id, panel, live, cast(Any, old))
        )
        with pytest.raises(PluginError):
            await manager.async_manage_plugin(
                panel_id, panel, update, dashboard=dashboard, room_consent=True
            )
        assert applied == ["apply"]
        await asyncio.wait_for(watcher, 3)
        await hass.async_block_till_done()
    assert old.closed.is_set() and panel_id not in manager._rooms
    # Exactly one handback, and it targets the journaled intent, not the stale session.
    assert [operation.before for operation in restores] == [intent]
    assert all(operation.action == "recover" for operation in restores)
