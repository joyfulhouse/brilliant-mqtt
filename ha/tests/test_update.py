"""The update platform must resolve the bundled payload at call time, not import time.

This module imports `update` at the TOP (module scope), before any fixture runs, to
pin order-independence: the conftest `payload_dir` fixture patches
`manager._payload_dir`, and the update platform must read that patched value — not a
copy bound into its own namespace by a `from .manager import _payload_dir`.
"""

from __future__ import annotations

import importlib
from pathlib import Path

import pytest
from homeassistant.core import HomeAssistant
from pytest_homeassistant_custom_component.common import MockConfigEntry
from pytest_homeassistant_custom_component.typing import MqttMockHAClient

from custom_components.brilliant_mqtt.const import DOMAIN
from tests.fakes import FakeShell
from tests.test_init import ENTRY_DATA

# Deliberately at module scope (the regression): importing the platform here used to
# freeze the real `_payload_dir`, so the `payload_dir` patch never reached the entity
# and setup read the Task-11-only agent_payload/VERSION (FileNotFoundError).
# importlib keeps this an explicit side-effect import (no unused-import name).
importlib.import_module("custom_components.brilliant_mqtt.update")

UPDATE = "update.brilliant_office_bridge"


@pytest.mark.allow_lingering_timers
async def test_update_module_top_level_import_is_safe(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    state = hass.states.get(UPDATE)
    assert state is not None
    # latest_version comes from the patched payload fixture, proving late binding.
    assert state.attributes["latest_version"] == "0.2.0"

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_agent_update_declares_progress_feature(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    """PROGRESS must be in supported_features — without it HA ignores in_progress /
    update_percentage, so the install card shows no progress (the reported bug)."""
    from homeassistant.components.update import UpdateEntityFeature

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    state = hass.states.get(UPDATE)
    assert state is not None
    feats = state.attributes["supported_features"]
    assert feats & UpdateEntityFeature.INSTALL
    assert feats & UpdateEntityFeature.PROGRESS
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
@pytest.mark.parametrize(
    ("reason", "guidance"),
    [
        ("baseline_retained_finalize_first", "retained rollback"),
        ("baseline_offline", "MQTT"),
        ("baseline_health_unconfirmed", "fresh"),
        ("staging_archive_invalid", "staged bridge archive"),
    ],
)
async def test_update_progress_in_ha_state(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    reason: str,
    guidance: str,
) -> None:
    import asyncio
    from typing import Any

    from homeassistant.core import Event, EventStateChangedData, callback
    from homeassistant.exceptions import HomeAssistantError
    from homeassistant.helpers.event import async_track_state_change_event

    from custom_components.brilliant_mqtt import update
    from tests.test_init import _entry_manager

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    panel = _entry_manager(entry)
    retry_visible = asyncio.Event()
    finish = asyncio.Event()

    async def install(**kwargs: Any) -> None:
        panel.update_status = {
            "stage": "transfer",
            "attempt": 1,
            "bytes_sent": 512,
            "bytes_total": 2048,
        }
        kwargs["progress"](50)
        panel.update_status.update(next_attempt=2, retry_in_seconds=3, error="private data")
        await finish.wait()
        panel.update_status = {"stage": "admission", "error": reason}
        raise HomeAssistantError("update refused")

    def attrs() -> dict[str, Any]:
        state = hass.states.get(UPDATE)
        assert state
        return dict(state.attributes)

    @callback
    def changed(event: Event[EventStateChangedData]) -> None:
        state = event.data["new_state"]
        if state and "retry_in_seconds" in state.attributes:
            retry_visible.set()

    unsubscribe = async_track_state_change_event(hass, UPDATE, changed)
    monkeypatch.setattr(update, "_SAMPLE_SECONDS", 0.01)
    monkeypatch.setattr(panel, "async_update_agent", install)
    task = asyncio.create_task(
        hass.services.async_call("update", "install", {"entity_id": UPDATE}, blocking=True)
    )
    try:
        await asyncio.wait_for(retry_visible.wait(), timeout=3)
        observed = attrs()
        assert observed["in_progress"] is True
        assert observed["update_percentage"] == 50
        assert observed["update_stage"] == "transfer"
        assert observed["next_attempt"] == 2
        assert "512 of 2,048 bytes confirmed" in observed["release_summary"]
        assert observed["bytes_sent"] == 512 and observed["bytes_total"] == 2048
        assert "50%" in observed["release_summary"] and "Attempt 2" in observed["release_summary"]
        assert "private data" not in str(observed)
        assert "stage_elapsed_seconds" not in observed
        with pytest.raises(HomeAssistantError, match="already in progress"):
            await hass.services.async_call(
                "update", "install", {"entity_id": UPDATE}, blocking=True
            )
        assert attrs() == observed
        finish.set()
        with pytest.raises(HomeAssistantError, match="update refused"):
            await task
        result = attrs()
        assert result["in_progress"] is False
        assert result["update_percentage"] is None
        assert result["update_outcome"] == "failed"
        assert guidance in result["release_summary"]
        assert "retry_in_seconds" not in result
        assert "stage_elapsed_seconds" not in result
        assert "bytes_sent" not in result and "bytes_total" not in result
        assert result["failure_reason"] == reason
    finally:
        unsubscribe()
        finish.set()
        await asyncio.gather(task, return_exceptions=True)
        assert await hass.config_entries.async_unload(entry.entry_id)


async def test_failed_update_shows_stage_and_errno_name(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#219: the entity names the failing stage and errno, never the address."""
    from unittest.mock import Mock

    from custom_components.brilliant_mqtt.update import AgentUpdate
    from tests.test_repairs import _legacy_manager

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    panel = _legacy_manager(hass, entry)
    entity = AgentUpdate(panel, "0.2.0")
    monkeypatch.setattr(entity, "async_write_ha_state", Mock())
    panel.update_status = {
        "stage": "connect",
        "attempt": 5,
        "error": "host_unreachable",
        "errno": 113,
        "errno_name": "EHOSTUNREACH",
    }

    entity._sample(10, "failed")

    attributes = entity.extra_state_attributes
    assert attributes is not None
    assert attributes["update_stage"] == "connect"
    assert attributes["failure_reason"] == "host_unreachable"
    assert attributes["failure_errno"] == "EHOSTUNREACH"
    assert "EHOSTUNREACH" in (entity.release_summary or "")

    panel.update_status = {"stage": "transfer", "error": "update_failed", "errno_name": "bad name"}
    entity._sample(10, "failed")
    attributes = entity.extra_state_attributes
    assert attributes is not None
    assert "failure_errno" not in attributes


async def test_quiet_stage_elapsed_time(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import Mock

    from custom_components.brilliant_mqtt.update import AgentUpdate
    from tests.test_repairs import _legacy_manager

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    panel = _legacy_manager(hass, entry)
    entity = AgentUpdate(panel, "0.2.0")
    write = Mock()
    monkeypatch.setattr(entity, "async_write_ha_state", write)
    panel.update_status = {"stage": "baseline"}
    entity._sample(25)
    entity._stage_started -= 32
    entity._sample(25)
    entity._sample(25)
    assert write.call_count == 2
    assert entity.update_percentage == 25
    assert entity.extra_state_attributes
    assert entity.extra_state_attributes["stage_elapsed_seconds"] == 30
    assert "30 s elapsed" in (entity.release_summary or "")
    panel.update_status = {"stage": "transfer"}
    entity._sample(40)
    assert "stage_elapsed_seconds" not in entity.extra_state_attributes
    assert "elapsed" not in (entity.release_summary or "")


@pytest.mark.allow_lingering_timers
@pytest.mark.parametrize(
    ("before", "after", "text"),
    [
        ("waiting", "dropped", "last seen waiting"),
        # Shown once: with the latest version installed nothing else could clear it.
        ("dropped", None, None),
        ("interrupted", None, None),
        ("running", "interrupted", "Check the installed version"),
        ("finished", None, None),
        (None, None, None),
    ],
)
async def test_update_that_a_restart_dropped_is_shown_but_not_continued(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    before: str | None,
    after: str | None,
    text: str | None,
) -> None:
    """The queue is only in memory, so a restart lost it without a trace (#219)."""
    from unittest.mock import AsyncMock

    from homeassistant.core import State
    from pytest_homeassistant_custom_component.common import mock_restore_cache

    from custom_components.brilliant_mqtt.manager import PanelManager

    install = AsyncMock()
    monkeypatch.setattr(PanelManager, "async_update_agent", install)
    attributes = {} if before is None else {"update_outcome": before, "update_stage": "queued"}
    mock_restore_cache(hass, [State(UPDATE, "on", attributes)])
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    state = hass.states.get(UPDATE)
    assert state is not None
    assert state.attributes.get("update_outcome") == after
    assert (text or "") in (state.attributes["release_summary"] or "")
    assert (state.attributes["release_summary"] is None) == (text is None)
    assert not state.attributes["in_progress"]
    install.assert_not_awaited()
    assert await hass.config_entries.async_unload(entry.entry_id)
