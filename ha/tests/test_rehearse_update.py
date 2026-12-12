"""One-call incumbent pilot selection through the real HA service registry."""

from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import asyncssh
import pytest
import voluptuous as vol
from homeassistant.auth.models import User
from homeassistant.core import Context, HomeAssistant, ServiceResponse
from homeassistant.exceptions import HomeAssistantError, Unauthorized
from homeassistant.helpers import entity_registry as er
from pytest_homeassistant_custom_component.typing import MqttMockHAClient

from custom_components.brilliant_mqtt import fleet_manager, incumbent_health, panel_ops
from custom_components.brilliant_mqtt.const import (
    DATA_SSH_HOST_KEY,
    DOMAIN,
    OPT_TRUST_HOST_KEY_CHANGES,
)
from custom_components.brilliant_mqtt.incumbent_health import PILOT_ENV, UpdatePilot, async_rehearse
from custom_components.brilliant_mqtt.provisioning_journal import ProvisioningJournal
from custom_components.brilliant_mqtt.shell import PanelShell
from tests.canary_rehearsal import RehearsalShell
from tests.fakes import FakeShell
from tests.test_canary_rollback import durable_store as durable_store
from tests.test_fleet_manager import _OFFICE_FINGERPRINT, _OFFICE_PUBLIC_KEY, _OTHER_FINGERPRINT
from tests.test_manager import _fleet_panel_manager
from tests.test_panel_provisioner import _FakeObserver, _Harness, _health
from tests.test_release_identity import IdentityShell
from tests.test_services import _setup_fleet_entry
from tests.test_update_connect_retry import _manager

pytestmark = pytest.mark.allow_lingering_timers


def _request(hass: HomeAssistant) -> dict[str, object]:
    entity = er.async_get(hass).async_get_entity_id("update", DOMAIN, "SHA256:office_agent_update")
    assert entity is not None
    return {
        "update_entity": entity,
        "fingerprint": _OFFICE_FINGERPRINT,
        "confirm_update": True,
    }


async def _call(hass: HomeAssistant, user: User | None, data: dict[str, object]) -> ServiceResponse:
    return await hass.services.async_call(
        DOMAIN,
        "rehearse_update",
        data,
        context=Context(user_id=user.id if user else None),
        blocking=True,
        return_response=True,
    )


async def test_requires_admin_consent_and_one_exact_entity(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    hass_admin_user: User,
    hass_read_only_user: User,
    payload_dir: Path,
) -> None:
    entry = await _setup_fleet_entry(hass)
    data = _request(hass)
    with patch("custom_components.brilliant_mqtt.PanelManager.async_update_agent") as update:
        for user in (None, hass_read_only_user):
            with pytest.raises(Unauthorized):
                await _call(hass, user, data)
        with pytest.raises(Unauthorized):
            await hass.services.async_call(
                DOMAIN,
                "rehearse_update",
                data,
                context=Context(user_id=hass_admin_user.id, parent_id=Context().id),
                blocking=True,
                return_response=True,
            )
        for field in data:
            with pytest.raises(vol.Invalid):
                await _call(
                    hass,
                    hass_admin_user,
                    {key: value for key, value in data.items() if key != field},
                )
        invalid_requests: list[dict[str, object]] = [
            {"confirm_update": False},
            {"confirm_update": 1},
            {"confirm_update": "true"},
            {"update_entity": [data["update_entity"], "update.another"]},
            {"fingerprint": "SHA256:office"},
            {"area_id": "office"},
            {"release_override": {}},
        ]
        for invalid in invalid_requests:
            with pytest.raises(vol.Invalid):
                await _call(hass, hass_admin_user, {**data, **invalid})
        for wrong in ("update.unknown", "binary_sensor.brilliant_office_bridge_health"):
            with pytest.raises(HomeAssistantError):
                await _call(hass, hass_admin_user, {**data, "update_entity": wrong})
        update.assert_not_awaited()
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_wrong_pin_does_not_connect_and_noop_does_not_arm_next_call(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    hass_admin_user: User,
    payload_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entry = await _setup_fleet_entry(hass)
    office = entry.runtime_data.panels["panel-office"]
    kitchen = entry.runtime_data.panels["panel-kitchen"]
    kitchen.async_update_agent = AsyncMock()
    data = _request(hass)
    monkeypatch.setenv(PILOT_ENV, _OFFICE_FINGERPRINT)
    identities = await panel_ops.candidate_identities(str(payload_dir))
    shell = IdentityShell(None)
    shell.release_identities.update(
        {
            key: {**identity.as_dict(), "layout": "legacy_fixed"}
            for key, identity in identities.items()
        }
    )
    shell._pinned = _OFFICE_PUBLIC_KEY
    factory = Mock(return_value=shell)
    monkeypatch.setattr(office, "_shell", factory)
    previous = dict(office.update_status)
    with pytest.raises(HomeAssistantError, match="not_run"):
        await _call(hass, hass_admin_user, {**data, "fingerprint": _OTHER_FINGERPRINT})
    factory.assert_not_called()
    assert office.update_status == previous
    assert await _call(hass, hass_admin_user, data) == {
        "update": "unchanged",
        "rehearsal": "not_run",
        "rehearsal_ms": 0,
    }
    assert not shell.uploads and not any("systemctl" in command for command in shell.commands)
    monkeypatch.delenv(PILOT_ENV)
    await office.async_update_agent()
    assert "rehearsal" not in office.update_status
    kitchen.async_update_agent.assert_not_awaited()
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize("end", ["cancel", "reload", "error"])
async def test_call_cannot_leak_permission(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    hass_admin_user: User,
    payload_dir: Path,
    end: str,
) -> None:
    entry = await _setup_fleet_entry(hass)
    office = entry.runtime_data.panels["panel-office"]
    started = asyncio.Event()
    release = asyncio.Event()
    pilots: list[UpdatePilot] = []

    async def pause(*, pilot: UpdatePilot) -> None:
        pilot.require(_OFFICE_FINGERPRINT)
        pilots.append(pilot)
        started.set()
        await release.wait()
        raise HomeAssistantError("refused")

    office.async_update_agent = pause
    async with asyncio.timeout(20):
        task = asyncio.create_task(_call(hass, hass_admin_user, _request(hass)))
        await started.wait()
        if end == "reload":
            assert await hass.config_entries.async_reload(entry.entry_id)
            with pytest.raises(panel_ops.PanelOpError):
                pilots[0].require(_OFFICE_FINGERPRINT)
        if end == "cancel":
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            release.set()
            with pytest.raises(HomeAssistantError, match="refused"):
                await task
    assert pilots[0].fingerprint is None
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_pilot_cannot_use_legacy_repin(
    hass: HomeAssistant, payload_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manager = _manager(hass, options={OPT_TRUST_HOST_KEY_CHANGES: True})
    manager.store.update_data({**manager.store.data, DATA_SSH_HOST_KEY: _OFFICE_PUBLIC_KEY})
    shell = FakeShell(connect_error=asyncssh.HostKeyNotVerifiable("changed"))
    monkeypatch.setattr(manager, "_shell", lambda: shell)
    with patch.object(manager, "_shell_unpinned") as unpinned, pytest.raises(HomeAssistantError):
        await manager.async_update_agent(pilot=UpdatePilot(_OFFICE_FINGERPRINT, lambda: True))
    unpinned.assert_not_called()
    assert shell.connect_count == 1 and manager.update_status["error"] == "host_key_changed"


async def test_explicit_pilot_never_skips_missing_incumbent_or_changed_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _Harness()
    pilot = UpdatePilot(_OFFICE_FINGERPRINT, lambda: True)
    for fingerprint in (_OFFICE_FINGERPRINT, _OTHER_FINGERPRINT):
        monkeypatch.setenv(PILOT_ENV, fingerprint)
        with pytest.raises(panel_ops.PanelOpError):
            await async_rehearse(
                harness.shell,
                harness.operations.snapshot,
                fingerprint,
                "office",
                harness.observer_factory,
                90,
                pilot=pilot,
            )
    assert pilot.outcome == "not_run"
    assert not harness.events


@pytest.mark.parametrize(
    "outcome", ["passed", "failed", "cancelled", "snapshot_timeout", "snapshot_failed"]
)
async def test_service_measures_actual_rehearsal_before_update(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    hass_admin_user: User,
    payload_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    outcome: str,
) -> None:
    monkeypatch.delenv(PILOT_ENV, raising=False)
    (payload_dir / "VERSION").write_text("0.11.0")
    shell = RehearsalShell(tmp_path / "panel")
    shell.install()
    shell._pinned = _OFFICE_PUBLIC_KEY
    entry, _ = _fleet_panel_manager(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    manager = entry.runtime_data.panels["panel-office"]
    journal = ProvisioningJournal(hass)
    provisioner = _Harness().provisioner(manager._ssh_lock)
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: _FakeObserver(
        [], _health(), fail_wait=outcome == "failed"
    )
    monkeypatch.setattr(fleet_manager, "_get_recovery_provisioner", lambda _hass: provisioner)
    monkeypatch.setattr(manager, "_shell", lambda: shell)
    try:
        if outcome.startswith("snapshot_"):
            snapshot = panel_ops.snapshot_panel
            monkeypatch.setattr(incumbent_health, "_SNAPSHOT_SECONDS", 0.1, raising=False)

            async def failed_resample(transport: PanelShell) -> panel_ops.PanelSnapshot:
                if "systemctl restart brilliant-mqtt" not in shell.commands:
                    return await snapshot(transport)
                if outcome == "snapshot_timeout":
                    await asyncio.sleep(1)
                raise RuntimeError("private raw diagnostic")

            monkeypatch.setattr(panel_ops, "snapshot_panel", failed_resample)
        if outcome == "passed":
            response = await _call(hass, hass_admin_user, _request(hass))
            assert response == {
                "update": "complete",
                "rehearsal": "passed",
                "rehearsal_ms": manager.update_status["rehearsal_ms"],
            }
            assert shell.commands.count("systemctl restart brilliant-mqtt") == 2
            assert shell.commands.count(panel_ops._swap_command()) == 1
            assert len(await journal.async_retained_records()) == 1
        else:
            if outcome == "cancelled":
                waiting = asyncio.Event()

                async def stall(*_args: object) -> None:
                    waiting.set()
                    await asyncio.Event().wait()

                monkeypatch.setattr(_FakeObserver, "async_wait", stall)
                async with asyncio.timeout(90):
                    task = asyncio.create_task(_call(hass, hass_admin_user, _request(hass)))
                    await waiting.wait()
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
            else:
                with pytest.raises(HomeAssistantError, match="Rehearsal: failed") as raised:
                    await _call(hass, hass_admin_user, _request(hass))
                code = "rehearsal_health_failed" if outcome == "failed" else f"rehearsal_{outcome}"
                assert manager.update_status["error"] == code
                assert code in str(raised.value)
                assert "private" not in str(raised.value)
            assert manager.update_status["rehearsal"] == (
                "cancelled" if outcome == "cancelled" else "failed"
            )
            assert shell.commands.count("systemctl restart brilliant-mqtt") == 1
            assert shell.commands.count("systemctl start brilliant-mqtt") == (
                0 if outcome.startswith("snapshot_") else 1
            )
            assert panel_ops._swap_command() not in shell.commands
            assert not await journal.async_retained_records()
        assert manager.update_status["rehearsal_ms"] > 0
        assert _OFFICE_FINGERPRINT not in str(manager.update_status)
        assert await journal.async_load() is None
    finally:
        assert await hass.config_entries.async_unload(entry.entry_id)


async def test_cosmetic_registry_edit_keeps_selection(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    hass_admin_user: User,
    payload_dir: Path,
) -> None:
    entry = await _setup_fleet_entry(hass)
    office = entry.runtime_data.panels["panel-office"]
    data = _request(hass)
    registry = er.async_get(hass)
    seen: list[str] = []

    async def edit(*, pilot: UpdatePilot) -> None:
        entity_id = str(data["update_entity"])
        registry.async_update_entity(entity_id, name="Pilot bridge", icon="mdi:test-tube")
        registry.async_update_entity(entity_id, new_entity_id="update.renamed_pilot_bridge")
        pilot.require(_OFFICE_FINGERPRINT)
        seen.append("renamed")
        registry.async_update_entity(
            "update.renamed_pilot_bridge", disabled_by=er.RegistryEntryDisabler.USER
        )
        with pytest.raises(panel_ops.PanelOpError):
            pilot.require(_OFFICE_FINGERPRINT)
        seen.append("disabled")
        raise HomeAssistantError("stop")

    office.async_update_agent = edit
    with pytest.raises(HomeAssistantError, match="stop"):
        await _call(hass, hass_admin_user, data)
    assert seen == ["renamed", "disabled"]
    assert await hass.config_entries.async_unload(entry.entry_id)
