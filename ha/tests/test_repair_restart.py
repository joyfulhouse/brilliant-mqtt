"""Manual repair restarts a bridge that is running but still offline (#391)."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

import pytest
from homeassistant.core import HomeAssistant
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.brilliant_mqtt import panel_ops
from custom_components.brilliant_mqtt.const import DOMAIN
from custom_components.brilliant_mqtt.entry_data import LegacyPanelStore
from custom_components.brilliant_mqtt.fleet_manager import legacy_fleet_config
from custom_components.brilliant_mqtt.manager import PanelManager
from custom_components.brilliant_mqtt.shell import RunResult
from tests.fakes import FakeShell
from tests.test_init import ENTRY_DATA

_ENABLE = "systemctl enable --now brilliant-mqtt"
_RESTART = "systemctl try-restart brilliant-mqtt"


class _Panel(FakeShell):
    """An installed panel; *on_enable* runs once the repair has enabled the bridge."""

    def __init__(self, *, active: bool = True, restart_error: Exception | None = None) -> None:
        super().__init__(
            responses={
                panel_ops.INSPECT_COMMAND: RunResult(
                    0,
                    f"unit=1\nenv=1\nenabled=1\nactive={int(active)}\n"
                    "sunit=1\nsenv=1\npayload=1\n0.2.0\n",
                    "",
                )
            },
            run_errors={_RESTART: restart_error} if restart_error else None,
        )
        self.on_enable: Callable[[], None] = lambda: None

    async def run(self, command: str) -> RunResult:
        result = await super().run(command)
        if command == _ENABLE:
            self.on_enable()
        return result

    @property
    def restarts(self) -> list[str]:
        """Every command that restarts a unit or reboots the panel."""
        return [c for c in self.commands if "restart brilliant" in c or "reboot" in c]


class _Broker:
    def __init__(self, connected: bool | None = True) -> None:
        self.connected = connected


def _manager(
    hass: HomeAssistant, broker: _Broker, availability: str | None = "offline"
) -> PanelManager:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = PanelManager(
        hass,
        LegacyPanelStore(hass, entry),
        legacy_fleet_config(entry),
        asyncio.Lock(),
        lambda: broker.connected,
    )
    manager.availability = availability
    return manager


async def _repair(manager: PanelManager, shell: FakeShell, trigger: str) -> None:
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        await manager.async_repair(trigger=trigger)


@pytest.mark.parametrize("trigger", ("button", "service", "manual"))
async def test_manual_repair_restarts_a_running_bridge_that_stays_offline(
    hass: HomeAssistant, payload_dir: Path, trigger: str
) -> None:
    shell = _Panel()
    manager = _manager(hass, _Broker())

    await _repair(manager, shell, trigger)

    assert shell.restarts == [_RESTART]
    assert shell.commands.index(_ENABLE) < shell.commands.index(_RESTART)
    assert manager.problem is False
    assert manager._recovery_cancel is not None  # the LWT still decides the outcome
    await manager.async_shutdown()


async def test_auto_repair_never_restarts_a_running_bridge(
    hass: HomeAssistant, payload_dir: Path
) -> None:
    shell = _Panel()
    manager = _manager(hass, _Broker())

    await _repair(manager, shell, "auto")

    assert _ENABLE in shell.commands
    assert shell.restarts == []
    await manager.async_shutdown()


async def test_repair_does_not_restart_the_service_it_just_started(
    hass: HomeAssistant, payload_dir: Path
) -> None:
    shell = _Panel(active=False)
    manager = _manager(hass, _Broker())

    await _repair(manager, shell, "button")

    assert _ENABLE in shell.commands
    assert shell.restarts == []
    await manager.async_shutdown()


@pytest.mark.parametrize("availability", ("online", None))
async def test_repair_does_not_restart_without_a_confirmed_offline(
    hass: HomeAssistant, payload_dir: Path, availability: str | None
) -> None:
    shell = _Panel()
    manager = _manager(hass, _Broker(), availability)

    await _repair(manager, shell, "button")

    assert _ENABLE in shell.commands
    assert shell.restarts == []
    await manager.async_shutdown()


@pytest.mark.parametrize("connected", (False, None))
async def test_repair_does_not_restart_without_a_broker_connection(
    hass: HomeAssistant, payload_dir: Path, connected: bool | None
) -> None:
    """Without its own broker link HA cannot tell whether the panel is offline."""
    shell = _Panel()
    manager = _manager(hass, _Broker(connected))

    await _repair(manager, shell, "button")

    assert _ENABLE in shell.commands
    assert shell.restarts == []
    await manager.async_shutdown()


@pytest.mark.parametrize("change", ("online", "unknown", "broker_lost", "shutdown"))
async def test_repair_rechecks_right_before_the_restart(
    hass: HomeAssistant, payload_dir: Path, change: str
) -> None:
    """The panel can recover, or the evidence can be lost, while the repair runs."""
    shell = _Panel()
    broker = _Broker()
    manager = _manager(hass, broker)

    def during_repair() -> None:
        if change == "broker_lost":
            broker.connected = False
        elif change == "shutdown":
            manager._shutting_down = True
        else:
            manager.availability = "online" if change == "online" else None

    shell.on_enable = during_repair

    await _repair(manager, shell, "button")

    assert _ENABLE in shell.commands
    assert shell.restarts == []
    await manager.async_shutdown()


async def test_restart_that_outlasts_the_ssh_timeout_is_reported(
    hass: HomeAssistant, payload_dir: Path
) -> None:
    shell = _Panel(restart_error=TimeoutError())
    manager = _manager(hass, _Broker())

    await _repair(manager, shell, "button")

    assert manager.problem_reason is not None
    assert manager.problem_reason.startswith("panel repair step failed")
    assert manager._recovery_cancel is None
    assert manager._repairing is False
    await manager.async_shutdown()
