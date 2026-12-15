"""Concurrent update requests queue while payload filesystem work stays off-loop."""

from __future__ import annotations

import asyncio
import io
import os
import tarfile
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID

import asyncssh
import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError

from custom_components.brilliant_mqtt.const import (
    COMPONENT_BRIDGE,
    CONF_COMPONENTS,
    CONF_IDENTITY_FINGERPRINT,
    CONF_SCENE_PANEL,
    CONF_SSH_HOST_KEY,
    DOMAIN,
)
from custom_components.brilliant_mqtt.fleet_manager import FleetManager
from custom_components.brilliant_mqtt.manager import PanelManager
from custom_components.brilliant_mqtt.shell import AsyncsshShell, PanelShell
from custom_components.brilliant_mqtt.update import AgentUpdate
from tests.fakes import FakeShell
from tests.test_fleet_manager import _fleet_entry, _noop_setup, _panel


class _RemoteFile:
    def __init__(self, sftp: _SFTP, path: str) -> None:
        self.sftp, self.path = sftp, path

    async def __aenter__(self) -> _RemoteFile:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def chmod(self, mode: int) -> None:
        self.sftp.modes[self.path] = mode

    async def write(self, data: bytes) -> None:
        assert asyncio.get_running_loop() is self.sftp.loop
        self.sftp.files[self.path].extend(data)


class _SFTP:
    def __init__(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.files: dict[str, bytearray] = {}
        self.modes: dict[str, int] = {}
        self.directories: set[str] = set()

    async def __aenter__(self) -> _SFTP:
        return self

    async def __aexit__(self, *exc: object) -> None:
        return None

    async def open(self, path: str, mode: str, **kwargs: object) -> _RemoteFile:
        assert asyncio.get_running_loop() is self.loop
        self.files[path] = bytearray()
        return _RemoteFile(self, path)

    async def isdir(self, path: str) -> bool:
        return path in self.directories

    async def mkdir(self, path: str, attrs: object = None) -> None:
        self.directories.add(path)

    async def chmod(self, path: str, mode: int) -> None:
        self.modes[path] = mode


class _Connection:
    def __init__(self, sftp: _SFTP) -> None:
        self.sftp = sftp

    async def start_sftp_client(self) -> _SFTP:
        return self.sftp


class _UploadingShell(FakeShell):
    """Use real upload operations; emulate only remote SSH and shell responses."""

    def __init__(
        self, label: str, timeline: list[str], gate: asyncio.Event | None, pin: str
    ) -> None:
        super().__init__(connect_gate=gate, pinned=pin)
        self.label, self.timeline = label, timeline
        self.sftp = _SFTP()
        self.transport = AsyncsshShell(f"{label}.example.com", "test", pin)
        self.transport._conn = cast(asyncssh.SSHClientConnection, _Connection(self.sftp))

    async def connect(self) -> None:
        self.timeline.append(f"{self.label}:connect")
        await super().connect()
        await asyncio.sleep(0)

    async def put_bytes(self, data: bytes, remote_path: str, mode: int) -> None:
        await self.transport.put_bytes(data, remote_path, mode)
        await super().put_bytes(data, remote_path, mode)

    async def put_dir(self, local_dir: str, remote_dir: str) -> None:
        await self.transport.put_dir(local_dir, remote_dir)
        await super().put_dir(local_dir, remote_dir)

    async def close(self) -> None:
        await super().close()
        self.timeline.append(f"{self.label}:close")


@asynccontextmanager
async def _admitted_update(
    manager: PanelManager, shell: PanelShell, version: str
) -> AsyncIterator[UUID]:
    # Journal and MQTT-health behavior have dedicated canary tests. Keep actual
    # release admission, archive construction, uploads, configs and restart here.
    yield UUID("cccccccc-cccc-4ccc-8ccc-cccccccccccc")


def _assert_archive(data: bytes, payload_dir: Path) -> None:
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        expected = {"."} | {f"./{path.relative_to(payload_dir)}" for path in payload_dir.rglob("*")}
        assert set(archive.getnames()) == expected
        for path in payload_dir.rglob("*"):
            if path.is_file():
                member = archive.extractfile(f"./{path.relative_to(payload_dir)}")
                assert member is not None
                assert member.read() == path.read_bytes()


@pytest.mark.parametrize("panel_count", [2, 4])
async def test_concurrent_installs_queue_without_starving_connects(
    hass: HomeAssistant,
    payload_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    panel_count: int,
    tmp_path_factory: pytest.TempPathFactory,
) -> None:
    from custom_components.brilliant_mqtt.mutation_fence import MutationFence

    async def open_sftp(self: MutationFence, conn: _Connection) -> _SFTP:
        return await conn.start_sftp_client()

    monkeypatch.setattr(MutationFence, "open_sftp", open_sftp)
    # HA state must live outside the simulated release tree.
    hass.config.config_dir = str(tmp_path_factory.mktemp("ha-state"))
    first_connect = asyncio.Event()
    timeline: list[str] = []
    panels = []
    for index in range(panel_count):
        panel = _panel(
            f"panel-{index}", f"panel-{index}", subentry_id=f"panel-{index}", mesh_priority=0
        )
        key = asyncssh.generate_private_key("ssh-ed25519")
        fingerprint = key.get_fingerprint("sha256")
        panels.append(
            replace(
                panel,
                unique_id=fingerprint,
                data=MappingProxyType(
                    {
                        **panel.data,
                        CONF_IDENTITY_FINGERPRINT: fingerprint,
                        CONF_SSH_HOST_KEY: key.export_public_key().decode().strip(),
                        CONF_COMPONENTS: {COMPONENT_BRIDGE: True},
                    }
                ),
            )
        )
    shells = [
        _UploadingShell(
            f"panel-{index}",
            timeline,
            first_connect if index == 0 else None,
            str(panel.data[CONF_SSH_HOST_KEY]),
        )
        for index, panel in enumerate(panels)
    ]
    entry = _fleet_entry(*panels)
    entry.add_to_hass(hass)
    hass.config_entries.async_update_entry(entry, data={**entry.data, CONF_SCENE_PANEL: "panel-0"})
    monkeypatch.setattr(PanelManager, "async_setup", _noop_setup)
    monkeypatch.setattr(
        "custom_components.brilliant_mqtt.fleet_manager.mqtt.is_connected", Mock(return_value=True)
    )
    monkeypatch.setattr(
        "custom_components.brilliant_mqtt.fleet_manager.mqtt.async_subscribe_connection_status",
        Mock(return_value=Mock()),
    )
    monkeypatch.setattr(
        "custom_components.brilliant_mqtt.fleet_manager.async_purge_stale_discovery_configs",
        AsyncMock(),
    )
    monkeypatch.setattr(
        "custom_components.brilliant_mqtt.fleet_manager.async_wait_config_entry_persisted",
        AsyncMock(),
    )
    fleet = FleetManager(hass, entry)
    await fleet.async_setup()
    entry.runtime_data = fleet
    entry.mock_state(hass, ConfigEntryState.LOADED)
    managers = list(fleet.panels.values())
    entities: list[AgentUpdate] = []
    for manager in managers:
        entity = AgentUpdate(manager, "0.2.0")
        monkeypatch.setattr(entity, "async_write_ha_state", Mock())
        entities.append(entity)
    factory = Mock(side_effect=shells)
    monkeypatch.setattr("custom_components.brilliant_mqtt.manager.AsyncsshShell", factory)
    monkeypatch.setattr(PanelManager, "_async_canary_update", _admitted_update)

    walks: asyncio.Queue[threading.Event] = asyncio.Queue()
    loop = asyncio.get_running_loop()
    owner_thread = threading.get_ident()
    listdir = os.listdir
    observed_walks: list[int] = []
    walk_gates: list[threading.Event] = []

    def slow_listdir(path: Any) -> Any:
        if str(path) == str(payload_dir):
            assert threading.get_ident() != owner_thread, "payload tree walk reached event loop"
            observed_walks.append(threading.get_ident())
            resume = threading.Event()
            walk_gates.append(resume)
            loop.call_soon_threadsafe(walks.put_nowait, resume)
            # The worker's handoff deadline bounds the independent fake connect.
            assert resume.wait(3), "fake connect could not run during payload tree walk"
        return listdir(path)

    monkeypatch.setattr(os, "listdir", slow_listdir)

    async def unrelated_connect() -> None:
        # Config-flow identity checks need not hold the fleet management lock.
        for _ in range(panel_count):
            resume = await walks.get()
            try:
                await asyncio.sleep(0)
            finally:
                resume.set()

    installs: list[asyncio.Task[None]] = []
    probe = asyncio.create_task(unrelated_connect())
    try:
        async with asyncio.timeout(10):
            installs = [
                asyncio.create_task(entity.async_install(None, False)) for entity in entities
            ]
            await shells[0].connect_entered.wait()
            assert factory.call_count == 1
            assert all(entity.in_progress for entity in entities)
            assert entities[0].update_percentage == 10
            for position, entity in enumerate(entities[1:], 1):
                assert entity.update_percentage is None
                assert entity.extra_state_attributes
                assert entity.extra_state_attributes["queue_position"] == position
                assert f"Queued #{position}" in (entity.release_summary or "")
                assert not entity._manager.update_status
            first_connect.set()
            await asyncio.gather(*installs, probe)
    finally:
        first_connect.set()
        for gate in walk_gates:
            gate.set()
        for task in [*installs, probe]:
            if not task.done():
                task.cancel()
        await asyncio.gather(*installs, probe, return_exceptions=True)
        await fleet.async_shutdown()
        entry.mock_state(hass, ConfigEntryState.NOT_LOADED)

    assert len(observed_walks) == panel_count
    assert factory.call_count == panel_count
    for index, (shell, entity) in enumerate(zip(shells, entities, strict=True)):
        assert shell.connect_count == 1
        assert not entity.in_progress
        assert entity.update_percentage is None
        assert "/var/brilliant-mqtt.staging.tar.gz" in shell.sftp.files
        assert shell.sftp.modes["/var/brilliant-mqtt.staging.tar.gz"] == 0o600
        await hass.async_add_executor_job(
            _assert_archive,
            bytes(shell.sftp.files["/var/brilliant-mqtt.staging.tar.gz"]),
            payload_dir,
        )
        assert "systemctl restart brilliant-mqtt" in shell.commands
        if index:
            assert timeline.index(f"panel-{index - 1}:close") < timeline.index(
                f"panel-{index}:connect"
            )


@pytest.mark.parametrize("fault", ["cancel", "remove", "unload", "replace", "cancel_head"])
async def test_queue_drops_stale_waiters_and_holds_through_retry(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    from pytest_homeassistant_custom_component.common import MockConfigEntry

    from tests.test_init import ENTRY_DATA
    from tests.test_repairs import _legacy_manager

    calls: list[int] = []
    release = asyncio.Event()
    entries = []
    entities = []
    for index in range(3):
        entry = MockConfigEntry(domain=DOMAIN, unique_id=f"test-{index}", data=ENTRY_DATA)
        entry.add_to_hass(hass)
        panel = _legacy_manager(hass, entry)
        entry.runtime_data = Mock(panels={entry.entry_id: panel})
        entry.mock_state(hass, ConfigEntryState.LOADED)
        entries.append(entry)
        entity = AgentUpdate(panel, "0.2.0")
        monkeypatch.setattr(entity, "async_write_ha_state", Mock())
        entities.append(entity)

    async def install(panel: PanelManager, **kwargs: Any) -> None:
        index = next(i for i, entity in enumerate(entities) if entity._manager is panel)
        calls.append(index)
        panel.update_status = {
            "stage": "connect",
            "attempt": 1,
            "next_attempt": 2,
            "retry_in_seconds": 5,
        }
        kwargs["progress"](10)
        await release.wait()
        panel.update_status = {"stage": "complete"}
        kwargs["progress"](100)

    monkeypatch.setattr(PanelManager, "async_update_agent", install)
    tasks = [asyncio.create_task(e.async_install_with_progress(None, False)) for e in entities]
    try:
        await asyncio.sleep(0)
        assert calls == [0]
        assert not entities[0]._manager._ssh_lock.locked()
        for entity in entities:
            with pytest.raises(HomeAssistantError):
                await entity.async_install_with_progress(None, False)
            assert entity.in_progress
        assert entities[0].update_percentage == 10
        assert "Attempt 2" in (entities[0].release_summary or "")
        assert "Queued #2" in (entities[2].release_summary or "")
        if fault == "cancel_head":
            # A failed state write on the third entity during renumbering must
            # neither mask cancellation nor prevent the next install.
            with monkeypatch.context() as broken:
                broken.setattr(
                    entities[2], "async_write_ha_state", Mock(side_effect=RuntimeError())
                )
                tasks[0].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await tasks[0]
            assert not entities[0].in_progress
            assert "cancelled" in (entities[0].release_summary or "")
            assert "Queued #1" in (entities[2].release_summary or "")
            release.set()
            await asyncio.wait_for(asyncio.gather(*tasks[1:]), timeout=3)
            assert calls == [0, 1, 2]
            assert all(not e.in_progress and e.update_percentage is None for e in entities)
            return
        if fault == "cancel":
            tasks[1].cancel()
            with pytest.raises(asyncio.CancelledError):
                await tasks[1]
        elif fault == "remove":
            await entities[1].async_will_remove_from_hass()
            with pytest.raises(HomeAssistantError):
                await tasks[1]
        elif fault == "unload":
            entries[1].mock_state(hass, ConfigEntryState.NOT_LOADED)
        else:
            entries[1].runtime_data.panels.clear()
        if fault in ("cancel", "remove"):
            assert "Queued #1" in (entities[2].release_summary or "")
        assert calls == [0]
        release.set()
        await asyncio.wait_for(asyncio.gather(tasks[0], tasks[2]), timeout=3)
        if fault in ("unload", "replace"):
            with pytest.raises(HomeAssistantError):
                await tasks[1]
        assert calls == [0, 2]
        assert all(not e.in_progress and e.update_percentage is None for e in entities)
    finally:
        release.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        for entry in entries:
            entry.mock_state(hass, ConfigEntryState.NOT_LOADED)
