"""Concurrent update requests queue while payload filesystem work stays off-loop."""

from __future__ import annotations

import asyncio
import os
import threading
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, cast
from unittest.mock import Mock
from uuid import UUID

import asyncssh
import pytest
from homeassistant.core import HomeAssistant
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.brilliant_mqtt.const import CONF_PANEL, DOMAIN
from custom_components.brilliant_mqtt.entry_data import LegacyPanelStore
from custom_components.brilliant_mqtt.fleet_manager import (
    _shared_ssh_lock,
    legacy_fleet_config,
)
from custom_components.brilliant_mqtt.manager import PanelManager
from custom_components.brilliant_mqtt.shell import PanelShell, _LegacyAsyncsshShell
from custom_components.brilliant_mqtt.update import AgentUpdate
from tests.fakes import FakeShell
from tests.test_init import ENTRY_DATA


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

    def __init__(self, label: str, timeline: list[str], gate: asyncio.Event | None) -> None:
        super().__init__(connect_gate=gate)
        self.label, self.timeline = label, timeline
        self.sftp = _SFTP()
        self.transport = _LegacyAsyncsshShell("panel.example", "test", None)
        self.transport._conn = cast(asyncssh.SSHClientConnection, _Connection(self.sftp))

    async def connect(self) -> None:
        started = time.monotonic()
        self.timeline.append(f"{self.label}:connect")
        await super().connect()
        await asyncio.sleep(0)
        if time.monotonic() - started > 1:
            raise OSError("fake connect deadline exceeded")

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


@pytest.mark.parametrize("panel_count", [2, 4])
async def test_concurrent_installs_queue_without_starving_connects(
    hass: HomeAssistant,
    payload_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    panel_count: int,
) -> None:
    first_connect = asyncio.Event()
    timeline: list[str] = []
    shells = [
        _UploadingShell(f"panel-{index}", timeline, first_connect if index == 0 else None)
        for index in range(panel_count)
    ]
    managers: list[PanelManager] = []
    entities: list[AgentUpdate] = []
    for index in range(panel_count):
        panel = f"panel-{index}"
        entry = MockConfigEntry(
            domain=DOMAIN, unique_id=panel, data={**ENTRY_DATA, CONF_PANEL: panel}
        )
        entry.add_to_hass(hass)
        manager = PanelManager(
            hass, LegacyPanelStore(hass, entry), legacy_fleet_config(entry), _shared_ssh_lock(hass)
        )
        entity = AgentUpdate(manager, "0.2.0")
        monkeypatch.setattr(entity, "async_write_ha_state", Mock())
        managers.append(manager)
        entities.append(entity)
    factory = Mock(side_effect=shells)
    monkeypatch.setattr("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", factory)
    monkeypatch.setattr(PanelManager, "_async_canary_update", _admitted_update)

    walk_started = asyncio.Event()
    resume_walk = threading.Event()
    loop = asyncio.get_running_loop()
    listdir = os.listdir
    started_at: list[float] = []

    def slow_listdir(path: Any) -> Any:
        if str(path) == str(payload_dir) and not started_at:
            started_at.append(time.monotonic())
            loop.call_soon_threadsafe(walk_started.set)
            resume_walk.wait(3)
        return listdir(path)

    monkeypatch.setattr(os, "listdir", slow_listdir)

    async def unrelated_connect() -> None:
        # Config-flow identity checks need not hold the fleet management lock.
        await walk_started.wait()
        try:
            await asyncio.sleep(0)
            assert time.monotonic() - started_at[0] < 1, "local tree walk starved fake connect"
        finally:
            resume_walk.set()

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
            assert all(entity.update_percentage == 10 for entity in entities)
            first_connect.set()
            await asyncio.gather(*installs, probe)
    finally:
        first_connect.set()
        resume_walk.set()
        for task in [*installs, probe]:
            if not task.done():
                task.cancel()
        await asyncio.gather(*installs, probe, return_exceptions=True)
        await asyncio.gather(*(manager.async_shutdown() for manager in managers))

    assert started_at, "real archive traversal was not reached"
    assert factory.call_count == panel_count
    for index, (shell, entity) in enumerate(zip(shells, entities, strict=True)):
        assert shell.connect_count == 1
        assert not entity.in_progress
        assert entity.update_percentage is None
        assert "/var/brilliant-mqtt.staging.tar.gz" in shell.sftp.files
        assert shell.sftp.modes["/var/brilliant-mqtt.staging.tar.gz"] == 0o600
        assert "systemctl restart brilliant-mqtt" in shell.commands
        if index:
            assert timeline.index(f"panel-{index - 1}:close") < timeline.index(
                f"panel-{index}:connect"
            )
