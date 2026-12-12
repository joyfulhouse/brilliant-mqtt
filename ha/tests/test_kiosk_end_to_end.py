"""Exercise the actual HA-to-panel kiosk protocol with simulated firmware and SFTP."""

import asyncio
import json
import runpy
import shutil
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from homeassistant.core import HomeAssistant

from custom_components.brilliant_mqtt import kiosk_adapter
from custom_components.brilliant_mqtt.plugin_catalog import PluginCatalog
from custom_components.brilliant_mqtt.plugin_lifecycle import (
    PluginJournal,
    RoomHandoff,
    async_rollout,
    choices,
)
from custom_components.brilliant_mqtt.plugin_manifest import parse_manifest
from custom_components.brilliant_mqtt.plugin_registry import adapter_for
from custom_components.brilliant_mqtt.shell import RunResult
from tests.fakes import FakeShell
from tests.test_config_flow import _FINGERPRINT
from tests.test_plugin_manifest import encoded, policy
from tests.test_plugin_staging import _FILES, _bundle, _reviewed
from tests.test_provisioning_journal import _install_real_store
from tests.test_room_relay import Peer, receive
from tools.kiosk_renderer import INPUT, frame


class MailboxShell(FakeShell):
    def __init__(self, service: Any) -> None:
        super().__init__()
        self.service = service

    def destination(self, remote: str) -> Path:
        return Path(self.service.root) / Path(remote).relative_to(kiosk_adapter._ROOT)

    async def put_dir(self, local_dir: str, remote_dir: str) -> None:
        await asyncio.to_thread(shutil.copytree, local_dir, self.destination(remote_dir))

    async def put_bytes(self, data: bytes, remote_path: str, mode: int) -> None:
        assert mode == 0o600
        await asyncio.to_thread(self.destination(remote_path).write_bytes, data)

    async def run(self, command: str) -> RunResult:
        args = command.split(f"&& {kiosk_adapter._HELPER} ")[1].split()
        response = await asyncio.to_thread(self.service.command, *args)
        if args == ["probe"]:
            response.update(architecture="armv7l", python="3.10")
        if args[0] == "submit":
            await asyncio.to_thread(self.service.tick)
        return RunResult(0, json.dumps(response), "")


def make_service(root: Path, monkeypatch: pytest.MonkeyPatch, catalog: PluginCatalog) -> Any:
    repo = Path(__file__).resolve().parents[2]
    monkeypatch.syspath_prepend(str(repo / "src"))
    fixtures = runpy.run_path(str(repo / "tests/test_kiosk_helper.py"))
    clock = fixtures["Clock"]()
    monkeypatch.setattr(fixtures["kiosk_helper"], "time", clock)
    panel = fixtures["Panel"](clock)
    panel.live = replace(panel.live, firmware_profile="fake_firmware")
    inventory = {item.path: (item.size_bytes, item.sha256) for item in _FILES}
    releases = {
        (panel.live.panel_id, panel.live.firmware_profile, item.manifest_sha256): fixtures[
            "Release"
        ](item.manifest_sha256, item.artifact.sha256, item.version, inventory)
        for item in catalog.manifests
    }
    review = kiosk_adapter.Review(
        "a" * 64,
        panel.live.firmware_profile,
        "armv7l",
        frozenset(item.manifest_sha256 for item in catalog.manifests),
    )
    monkeypatch.setattr(kiosk_adapter, "_REVIEWS", {panel.live.panel_id: review})
    return fixtures["KioskService"](root, fixtures["KioskHelper"](root, panel, releases))


async def test_panel_and_ha_agree_through_remove_then_purge(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _install_real_store(hass, monkeypatch, tmp_path)
    artifact = _bundle()
    document = json.loads(_reviewed(artifact).raw)
    document["id"] = document["runtime"]["adapter"] = "ha_kiosk"
    document["ownership"]["topics"] = ["plugins/ha_kiosk"]
    contract = policy(adapters=frozenset({"ha_kiosk"}))
    first = parse_manifest(encoded(document), contract)
    document["version"] = "1.3.0"
    second = parse_manifest(encoded(document), contract)
    catalog = PluginCatalog(1, (first, second))
    service = await asyncio.to_thread(make_service, tmp_path, monkeypatch, catalog)
    adapter = adapter_for("ha_kiosk", "ha_kiosk", MailboxShell(service))
    journal = PluginJournal(hass, "pilot")
    fetch = AsyncMock(return_value=artifact)
    for action in ("install", "update", "rollback", "disable", "enable", "remove", "purge"):
        before = await journal.load()
        operation = next(item for item in choices(catalog, before) if item.action == action)
        host, screen = Peer(), Peer()
        handoff = (
            RoomHandoff("/lovelace/0", (host.open, screen.open), lambda: True)
            if operation.target
            else None
        )

        async def acknowledge(host: Peer, screen: Peer) -> None:
            await host.ready.wait()
            packet = frame(1, b"\0\0\0\xff" * (720 * 1280))
            host.peer.sendall(packet)
            assert await receive(screen, len(packet)) == packet
            screen.peer.sendall(INPUT.pack(b"BIN1", 1, 0, 0, 0))

        ack = asyncio.create_task(acknowledge(host, screen)) if handoff else None
        try:
            after = await async_rollout(
                journal,
                adapter,
                operation,
                catalog,
                _FILES,
                fetch,
                lambda: True,
                fingerprint=_FINGERPRINT,
                handoff=handoff,
            )
            if handoff and ack:
                await ack
                assert host.expected and host.expected.manifest_sha256 == after.current
                assert host.expected.generation == after.generation > before.generation
                assert host.expected.transaction_id == after.transaction_id
                if action == "rollback":
                    assert after.current == first.manifest_sha256
        finally:
            if ack:
                ack.cancel()
                await asyncio.gather(ack, return_exceptions=True)
            if handoff and handoff.relay:
                handoff.relay.close()
                await handoff.relay.wait_closed()
            host.close()
            screen.close()
        assert not after.pending and not after.cleanup_pending
        assert after == await PluginJournal(hass, "pilot").load()
        assert after.active == service.helper.fw.running
        assert service.helper.fw.stock_ready() == (not after.active)
    assert service.helper.fw.events[-1] == "purge"
    assert fetch.await_count == 4
