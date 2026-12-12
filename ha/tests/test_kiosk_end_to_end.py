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
from custom_components.brilliant_mqtt.plugin_lifecycle import PluginJournal, async_rollout, choices
from custom_components.brilliant_mqtt.plugin_manifest import parse_manifest
from custom_components.brilliant_mqtt.plugin_registry import adapter_for
from custom_components.brilliant_mqtt.shell import RunResult
from tests.fakes import FakeShell
from tests.test_plugin_manifest import encoded, policy
from tests.test_plugin_staging import _FILES, _bundle, _reviewed
from tests.test_provisioning_journal import _install_real_store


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
        after = await async_rollout(
            journal, adapter, operation, catalog, _FILES, fetch, lambda: True, fingerprint="offline"
        )
        assert not after.pending and not after.cleanup_pending
        assert after == await PluginJournal(hass, "pilot").load()
        assert after.active == service.helper.fw.running
        assert service.helper.fw.stock_ready() == (not after.active)
    assert service.helper.fw.events[-1] == "purge"
    assert fetch.await_count == 4
