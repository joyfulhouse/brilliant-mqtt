"""Offline managed lifecycle against a journal and a simulated independent helper."""

import asyncio
import json
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from homeassistant.core import HomeAssistant

from custom_components.brilliant_mqtt.plugin_catalog import PluginCatalog
from custom_components.brilliant_mqtt.plugin_lifecycle import (
    PluginError,
    PluginJournal,
    PluginOperation,
    PluginState,
    async_rollout,
    choices,
)
from custom_components.brilliant_mqtt.plugin_manifest import parse_manifest
from tests.test_plugin_manifest import encoded, policy
from tests.test_plugin_staging import _FILES, _PAYLOAD, _bundle, _reviewed
from tests.test_provisioning_journal import _install_real_store


@pytest.fixture(autouse=True)
def durable_journal(hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _install_real_store(hass, monkeypatch, tmp_path)


class Helper:
    def __init__(self) -> None:
        self.live: dict[str, Any] = {
            "panel_id": "hall",
            "architecture": "armv7l",
            "python": "3.10",
            "firmware_profile": "fake_firmware",
            "boot_id": "boot-1",
            "owner": "stock",
            "manifest_sha256": "",
            "generation": 0,
            "eligible": True,
        }
        self.calls: list[dict[str, object]] = []
        self.reply: dict[str, object] = {}
        self.interrupt = False
        self.fallback = False

    async def probe(self, panel_id: str) -> dict[str, object]:
        assert panel_id == "hall"
        return self.live.copy()

    async def apply(self, request: dict[str, object], tree: Path | None) -> dict[str, object]:
        self.calls.append(request)
        assert request["generation"] == self.live["generation"]
        assert request["previous_manifest_sha256"] == self.live["manifest_sha256"]
        if request["manifest_sha256"]:
            assert tree is not None
            assert await asyncio.to_thread((tree / "bin/demo").read_bytes) == _PAYLOAD
        else:
            assert tree is None
        active = "" if self.fallback else request["manifest_sha256"]
        self.live.update(
            generation=self.live["generation"] + 1,
            manifest_sha256=active,
            owner="brilliant-mqtt" if active else "stock",
        )
        if self.interrupt:
            raise asyncio.CancelledError
        return {
            **self.live,
            "transaction_id": request["transaction_id"],
            "healthy": True,
            "cleanup_complete": True,
            "recovered": self.fallback,
            **self.reply,
        }


class Rig:
    def __init__(self, hass: HomeAssistant) -> None:
        self.journal = PluginJournal(hass, "hall")
        self.helper = Helper()
        bundle = _bundle()
        self.fetch = AsyncMock(return_value=bundle)
        self.first = _reviewed(bundle)
        document = json.loads(self.first.raw)
        document["version"] = "1.3.0"
        self.second = parse_manifest(encoded(document), policy())
        self.catalog: PluginCatalog | None = PluginCatalog(1, (self.first, self.second))
        self.authorized = True

    async def run(self, action: str, **changes: Any) -> PluginState:
        state = await self.journal.load()
        operation = next(item for item in choices(self.catalog, state) if item.action == action)
        return await self.execute(replace(operation, **changes))

    async def execute(self, operation: PluginOperation) -> PluginState:
        return await async_rollout(
            self.journal,
            self.helper,
            operation,
            self.catalog,
            _FILES,
            self.fetch,
            lambda: self.authorized,
            fingerprint="offline",
        )


async def test_install_update_rollback_disable_enable_remove_purge(hass: HomeAssistant) -> None:
    rig = Rig(hass)
    installed = await rig.run("install")
    assert installed.active and installed.current == rig.first.manifest_sha256
    assert installed == await PluginJournal(hass, "hall").load()
    updated = await rig.run("update")
    assert updated.previous == installed.current
    assert updated.current == rig.second.manifest_sha256
    restored = await rig.run("rollback")
    assert restored.current == installed.current and restored.previous == updated.current
    disabled = await rig.run("disable")
    assert not disabled.active and disabled.current == installed.current
    assert (await rig.run("enable")).active
    removed = await rig.run("remove")
    assert not removed.active and not removed.current and not removed.blocks_core
    assert not (await rig.run("purge")).plugin_id
    assert len({call["transaction_id"] for call in rig.helper.calls}) == 7
    assert rig.fetch.await_count == 4


async def test_unverified_owner_only_accepts_stock_recovery(hass: HomeAssistant) -> None:
    rig = Rig(hass)
    rig.helper.live.update(owner="repair_required")
    with pytest.raises(PluginError):
        await rig.run("install")
    rig.helper.live.update(owner="stock")
    await rig.run("install")
    await rig.run("update")
    rig.helper.live.update(owner="repair_required", manifest_sha256="")
    for action in ("rollback", "disable", "remove", "purge"):
        with pytest.raises(PluginError):
            await rig.run(action)
    assert len(rig.helper.calls) == 2
    rig.helper.live.update(eligible=False)
    recovered = await rig.run("recover")
    assert not recovered.active and recovered.recovered
    assert rig.helper.calls[-1]["manifest_sha256"] == ""
    rig.helper.live.update(owner="repair_required", eligible=True)
    with pytest.raises(PluginError):
        await rig.run("enable")
    rig.helper.live.update(manifest_sha256=rig.second.manifest_sha256)
    with pytest.raises(PluginError):
        await rig.run("recover")
    assert len(rig.helper.calls) == 3


async def test_repair_required_never_counts_as_restored(hass: HomeAssistant) -> None:
    rig = Rig(hass)
    await rig.run("install")
    rig.helper.live.update(owner="repair_required", manifest_sha256="", eligible=False)
    rig.helper.reply = {"owner": "repair_required"}
    with pytest.raises(PluginError):
        await rig.run("recover")
    assert (await rig.journal.load()).pending == "recover"


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("panel_id", "other"),
        ("firmware_profile", "unknown"),
        ("architecture", "x86"),
        ("python", "3.14"),
        ("generation", True),
        ("owner", "standalone"),
        ("eligible", 1),
        ("boot_id", ""),
    ],
)
async def test_preflight_fails_closed(hass: HomeAssistant, key: str, value: object) -> None:
    rig = Rig(hass)
    rig.helper.live[key] = value
    with pytest.raises(PluginError):
        await rig.run("install")
    assert not rig.helper.calls and not (await rig.journal.load()).blocks_core


async def test_consent_and_exact_release_required(hass: HomeAssistant) -> None:
    rig = Rig(hass)
    assert not choices(None, await rig.journal.load())
    rig.authorized = False
    with pytest.raises(PluginError):
        await rig.run("install")
    rig.authorized = True
    with pytest.raises(PluginError):
        await rig.run("install", target="a" * 64)
    rig.fetch.return_value = b"tampered"
    with pytest.raises(PluginError):
        await rig.run("install")
    assert not rig.helper.calls


async def test_cancelled_activation_requires_stock_recovery_even_without_catalog(
    hass: HomeAssistant,
) -> None:
    rig = Rig(hass)
    rig.helper.interrupt = True
    with pytest.raises(asyncio.CancelledError):
        await rig.run("install")
    pending = await PluginJournal(hass, "hall").load()
    assert pending.pending and pending.blocks_core
    rig.catalog = None
    rig.helper.live.update(boot_id="boot-2", eligible=False)
    rig.helper.interrupt = False
    assert [item.action for item in choices(None, pending)] == ["recover"]
    state = await rig.run("recover")
    assert not state.active and not state.pending
    assert not (await rig.run("remove")).blocks_core


@pytest.mark.parametrize(
    "reply",
    [
        {"transaction_id": "other"},
        {"healthy": 1},
        {"generation": 0},
        {"owner": "stock"},
        {"boot_id": "different"},
        {"manifest_sha256": "f" * 64},
    ],
)
async def test_ambiguous_reply_preserves_recovery_evidence(
    hass: HomeAssistant, reply: dict[str, object]
) -> None:
    rig = Rig(hass)
    rig.helper.reply = reply
    with pytest.raises(PluginError):
        await rig.run("install")
    assert (await rig.journal.load()).pending


async def test_fallback_and_cleanup_debt(hass: HomeAssistant) -> None:
    rig = Rig(hass)
    first = await rig.run("install")
    rig.helper.fallback = True
    result = await rig.run("update")
    assert not result.active and result.current == first.current and result.recovered
    rig.helper.fallback = False
    rig.helper.reply = {"cleanup_complete": False}
    with pytest.raises(PluginError):
        await rig.run("remove")
    assert (await rig.journal.load()).blocks_core
    rig.helper.reply = {}
    recovered = await rig.run("recover")
    assert recovered.cleanup_pending
    assert {item.action for item in choices(rig.catalog, recovered)} == {"remove", "purge"}
    assert not (await rig.run("remove")).cleanup_pending


async def test_ota_requires_stock_recovery_and_explicit_new_consent(hass: HomeAssistant) -> None:
    rig = Rig(hass)
    await rig.run("install")
    await rig.run("disable")
    rig.helper.live.update(boot_id="new-boot", generation=3, firmware_profile="unknown")
    with pytest.raises(PluginError):
        await rig.run("enable")
    assert len(rig.helper.calls) == 2
    rig.helper.live.update(firmware_profile="fake_firmware")
    with pytest.raises(PluginError):
        await rig.run("enable")
    assert not (await rig.run("recover")).active
    assert (await rig.run("enable")).active
