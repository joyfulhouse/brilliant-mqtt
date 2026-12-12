"""Per-panel render plans are data, never authorization to replace stock UI."""

import asyncio
import hashlib
import json
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock, patch

import pytest
from homeassistant.components import mqtt
from homeassistant.core import HomeAssistant
from homeassistant.data_entry_flow import FlowResultType
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.brilliant_mqtt import (
    fleet_manager,
    kiosk_adapter,
    plugin_bundled,
    plugin_registry,
)
from custom_components.brilliant_mqtt.entry_data import PanelConfig
from custom_components.brilliant_mqtt.fleet_manager import FleetManager
from custom_components.brilliant_mqtt.plugin_catalog import PluginCatalog
from custom_components.brilliant_mqtt.plugin_dashboard import (
    ASSIGNMENTS,
    assignment_for,
    dashboard_path,
)
from custom_components.brilliant_mqtt.plugin_lifecycle import PluginError, PluginJournal, choices
from custom_components.brilliant_mqtt.plugin_manifest import Replacement, UnitTopology
from custom_components.brilliant_mqtt.room_relay import RoomBinding, RoomStream
from tests import test_kiosk_end_to_end as mailbox
from tests.test_config_flow import (
    _FINGERPRINT,
    _OTHER_FINGERPRINT,
    _OTHER_PUBLIC_KEY,
    _drain_progress,
    _fleet_entry,
    _start_fleet_options_step,
    _subentry,
)
from tests.test_plugin_catalog import catalog_document
from tests.test_plugin_flow import plugin_form
from tests.test_plugin_manifest import encoded, manifest_document, policy
from tests.test_provisioning_journal import _install_real_store
from tests.test_room_relay import Peer, receive
from tools.build_kiosk_client import bundle
from tools.kiosk_renderer import INPUT, Assignment, frame


@pytest.mark.parametrize(
    "path", ["/room-panel/office", "/lovelace/0", "/dashboard-wall/main_floor"]
)
def test_dashboard_path(path: str) -> None:
    assert dashboard_path(path) == path
    assert (
        Assignment.parse(
            dict(panel="hall", path=path, css_width=360, css_height=640, device_scale_factor=2)
        ).path
        == path
    )


@pytest.mark.parametrize(
    "value",
    [
        None,
        False,
        4,
        "",
        "/",
        "dashboard-wall/0",
        "/api/states",
        "/lovelace",
        "/dashboard-wall",
        "/developer-tools/action",
        "/media-browser",
        "/shopping-list",
        "/lovelace/-view",
        "/dash--room/1",
        "/auth/authorize",
        "https://host/dashboard-wall/0",
        "//host/dashboard-wall",
        "/dashboard-wall/../view",
        "/lovelace/0?",
        "/lovelace/0#",
        "/lovelace/0?auth=private",
        "/dashboard-wall/#token",
        "/dashboard-wall/user:pass@host",
        "/dashboard-wall//x",
        "/dashboard-wall/.",
        "/dashboard-wall/0/",
        "/dashboard-wall/%2f",
        "/dashboard-wall/%252F",
        "/dashboard-wall/\\host",
        "/dashboard-wall/0\n",
        " /dashboard-wall/0",
        "/dashboard-wall/" + "x" * 256,
    ],
)
def test_dashboard_paths_reject_ambiguous_input(value: object) -> None:
    with pytest.raises(ValueError, match="^invalid_dashboard_path$"):
        dashboard_path(value)


async def dashboard_form(hass: HomeAssistant, entry: MockConfigEntry, key: str) -> str:
    configure = hass.config_entries.options.async_configure
    advanced = await _start_fleet_options_step(hass, entry, "advanced")
    flow_id = str(advanced["flow_id"])
    select = await configure(flow_id, {"next_step_id": "dashboard_panel"})
    assert select["step_id"] == "dashboard_panel"
    form = await configure(flow_id, {"panel": key})
    assert form["step_id"] == "dashboard_assignment"
    return flow_id


async def test_save_change_clear_one_physical_panel_without_takeover(hass: HomeAssistant) -> None:
    hall = _subentry(slug="hall", subentry_id="hall-id")
    bedroom = _subentry(
        slug="bedroom",
        subentry_id="bedroom-id",
        priority=2,
        fingerprint=_OTHER_FINGERPRINT,
        public_key=_OTHER_PUBLIC_KEY,
    )
    entry = _fleet_entry(hass, hall, bedroom)
    hass.config_entries.async_update_entry(entry, options={"auto_repair": False})
    configure = hass.config_entries.options.async_configure
    with (
        patch.object(fleet_manager, "AsyncsshShell") as shell,
        patch.object(plugin_registry, "fetch_artifact") as fetch,
    ):
        flow = await dashboard_form(hass, entry, hall.subentry_id)
        invalid = await configure(flow, {"path": "/lovelace/0?secret=private"})
        assert invalid["errors"] == {"path": "invalid_dashboard_path"}
        assert "private" not in repr(invalid) and ASSIGNMENTS not in entry.options
        saved = await configure(flow, {"path": "/dashboard-wall/overview"})
        assert saved["type"] is FlowResultType.CREATE_ENTRY
        assert not entry.options.get("plugins_enabled") and entry.options["auto_repair"] is False
        assert assignment_for(entry, bedroom.subentry_id) is None
        assignment = assignment_for(entry, hall.subentry_id)
        assert assignment and not assignment.manifest_sha256
        fixture = Path(__file__).parent / "fixtures/kiosk_renderer_hall.json"
        assert assignment.renderer_config() == json.loads(
            await asyncio.to_thread(fixture.read_text)
        )
        assert set(entry.options[ASSIGNMENTS][hall.subentry_id]) == {
            "panel",
            "fingerprint",
            "path",
            "manifest_sha256",
        }
        for key, path in ((bedroom.subentry_id, "/lovelace/0"), (hall.subentry_id, "/lovelace/1")):
            flow = await dashboard_form(hass, entry, key)
            await configure(flow, {"path": path})
            updated = assignment_for(entry, key)
            assert updated and updated.path == path
        flow = await dashboard_form(hass, entry, hall.subentry_id)
        await configure(flow, {"clear": True})
        assert assignment_for(entry, hall.subentry_id) is None
        assert assignment_for(entry, bedroom.subentry_id) is not None
        shell.assert_not_called()
        fetch.assert_not_called()


async def test_rebind_and_stale_assignment_do_not_follow_slug(hass: HomeAssistant) -> None:
    hall = _subentry(slug="hall")
    entry = _fleet_entry(hass, hall)
    flow = await dashboard_form(hass, entry, hall.subentry_id)
    hass.config_entries.async_update_entry(
        entry,
        options={
            ASSIGNMENTS: {
                hall.subentry_id: {
                    "panel": "hall",
                    "fingerprint": _OTHER_FINGERPRINT,
                    "path": "/lovelace/0",
                    "manifest_sha256": "",
                }
            }
        },
    )
    assert assignment_for(entry, hall.subentry_id) is None
    stale = await hass.config_entries.options.async_configure(flow, {"path": "/lovelace/1"})
    assert stale["reason"] == "parent_changed"
    assert assignment_for(entry, hall.subentry_id) is None


async def test_duplicate_device_and_empty_fleet_have_no_selectable_target(
    hass: HomeAssistant,
) -> None:
    first = _subentry(slug="hall", subentry_id="hall-id")
    duplicate = _subentry(slug="bedroom", subentry_id="bedroom-id", priority=2)
    entry = _fleet_entry(hass, first, duplicate)
    advanced = await _start_fleet_options_step(hass, entry, "advanced")
    refused = await hass.config_entries.options.async_configure(
        advanced["flow_id"], {"next_step_id": "dashboard_panel"}
    )
    assert refused["reason"] == "dashboard_no_panels"


@pytest.mark.parametrize(
    "changes",
    [{"path": "//host/view"}, {"manifest_sha256": "bad"}, {"origin": "https://example.invalid"}],
)
async def test_invalid_stored_plan_not_exported(
    hass: HomeAssistant, changes: dict[str, str]
) -> None:
    hall = _subentry(slug="hall")
    entry = _fleet_entry(hass, hall)
    record = {
        "panel": "hall",
        "fingerprint": _FINGERPRINT,
        "path": "/lovelace/0",
        "manifest_sha256": "",
        **changes,
    }
    hass.config_entries.async_update_entry(entry, options={ASSIGNMENTS: {hall.subentry_id: record}})
    assert assignment_for(entry, hall.subentry_id) is None


@pytest.fixture
def kiosk_bundle(monkeypatch: pytest.MonkeyPatch) -> tuple[PluginCatalog, bytes, dict[str, Any]]:
    entrypoint = "bin/ha-kiosk-client"
    blob, receipt = bundle(Path(__file__).resolve().parents[2] / "src/brilliant_kiosk_client")
    sha = hashlib.sha256(blob).hexdigest()
    target = Replacement("stock_touchscreen", "systemd", "switch_ui_app.service", "stock_ui_v1")
    document = manifest_document()
    document.update(id="ha_kiosk", version="0.1.0", replaces=[asdict(target)])
    document["artifact"].update(
        sha256=sha,
        size_bytes=len(blob),
        unpacked_bytes_max=sum(item["size_bytes"] for item in receipt["files"]),
        files_max=len(receipt["files"]),
        url="https://example.invalid/brilliant-ha-kiosk-client-0.1.0.tar.gz",
    )
    document["runtime"].update(adapter="ha_kiosk", entrypoint=entrypoint)
    document["capabilities"].update(display_takeover=True, hardware=["display", "touchscreen"])
    document["capabilities"]["ha"]["layout"] = "configured_dashboard"
    document["ownership"].update(surfaces=["screen_power", "gestures"], topics=["plugins/ha_kiosk"])
    raw = encoded(document)
    catalog = catalog_document(raw)
    catalog["entries"][0].update(
        id="ha_kiosk",
        version="0.1.0",
        minimum_safe_version="0.1.0",
        artifact_size_bytes=len(blob),
        artifact_sha256=sha,
    )
    pin = hashlib.sha256(raw).hexdigest()
    monkeypatch.setattr(
        plugin_bundled,
        "BUNDLED_POLICY",
        policy(
            replacement_allowlist=frozenset({target}),
            topology=(UnitTopology(target.identity),),
            adapters=frozenset({"ha_kiosk"}),
        ),
    )
    monkeypatch.setattr(plugin_bundled, "BUNDLED_CATALOG", encoded(catalog))
    monkeypatch.setattr(plugin_bundled, "BUNDLED_MANIFESTS", {pin: raw})
    monkeypatch.setattr(plugin_bundled, "KIOSK_INVENTORIES", {pin: encoded(receipt)})
    return plugin_bundled.load_catalog(), blob, receipt


@pytest.mark.parametrize(
    "defect", ["digest", "size", "mode", "path", "duplicate", "fingerprint", "architecture"]
)
def test_client_receipt_and_panel_must_match(
    kiosk_bundle: tuple[PluginCatalog, bytes, dict[str, Any]],
    monkeypatch: pytest.MonkeyPatch,
    defect: str,
) -> None:
    catalog, _, receipt = kiosk_bundle
    pin = catalog.manifests[0].manifest_sha256
    panel = PanelConfig.from_subentry(_subentry(slug="hall"))
    assert plugin_registry.kiosk_clients(catalog, panel) == {}
    review = kiosk_adapter.Review(
        "a" * 64, "fake_firmware", "armv7l", frozenset({pin}), _FINGERPRINT
    )
    monkeypatch.setattr(kiosk_adapter, "_REVIEWS", {"hall": review})
    assert pin in plugin_registry.kiosk_clients(catalog, panel)
    if defect == "digest":
        receipt["sha256"] = "b" * 64
    elif defect == "size":
        receipt["size_bytes"] += 1
    elif defect == "mode":
        receipt["files"][0]["mode"] = 0o644
    elif defect == "path":
        receipt["files"][1]["path"] = "../outside"
    elif defect == "duplicate":
        receipt["files"].append(receipt["files"][0])
    elif defect == "fingerprint":
        panel = replace(panel, identity_fingerprint=_OTHER_FINGERPRINT)
    else:
        monkeypatch.setattr(
            kiosk_adapter, "_REVIEWS", {"hall": replace(review, architecture="aarch64")}
        )
    monkeypatch.setattr(plugin_bundled, "KIOSK_INVENTORIES", {pin: encoded(receipt)})
    assert not plugin_registry.kiosk_clients(catalog, panel)


@pytest.mark.parametrize(
    "scenario",
    [
        "disconnect",
        "revoke",
        "restore_denied",
        "no_channels",
        "mismatch",
        "withdrawn",
        "early_revoke",
    ],
)
async def test_dashboard_distribution_requires_confirmed_pin_and_independent_restore(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    kiosk_bundle: tuple[PluginCatalog, bytes, dict[str, Any]],
    scenario: str,
) -> None:
    _install_real_store(hass, monkeypatch, tmp_path)
    catalog, blob, _ = kiosk_bundle
    release = catalog.manifests[0]
    pin = release.manifest_sha256
    monkeypatch.setattr(mailbox, "_FILES", plugin_bundled.kiosk_inventory(release))
    service = await asyncio.to_thread(mailbox.make_service, tmp_path, monkeypatch, catalog)
    firmware = service.helper.fw
    firmware.rescue = scenario != "restore_denied"
    review = kiosk_adapter._REVIEWS["pilot"]
    monkeypatch.setitem(kiosk_adapter._REVIEWS, "pilot", replace(review, fingerprint=_FINGERPRINT))
    subentry = _subentry(slug="pilot", subentry_id="pilot-id")
    panel_id = subentry.subentry_id
    entry = _fleet_entry(hass, subentry)
    configure = hass.config_entries.options.async_configure
    panel_input = {"plugins_enabled": True, "panel": panel_id}
    host, screen = Peer(), Peer()
    rendered = frame(1, b"\0\0\0\xff" * (720 * 1280))
    loop = asyncio.get_running_loop()
    owned = asyncio.Event()
    restored = asyncio.Event()
    start = firmware.start

    def signal_start(release: object, generation: int) -> None:
        start(release, generation)
        loop.call_soon_threadsafe(owned.set)

    monkeypatch.setattr(firmware, "start", signal_start)

    async def panel_open(grant: RoomBinding) -> RoomStream:
        await owned.wait()
        assert firmware.rescue and firmware.generation == grant.generation
        if scenario == "early_revoke":
            manager.revoke_room(panel_id)
        if scenario == "mismatch":
            grant = replace(grant, path="/lovelace/another")
        return await screen.open(grant)

    async def acknowledge() -> None:
        await host.ready.wait()
        host.peer.sendall(rendered)
        assert await receive(screen, len(rendered)) == rendered
        ack = INPUT.pack(b"BIN1", 1, 0, 0, 0)
        screen.peer.sendall(ack)
        assert await receive(host, len(ack)) == ack

    success = scenario in {"disconnect", "revoke", "withdrawn"}
    streams = None if scenario == "no_channels" else (host.open, panel_open)
    ack_task = None
    with (
        patch.object(
            fleet_manager, "AsyncsshShell", return_value=mailbox.MailboxShell(service)
        ) as shell,
        patch.object(plugin_registry, "fetch_artifact", return_value=blob) as fetch,
        patch.object(fleet_manager, "async_core_code_policy", return_value="bootstrap"),
        patch.object(mqtt, "async_subscribe_connection_status", return_value=Mock()),
        patch.object(mqtt, "is_connected", return_value=False),
        patch.object(fleet_manager, "async_purge_stale_discovery_configs", new=AsyncMock()),
    ):
        await configure(await plugin_form(hass, entry), {"plugins_enabled": True})
        blocked = await configure(await plugin_form(hass, entry), panel_input)
        assert blocked["reason"] == "plugin_unavailable"
        flow = await dashboard_form(hass, entry, panel_id)
        saved = await configure(flow, {"path": "/dashboard-wall/overview", "client": pin})
        assert saved["type"] is FlowResultType.CREATE_ENTRY
        plan = assignment_for(entry, panel_id)
        assert plan and plan.manifest_sha256 == pin
        manager = FleetManager(hass, entry, room_streams=streams)
        entry.runtime_data = manager
        restore = manager._async_restore_plugin

        async def signal_restore(*args: Any) -> None:
            await restore(*args)
            restored.set()

        monkeypatch.setattr(manager, "_async_restore_plugin", signal_restore)
        with patch.object(manager, "_async_setup_manager", return_value=True):
            await manager.async_setup()
        try:
            journal = PluginJournal(hass, "pilot")
            install = choices(catalog, await journal.load())[0]
            with pytest.raises(PluginError):
                await manager.async_manage_plugin(
                    panel_id,
                    PanelConfig.from_subentry(subentry),
                    install,
                    dashboard=replace(plan, path="/lovelace/other"),
                    room_consent=True,
                )
            flow = await plugin_form(hass, entry)
            await configure(flow, panel_input)
            confirm = await configure(flow, {"action": f"install:{pin}"})
            details = confirm["description_placeholders"]
            assert details and plan.path in details["details"] and details["pin"] == pin
            shell.assert_not_called()
            fetch.assert_not_called()
            assert not firmware.events
            denied = await configure(flow, {"confirm": True})
            assert denied["errors"] and not shell.called and not host.started
            if success:
                ack_task = asyncio.create_task(acknowledge())
            await configure(flow, {"confirm": True, "share_room": True})
            result = await _drain_progress(hass.config_entries.options, flow)
            if scenario == "no_channels":
                assert result["reason"] == "plugin_failed"
                shell.assert_not_called()
                fetch.assert_not_called()
                assert not (await journal.load()).blocks_core
                return
            fetch.assert_awaited_once_with(hass, release)
            assert "prove_restore" in firmware.events
            if success:
                assert ack_task is not None
                await ack_task
                assert result["reason"] == "plugin_complete"
                committed = await journal.load()
                assert committed.active and firmware.running
                assert (
                    host.expected
                    == screen.expected
                    == RoomBinding(
                        "pilot",
                        _FINGERPRINT,
                        plan.path,
                        pin,
                        committed.generation,
                        committed.transaction_id,
                        committed.boot_id,
                    )
                )
                edit = await dashboard_form(hass, entry, panel_id)
                denied = await configure(edit, {"path": "/lovelace/0", "client": pin})
                assert denied["reason"] == "dashboard_disable_first"
                assert assignment_for(entry, panel_id) == plan
                if scenario == "disconnect":
                    host.peer.close()
                elif scenario == "withdrawn":
                    monkeypatch.setattr(plugin_bundled, "KIOSK_INVENTORIES", {})
                else:
                    manager.revoke_room(panel_id)
            else:
                assert result["reason"] == "plugin_failed"
                assert not host.started and not screen.started
                if scenario == "restore_denied":
                    assert "stop_stock" not in firmware.events
                    await asyncio.wait_for(restored.wait(), 3)
                    assert (await journal.load()).pending == "recover"
                    assert firmware.stock_ready() and not manager._rooms
                    return
            await asyncio.wait_for(restored.wait(), 3)
            state = await journal.load()
            assert not state.active and not state.pending
            assert firmware.stock_ready() and not firmware.running
            assert state.recovered
            assert not manager._rooms
        finally:
            await manager.async_shutdown()
            host.close()
            screen.close()
