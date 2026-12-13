"""Execute the real capture, proof and no-replace move on disposable files only."""

from __future__ import annotations

import hashlib
import json
import os
import stat
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError

from custom_components.brilliant_mqtt import capture_proof, panel_ops
from custom_components.brilliant_mqtt.agent_payload import bundle_manifest
from custom_components.brilliant_mqtt.const import CONF_COMPONENTS
from custom_components.brilliant_mqtt.manager import async_core_code_policy
from custom_components.brilliant_mqtt.release_identity import ReleaseIdentity
from tests.canary_rehearsal import RehearsalShell
from tests.test_manager import _fleet_panel_manager

_CURRENT = "c" * 32
_HISTORICAL = "b" * 32
_AUDIT = "d" * 32


def _sha(source: Path) -> str:
    return hashlib.sha256(source.read_bytes()).hexdigest()


def _install(shell: RehearsalShell, version: str, ordinal: int, deployment: str) -> str:
    root = shell.panel
    (root / "VERSION").write_text(version)
    (root / "vendor/original.py").write_text(f"version = {version!r}\n")
    env = shell.root / "etc/brilliant-mqtt.env"
    env.write_text(
        'BRILLIANT_PANEL="office"\nMQTT_PASSWORD="fixture-secret"\n'
        f"BRILLIANT_DEPLOYMENT_ID={deployment}\n"
    )
    template = Path(__file__).parents[2] / "deploy/brilliant-mqtt.service"
    (shell.units / template.name).write_bytes(template.read_bytes())
    digest = bundle_manifest.code_digest(root, "bridge")
    assert digest
    identity = ReleaseIdentity(version, ordinal, digest, deployment, "legacy_fixed")
    bundle_manifest.private_record(root, "bridge", identity.as_dict())
    return digest


@pytest.fixture
async def image(tmp_path: Path) -> tuple[RehearsalShell, dict[str, str]]:
    shell = RehearsalShell(tmp_path)
    shell.install()
    historical = _install(shell, "0.11.4", 6, _HISTORICAL)
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    assert snapshot.baseline
    identifier = snapshot.baseline.identifier
    folder = shell.panel / ".rollback" / identifier
    current = _install(shell, "0.17.1", 13, _CURRENT)
    return shell, {
        "capture_id": identifier,
        "archive_sha256": _sha(folder / "baseline.tar"),
        "manifest_sha256": _sha(folder / "complete.json"),
        "historical_bridge_sha256": historical,
        "current_bridge_sha256": current,
        "deployment_id": _CURRENT,
        "historical_deployment_id": _HISTORICAL,
        "panel": "office",
        "audit": _AUDIT,
    }


async def _execute(shell: RehearsalShell, data: dict[str, str], mode: str) -> str:
    command = await capture_proof.command(mode, data)
    assert "fixture-secret" not in command
    result = await shell.run(command)
    assert not result.stderr and result.exit_status == 0
    return result.stdout.strip()


async def test_move_preserves_every_inode_and_survives_uninstall(
    hass: HomeAssistant,
    image: tuple[RehearsalShell, dict[str, str]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shell, data = image
    source = shell.panel / ".rollback" / data["capture_id"]
    target = shell.panel.parent / "brilliant-mqtt-preserved" / data["capture_id"]
    before = {path.name: (path.stat().st_ino, _sha(path)) for path in source.iterdir()}
    _, manager = _fleet_panel_manager(
        hass, panel_overrides={CONF_COMPONENTS: {"bridge": True, "hue_ca": True}}
    )
    mirror = AsyncMock(side_effect=panel_ops.PanelOpError("stop_after_inspect"))
    hue = AsyncMock(return_value=None)
    monkeypatch.setattr(panel_ops, "inspect_ha_mirror", mirror)
    monkeypatch.setattr(manager, "_relay_hue_ca", hue)
    monkeypatch.setattr(manager, "_connect_for_repair", AsyncMock(return_value=shell))
    admit = Mock(side_effect=panel_ops.PanelOpError("stop_before_admission"))
    monkeypatch.setattr(panel_ops, "release_transaction", admit)
    assert await _execute(shell, data, "preflight") == "eligible"
    assert source.exists() and not target.parent.exists()
    assert await panel_ops.baseline_retained(shell)
    with pytest.raises(HomeAssistantError):
        await manager.async_update_agent()
    admit.assert_not_called()
    assert manager.update_status["stage"] == "admission"
    assert manager.update_status["error"] == "baseline_admission_occupied"
    assert await async_core_code_policy(hass, shell, "office") == "frozen"
    await manager._async_retire_legacy_ha_mirror_on_shell(shell)
    await manager._relay_selected_components(shell, context="repair", version="0.17.1")
    mirror.assert_not_awaited()
    hue.assert_not_awaited()
    assert await _execute(shell, data, "isolate") == "isolated"
    assert await _execute(shell, data, "verify_only") == "verified"
    assert await _execute(shell, data, "isolate") == "capture_inventory_conflict"
    assert not source.exists() and not await panel_ops.baseline_retained(shell)
    with pytest.raises(HomeAssistantError):
        await manager.async_update_agent()
    admit.assert_called_once()
    assert await async_core_code_policy(hass, shell, "office") == "bootstrap"
    with pytest.raises(panel_ops.PanelOpError, match="stop_after_inspect"):
        await manager._async_retire_legacy_ha_mirror_on_shell(shell)
    await manager._relay_selected_components(shell, context="repair", version="0.17.1")
    mirror.assert_awaited_once()
    hue.assert_awaited_once()
    await panel_ops.uninstall(shell)
    assert not shell.panel.exists()
    assert {path.name: (path.stat().st_ino, _sha(path)) for path in target.iterdir()} == before
    assert (
        stat.S_IMODE(target.parent.stat().st_mode) == stat.S_IMODE(target.stat().st_mode) == 0o700
    )
    assert all(stat.S_IMODE(path.stat().st_mode) == 0o600 for path in target.iterdir())


async def test_verify_only_requires_the_exact_destination_and_empty_source(
    image: tuple[RehearsalShell, dict[str, str]],
) -> None:
    shell, data = image
    source = shell.panel / ".rollback" / data["capture_id"]
    target = shell.panel.parent / "brilliant-mqtt-preserved" / data["capture_id"]
    assert await _execute(shell, data, "verify_only") == "capture_inventory_conflict"
    assert source.exists() and not target.parent.exists()
    assert await _execute(shell, data, "isolate") == "isolated"
    assert (
        await _execute(shell, {**data, "archive_sha256": "0" * 64}, "verify_only")
        == "capture_proof_failed"
    )
    source.mkdir(mode=0o700)
    (source / "complete.json").touch()
    assert await _execute(shell, data, "verify_only") == "capture_inventory_conflict"
    assert target.is_dir() and await panel_ops.baseline_retained(shell)


@pytest.mark.parametrize(
    "change",
    [
        "mode",
        "linked",
        "pin",
        "restore",
        "extra",
        "target",
        "audit",
        "debris",
        "parent",
        "compressed",
        "digest",
        "slug",
        "historical_deployment",
        "version",
        "ordinal",
        "roots",
        "identity",
        "current",
    ],
)
async def test_ambiguous_capture_never_moves(
    image: tuple[RehearsalShell, dict[str, str]], change: str
) -> None:
    shell, data = image
    folder = shell.panel / ".rollback" / data["capture_id"]
    marker = folder / "complete.json"
    archive = folder / "baseline.tar"
    vault = shell.panel.parent / "brilliant-mqtt-preserved"
    if change == "mode":
        archive.chmod(0o644)
    elif change == "linked":
        os.link(marker, shell.root / "linked")
    elif change == "pin":
        release = shell.panel / "releases/other"
        release.mkdir(parents=True)
        (release / ".rollback-retained").write_text(data["capture_id"])
    elif change == "restore":
        (shell.panel / ("app.restore-" + data["capture_id"])).mkdir()
    elif change == "extra":
        (folder / "restore.tmp").mkdir()
    elif change == "target":
        (vault / data["capture_id"]).mkdir(parents=True, mode=0o700)
        vault.chmod(0o700)
    elif change == "parent":
        vault.symlink_to(shell.root)
    elif change == "audit":
        (shell.panel / ".release-identities" / f"auto-admit-{_AUDIT}.json").touch()
    elif change == "debris":
        (folder.parent / ("." + data["capture_id"] + ".finalizing")).mkdir()
    elif change == "slug":
        data["panel"] = "other"
    elif change == "historical_deployment":
        data["historical_deployment_id"] = "e" * 32
    elif change == "current":
        (shell.panel / "vendor/original.py").write_text("changed")
    else:
        manifest = json.loads(marker.read_bytes())
        if change == "roots":
            manifest["roots"].append("/var/extra")
        elif change == "compressed":
            archive.write_bytes(b"not an archive")
            manifest["archive_digest"] = data["archive_sha256"] = _sha(archive)
        elif change == "digest":
            archive.write_bytes(b"changed")
        elif change == "identity":
            manifest["identities"]["bridge"]["digest"] = data["current_bridge_sha256"]
        elif change == "ordinal":
            manifest["identities"]["bridge"]["release_ordinal"] = 7
        else:
            manifest["identities"]["bridge"]["version"] = "0.17.1"
        marker.write_text(json.dumps(manifest, sort_keys=True, separators=(",", ":")))
        data["manifest_sha256"] = _sha(marker)
    result = await _execute(shell, data, "isolate")
    assert result in capture_proof.REFUSALS
    assert marker.exists() and archive.exists()
    assert not (vault / data["capture_id"] / "complete.json").exists()


@pytest.mark.parametrize("fault", ["unsupported", "race", "exists", "filesystem"])
async def test_no_replace_boundary(
    image: tuple[RehearsalShell, dict[str, str]], fault: str
) -> None:
    shell, data = image
    command = await capture_proof.command("isolate", data)
    if fault == "unsupported":
        command = command.replace("use_errno=True).renameat2", "use_errno=True).unavailable")
    elif fault == "race":
        command = command.replace(
            "        live()", "        live()\n        (rollback / 'second').mkdir()"
        )
    elif fault == "exists":
        command = command.replace(
            "            name = identifier.encode",
            "            (vault / identifier).mkdir()\n            name = identifier.encode",
        )
    else:
        command = command.replace("if rename(source_fd, name, dest_fd, name, 1)", "if -1")
    result = await shell.run(command)
    assert (
        result.stdout.strip()
        == {
            "unsupported": "renameat2_unavailable",
            "race": "capture_inventory_conflict",
            "exists": "capture_move_refused",
            "filesystem": "capture_move_refused",
        }[fault]
    )
    assert await panel_ops.baseline_retained(shell)
