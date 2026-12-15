"""Exercise the actual bridge publication command on an isolated filesystem."""

from __future__ import annotations

import json
from pathlib import Path
from uuid import uuid4

import pytest

from custom_components.brilliant_mqtt import panel_ops
from custom_components.brilliant_mqtt.shell import RunResult
from tests.canary_rehearsal import RehearsalShell


class LostReply(RehearsalShell):
    """Lose the reply to whichever operation first makes VERSION visible."""

    publications = 0

    def drop_after_version(self) -> None:
        if not self.publications and (self.panel / "VERSION").read_text().strip() == "0.11.0":
            self.publications += 1
            raise ConnectionResetError("lost acknowledgement")

    async def run(self, command: str) -> RunResult:
        result = await super().run(command)
        self.drop_after_version()
        return result

    async def put_bytes(self, data: bytes, remote_path: str, mode: int) -> None:
        await super().put_bytes(data, remote_path, mode)
        self.drop_after_version()


async def test_lost_publication_reply_keeps_admitted_ordinal_on_disk(payload_dir: Path) -> None:
    shell = LostReply(payload_dir.parent / (payload_dir.name + "-disk"))
    shell.install(release=False)
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    (payload_dir / "VERSION").write_text("0.11.0")
    (payload_dir / "app/brilliant_mqtt/__main__.py").write_text("print(1)")
    async with panel_ops.release_transaction(
        shell, str(payload_dir), panel="test", allow_pre_ordinal_upgrade=True
    ) as admission:
        incumbent = admission.incumbent["bridge"]
        assert incumbent is not None
        with pytest.raises(panel_ops.PanelOpError, match="^bridge_publication_failed$"):
            await panel_ops.deploy_payload(shell, str(payload_dir), "0.11.0")
        assert shell.publications == 1
        assert admission.incumbent["bridge"] == incumbent
        assert (shell.panel / "VERSION").read_bytes() == b"0.11.0"
        assert (shell.panel / "app/brilliant_mqtt/__main__.py").read_text() == "print(1)"
        record = json.loads((shell.panel / ".release-identities/bridge.json").read_bytes())
        assert record["release_ordinal"] == 1
        assert record["digest"] == admission.candidate["bridge"].digest
        assert record["deployment_id"] == incumbent.deployment_id
        assert record["layout"] == "legacy_fixed"
    transaction = uuid4()
    staged = panel_ops.StagedRelease(
        "0.11.0",
        transaction,
        f"/var/brilliant-mqtt/releases/0.11.0--{transaction.hex}",
        ("bridge",),
    )
    await panel_ops.rollback_snapshot(shell, snapshot, staged)
    assert shell.publications == 1
    assert (shell.panel / "VERSION").read_text().strip() == "0.10.2"
    assert (shell.panel / "vendor/original.py").read_text() == "original = True\n"
    assert (await panel_ops._read_release_identities(shell))["bridge"] == incumbent


@pytest.mark.parametrize("field", ["app/brilliant_mqtt/__main__.py", "VERSION", "RELEASE_ORDINAL"])
async def test_staging_change_refuses_before_swap(payload_dir: Path, field: str) -> None:
    class ChangedStaging(RehearsalShell):
        async def run(self, command: str) -> RunResult:
            if "BRILLIANT_BRIDGE_PUBLISH" in command:
                (Path(self.translate(panel_ops._STAGING_DIR)) / field).write_text("42")
            return await super().run(command)

    shell = ChangedStaging(payload_dir.parent / (payload_dir.name + "-disk"))
    shell.install(release=False)
    (payload_dir / "VERSION").write_text("0.11.0")
    async with panel_ops.release_transaction(
        shell, str(payload_dir), panel="test", allow_pre_ordinal_upgrade=True
    ) as admission:
        with pytest.raises(panel_ops.PanelOpError, match="^bridge_publication_failed$"):
            await panel_ops.deploy_payload(shell, str(payload_dir), "0.11.0")
        assert len(shell.bridge_publications) == 1
        assert (await panel_ops._read_release_identities(shell))["bridge"] == admission.incumbent[
            "bridge"
        ]
        assert (shell.panel / "vendor/original.py").is_file()


@pytest.mark.parametrize("committed", [False, True])
async def test_identity_write_error_preserves_matching_files(
    payload_dir: Path, committed: bool
) -> None:
    class StoreFailure(RehearsalShell):
        async def run(self, command: str) -> RunResult:
            if "BRILLIANT_BRIDGE_PUBLISH" in command:
                write = 'private_record(root, "bridge", identity)'
                fault = 'raise OSError("store failed")'
                command = command.replace(
                    write, f"{write}\n        {fault}" if committed else fault
                )
            return await super().run(command)

    shell = StoreFailure(payload_dir.parent / (payload_dir.name + "-disk"))
    shell.install(release=False)
    (payload_dir / "VERSION").write_text("0.11.0")
    async with panel_ops.release_transaction(
        shell, str(payload_dir), panel="test", allow_pre_ordinal_upgrade=True
    ) as admission:
        with pytest.raises(panel_ops.PanelOpError, match="^bridge_publication_failed$"):
            await panel_ops.deploy_payload(shell, str(payload_dir), "0.11.0")
        assert len(shell.bridge_publications) == 1
        observed = (await panel_ops._read_release_identities(shell, probe=True))["bridge"]
        assert observed is not None
        if committed:
            assert observed.digest == admission.candidate["bridge"].digest
            assert observed.release_ordinal == 1
            assert observed.version == "0.11.0"
        else:
            assert observed == admission.incumbent["bridge"]
            assert (shell.panel / "vendor/original.py").is_file()


async def test_bridge_only_publication_preserves_watchdogs(payload_dir: Path) -> None:
    shell = RehearsalShell(payload_dir.parent / (payload_dir.name + "-disk"))
    shell.install(release=False)
    (payload_dir / "VERSION").write_text("0.11.0")
    paths: list[Path] = []
    for component in ("bus_watchdog", "wifi_watchdog"):
        directory = shell.panel / component
        code = directory / f"brilliant_{component}" / "run.py"
        code.parent.mkdir(parents=True)
        code.write_text("original = True")
        version = directory / "VERSION"
        version.write_text("0.10.2")
        unit = shell.units / f"brilliant-{component.replace('_', '-')}.service"
        unit.write_text("original unit")
        paths.extend((code, version, unit))

    installed = await panel_ops._read_release_identities(shell)
    for component in ("bus_watchdog", "wifi_watchdog"):
        identity = installed[component]
        assert identity is not None
        await panel_ops._write_release_record(
            shell, component, {**identity.as_dict(), "release_ordinal": 37}
        )
        paths.append(shell.panel / ".release-identities" / f"{component}.json")

    def snapshot() -> dict[Path, tuple[bytes, int, int]]:
        return {
            path: (path.read_bytes(), path.stat().st_ino, path.stat().st_mtime_ns) for path in paths
        }

    before = snapshot()
    async with panel_ops.release_transaction(
        shell, str(payload_dir), panel="test", allow_pre_ordinal_upgrade=True
    ):
        await panel_ops.deploy_payload(shell, str(payload_dir), "0.11.0")
    assert len(shell.bridge_publications) == 1
    assert (shell.panel / "VERSION").read_text() == "0.11.0"
    assert snapshot() == before
