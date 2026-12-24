"""Phase B regression-first complete baseline and durable recovery contract."""

from __future__ import annotations

import asyncio
import json
import os
import re
import shutil
import sys
import time
from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypedDict
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from homeassistant.core import HomeAssistant
from homeassistant.helpers import json as json_util

from custom_components.brilliant_mqtt import incumbent_health, panel_ops
from custom_components.brilliant_mqtt.panel_health import PanelHealthError, PanelHealthObserver
from custom_components.brilliant_mqtt.panel_provisioner import (
    PanelProvisioner,
    PanelProvisioningError,
    panel_release_provider,
    stored_snapshot_from_panel,
)
from custom_components.brilliant_mqtt.provisioning_journal import (
    ProvisioningJournal,
    ProvisioningOperation,
    ProvisioningPhase,
    ProvisioningRecord,
    Store,
)
from custom_components.brilliant_mqtt.shell import HostIdentity, PanelIdentityError, PanelShell
from tests.canary_rehearsal import RehearsalProcess, RehearsalShell
from tests.test_panel_health import (
    AVAILABILITY,
    DISCOVERY,
    DISCOVERY_FILTER,
    METADATA,
    STATE,
    STATE_FILTER,
    _discovery,
    _FakeHaMqtt,
)
from tests.test_panel_provisioner import _fleet, _Harness, _request
from tests.test_provisioning_journal import _record

if TYPE_CHECKING:
    from custom_components.brilliant_mqtt.manager import PanelManager


@pytest.fixture(autouse=True)
def durable_store(hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Undo the HA harness's memory-only writer for this filesystem rehearsal."""
    hass.config.config_dir = str(tmp_path / "ha-config")

    async def write(store: Store, data: dict[str, object]) -> None:
        def persist() -> None:
            Path(store.path).parent.mkdir(parents=True, exist_ok=True)
            json_util.save_json(store.path, data, private=True, atomic_writes=True)

        await hass.async_add_executor_job(persist)

    async def remove(store: Store) -> None:
        await hass.async_add_executor_job(Path(store.path).unlink, True)

    monkeypatch.setattr(Store, "_async_write_data", write)
    monkeypatch.setattr(Store, "async_remove", remove)


@pytest.mark.parametrize("release", [False, True], ids=["legacy", "release_link"])
async def test_complete_baseline_restores_real_code_ca_and_ota_copies(
    tmp_path: Path,
    release: bool,
) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install(release=release)
    snapshot = await panel_ops.snapshot_panel(shell)
    baseline = await panel_ops.capture_baseline(shell, snapshot)
    assert baseline.baseline is not None
    assert baseline.baseline.identities["bridge"].release_ordinal is None
    assert "fixture-secret" not in repr(baseline)
    artifacts = list((shell.panel / ".rollback").glob("*/complete.json"))
    assert len(artifacts) == 1
    assert artifacts[0].stat().st_mode & 0o777 == 0o600
    if release:
        assert (code / ".rollback-retained").exists()
        manifest = json.loads(artifacts[0].read_bytes())
        assert manifest["release_target"] == str(code)
        assert not any("/releases/" in item for item in manifest["files"])
    else:
        (code / "vendor/original.py").write_text("candidate = True\n")
    (shell.panel / "tls/mqtt-ca.pem").write_bytes(b"candidate CA")
    (shell.panel / "system/brilliant-mqtt.env").write_bytes(b"candidate config")
    transaction = uuid4()
    staged = panel_ops.StagedRelease(
        "0.10.3",
        transaction,
        f"/var/brilliant-mqtt/releases/0.10.3--{transaction.hex}",
        ("bridge",),
    )
    started = time.monotonic()
    await panel_ops.rollback_snapshot(shell, baseline, staged)
    elapsed = time.monotonic() - started
    assert (code / "vendor/original.py").read_text() == "original = True\n"
    assert (shell.panel / "tls/mqtt-ca.pem").read_bytes() == b"fixture CA\n"
    assert (
        shell.panel / "system/brilliant-mqtt.env"
    ).read_bytes() == snapshot.environment_file.content
    assert elapsed < 300
    print(f"recovery_filesystem_seconds={elapsed:.6f}; layout={snapshot.layout.value}")


@pytest.mark.parametrize(
    "problem", ["missing", "watchdog_missing", "unsupported", "oversize", "entries", "reserve"]
)
async def test_capture_fails_closed_before_mutation(tmp_path: Path, problem: str) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install()
    if problem == "watchdog_missing":
        (shell.units / "brilliant-wifi-watchdog.service").write_text("missing prior watchdog\n")
    snapshot = await panel_ops.snapshot_panel(shell)

    class Limits(TypedDict, total=False):
        maximum_bytes: int
        maximum_entries: int
        free_reserve: int

    limits: Limits = {}
    if problem == "missing":
        shutil.rmtree(code / "app")
    elif problem == "unsupported":
        (code / "app/brilliant_mqtt/__main__.py").write_text("old_build = True\n")
    elif problem == "oversize":
        limits["maximum_bytes"] = 1
    elif problem == "entries":
        limits["maximum_entries"] = 1
    elif problem == "reserve":
        limits["free_reserve"] = 2**60
    with pytest.raises(panel_ops.PanelOpError, match="baseline_"):
        await panel_ops.capture_baseline(shell, snapshot, **limits)
    assert not list((shell.panel / ".rollback").glob("*/complete.json"))
    assert (shell.panel / "tls/mqtt-ca.pem").read_bytes() == b"fixture CA\n"


async def test_missing_pinned_release_refuses_restore_and_cleanup(tmp_path: Path) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install(release=True)
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    transaction = uuid4()
    staged = panel_ops.StagedRelease(
        "0.10.3",
        transaction,
        f"/var/brilliant-mqtt/releases/0.10.3--{transaction.hex}",
        ("bridge",),
    )
    shutil.rmtree(code)
    with pytest.raises(panel_ops.PanelOpError, match="baseline_"):
        await panel_ops.rollback_snapshot(shell, snapshot, staged)
    assert snapshot.baseline is not None
    assert list((shell.panel / ".rollback").glob("*/complete.json"))


async def test_legacy_baseline_archives_ca_referenced_in_unpinned_release(tmp_path: Path) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install()
    ca = shell.panel / "releases/0.10.1--aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa/mqtt-ca.pem"
    ca.parent.mkdir(parents=True)
    ca.write_bytes(b"prior referenced CA")
    env = shell.root / "etc/brilliant-mqtt.env"
    env.write_text(env.read_text() + "MQTT_TLS_CA_FILE=" + str(ca) + "\n")
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    ca.unlink()
    transaction = uuid4()
    staged = panel_ops.StagedRelease(
        "0.10.3",
        transaction,
        f"/var/brilliant-mqtt/releases/0.10.3--{transaction.hex}",
        ("bridge",),
    )
    await panel_ops.rollback_snapshot(shell, snapshot, staged)
    assert ca.read_bytes() == b"prior referenced CA"


async def test_named_baseline_survives_commit_without_root_password(
    hass: HomeAssistant,
    tmp_path: Path,
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=ProvisioningOperation.UPGRADE,
        panel_request=replace(_record().panel_request, selected_components=("bridge",)),
        prior_snapshot=stored_snapshot_from_panel(snapshot),
    )
    journal = ProvisioningJournal(hass)
    await journal.async_create(record)
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "armed"
    for phase in (
        ProvisioningPhase.ACTIVATION_PENDING,
        ProvisioningPhase.ACTIVATED,
        ProvisioningPhase.VERIFYING,
        ProvisioningPhase.PENDING_CONFIG_COMMIT,
    ):
        await journal.async_transition(record.transaction_id, phase)
    await journal.async_complete_commit(record.transaction_id, subentry_id="fixture-owner")
    restarted = ProvisioningJournal(hass)
    assert await restarted.async_load() is None
    retained = await restarted.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "soak"
    encoded = json.dumps(retained._to_storage())
    assert record.panel_request.root_password not in encoded
    assert "root_password" not in encoded
    assert "fixture-secret" not in repr(retained)
    retained_path = Path(journal._retained_storage().path)
    assert snapshot.baseline is not None
    artifact = shell.panel / ".rollback" / snapshot.baseline.identifier
    assert (await asyncio.to_thread(retained_path.stat)).st_mode & 0o777 == 0o600
    assert (artifact / "complete.json").stat().st_mode & 0o777 == 0o600
    assert (artifact / "baseline.tar").stat().st_mode & 0o777 == 0o600
    assert artifact.stat().st_mode & 0o777 == 0o700
    assert artifact.parent.stat().st_mode & 0o777 == 0o700
    provisioner = _Harness().provisioner()
    provisioner._journal = journal
    provisioner._operations = panel_ops
    shell._pinned = record.panel_request.public_key
    provisioner._shell_factory = lambda _host, _password, _key: shell

    async def credential(_request: object) -> str:
        return record.panel_request.root_password

    provisioner._credential_resolver = credential
    await provisioner.async_finalize(record.transaction_id)
    assert await journal.async_retained(record.transaction_id) is None
    assert not artifact.exists()
    assert json.loads(await asyncio.to_thread(retained_path.read_bytes))["data"] == {"records": {}}


async def test_capture_retry_reconciles_pin_after_fsync_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shell = RehearsalShell(tmp_path)
    release = shell.install(release=True)
    snapshot = await panel_ops.snapshot_panel(shell)
    original_source = panel_ops._identity_source

    async def interrupted_source() -> str:
        return (await original_source()).replace(
            'with archive.open("rb") as stream:',
            'os._exit(79)\n        with archive.open("rb") as stream:',
            1,
        )

    with monkeypatch.context() as fault:
        fault.setattr(panel_ops, "_identity_source", interrupted_source)
        with pytest.raises(panel_ops.PanelOpError):
            await panel_ops.capture_baseline(shell, snapshot)
    marker = release / ".rollback-retained"
    stranded = marker.read_text()
    assert not await panel_ops.baseline_retained(shell)
    with pytest.raises(panel_ops.PanelOpError, match="baseline_incomplete"):
        await panel_ops.verify_baseline(shell, snapshot)
    captured = await panel_ops.capture_baseline(shell, snapshot)
    assert captured.baseline is not None
    assert marker.read_text() == captured.baseline.identifier != stranded
    assert not (shell.panel / ".rollback" / ("." + stranded + ".tmp")).exists()
    await panel_ops.verify_baseline(shell, captured)
    with pytest.raises(panel_ops.PanelOpError):
        await panel_ops.capture_baseline(shell, snapshot)


async def test_capture_retry_after_pin_creation_before_identifier_flush(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shell = RehearsalShell(tmp_path)
    release = shell.install(release=True)
    snapshot = await panel_ops.snapshot_panel(shell)
    original_source = panel_ops._identity_source

    async def interrupted_source() -> str:
        source = await original_source()
        assert source.count("stream.write(identifier)") == 1
        return source.replace("stream.write(identifier)", "os._exit(79)")

    with monkeypatch.context() as fault:
        fault.setattr(panel_ops, "_identity_source", interrupted_source)
        with pytest.raises(panel_ops.PanelOpError):
            await panel_ops.capture_baseline(shell, snapshot)
    marker = release / ".rollback-retained"
    if marker.exists():
        assert marker.read_bytes() == b""
    assert not await panel_ops.baseline_retained(shell)
    with pytest.raises(panel_ops.PanelOpError, match="baseline_incomplete"):
        await panel_ops.verify_baseline(shell, snapshot)
    captured = await panel_ops.capture_baseline(shell, snapshot)
    assert captured.baseline is not None
    assert marker.read_text() == captured.baseline.identifier
    await panel_ops.verify_baseline(shell, captured)


async def test_standalone_activation_rejects_untrusted_higher_ordinal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from custom_components.brilliant_mqtt.release_identity import ReleaseIdentity
    from custom_components.brilliant_mqtt.shell import RunResult
    from tests.fakes import FakeShell

    shell = FakeShell()
    transaction = uuid4()
    staged = panel_ops.StagedRelease(
        "0.10.2",
        transaction,
        f"/var/brilliant-mqtt/releases/0.10.2--{transaction.hex}",
        ("bridge",),
    )
    trusted = ReleaseIdentity("0.10.2", 2, "a" * 64, None, "candidate")
    incumbent = replace(trusted, release_ordinal=1, digest="b" * 64, layout="legacy_fixed")
    forged = replace(trusted, release_ordinal=99, digest="c" * 64)
    local = AsyncMock(return_value={"bridge": trusted})
    monkeypatch.setattr(panel_ops, "candidate_identities", local)
    monkeypatch.setattr(
        panel_ops, "_read_release_identities", AsyncMock(return_value={"bridge": incumbent})
    )
    monkeypatch.setattr(
        panel_ops, "_read_staged_identities", AsyncMock(return_value={"bridge": forged})
    )
    monkeypatch.setattr(panel_ops, "_complete_identity", AsyncMock())
    mutate = AsyncMock(return_value=RunResult(0, "", ""))
    monkeypatch.setattr(panel_ops, "_provisioning_run", mutate)
    with pytest.raises(panel_ops.PanelOpError, match="release_candidate_changed"):
        await panel_ops.activate_staged(shell, staged, on_services_stopped=lambda: None)
    local.assert_awaited_once()
    mutate.assert_not_awaited()


@pytest.mark.parametrize("route", ["fleet", "provisioner"])
@pytest.mark.parametrize("crash_point", ["intent", "operation"])
@pytest.mark.parametrize(
    "operation", [ProvisioningOperation.INSTALL, ProvisioningOperation.UPGRADE]
)
async def test_onboarding_compensation_recovers_without_created_owner(
    hass: HomeAssistant,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    route: str,
    crash_point: str,
    operation: ProvisioningOperation,
) -> None:
    from unittest.mock import Mock

    from custom_components.brilliant_mqtt import fleet_manager
    from tests.test_fleet_manager import _provisioning_entry
    from tests.test_panel_provisioner import _FakeObserver, _health

    shell = RehearsalShell(tmp_path)
    code = shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=operation,
        panel_request=replace(_record().panel_request, selected_components=("bridge",)),
        prior_snapshot=stored_snapshot_from_panel(snapshot),
    )
    journal = ProvisioningJournal(hass)
    await journal.async_create(record)
    record = await journal.async_transition(
        record.transaction_id, ProvisioningPhase.ACTIVATION_PENDING
    )
    (code / "vendor/original.py").write_text("candidate = True\n")
    shell._pinned = record.panel_request.public_key
    provisioner = _Harness().provisioner()
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._shell_factory = lambda _host, _password, _key: shell
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())
    provisioner._credential_resolver = AsyncMock(return_value=None)
    staged = panel_ops.StagedRelease(
        record.staged_version,
        record.transaction_id,
        f"/var/brilliant-mqtt/releases/{record.staged_version}--{record.transaction_id.hex}",
        ("bridge",),
    )
    begin = ProvisioningJournal.async_begin_restore

    async def crash(self: ProvisioningJournal, transaction_id: object, password: str) -> None:
        assert transaction_id == record.transaction_id
        if crash_point == "operation":
            await begin(self, record.transaction_id, password)
        raise RuntimeError("disposable process loss")

    with monkeypatch.context() as fault:
        fault.setattr(ProvisioningJournal, "async_begin_restore", crash)
        with pytest.raises(RuntimeError, match="disposable process loss"):
            await provisioner._async_recovery_rollback(
                record,
                shell,
                snapshot,
                staged,
                original_code="health_failed",
            )
    journal = ProvisioningJournal(hass)
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "restore_requested"
    assert "root_password" not in json.dumps(retained._to_storage())
    if route == "fleet":
        entry = _provisioning_entry(scene_owner="")
        entry.add_to_hass(hass)
        manager = fleet_manager.FleetManager(hass, entry)
        schedule = Mock()
        monkeypatch.setattr(manager, "_async_schedule_background_recovery", schedule)
        await manager._async_prepare_provisioning()
        schedule.assert_called_once()
    provisioner._journal = journal
    await provisioner.async_recover()
    assert await journal.async_load() is None
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "restored"
    assert (code / "vendor/original.py").read_text() == "original = True\n"


@pytest.mark.parametrize("route", ["fleet", "provisioner"])
async def test_named_rollback_recovery_rejects_foreign_owner(
    hass: HomeAssistant,
    tmp_path: Path,
    route: str,
) -> None:
    from functools import partial

    from custom_components.brilliant_mqtt import fleet_manager
    from custom_components.brilliant_mqtt.entry_data import EntryDataError
    from tests.test_fleet_manager import _panel, _provisioning_entry

    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(_record(), prior_snapshot=stored_snapshot_from_panel(snapshot))
    journal = ProvisioningJournal(hass)
    await journal.async_arm(record)
    await journal.async_retained_state(record.transaction_id, "soak")
    await journal.async_request_restore(record.transaction_id)
    await journal.async_begin_restore(record.transaction_id, record.panel_request.root_password)
    entry = _provisioning_entry(
        _panel("office", "SHA256:kitchen", subentry_id="foreign", host=record.panel_request.host),
        scene_owner="foreign",
    )
    entry.add_to_hass(hass)
    before = await journal.async_load()
    if route == "fleet":
        manager = fleet_manager.FleetManager(hass, entry)
        with pytest.raises(EntryDataError, match="rollback_credentials_unavailable"):
            await manager._async_prepare_provisioning()
    else:
        provisioner = _Harness().provisioner()
        provisioner._journal = journal
        provisioner._credential_resolver = partial(fleet_manager._async_rollback_credential, hass)
        with pytest.raises(PanelProvisioningError, match="rollback_credentials_unavailable"):
            await provisioner.async_recover()
    assert await journal.async_load() == before


class _ConversionShell(RehearsalShell):
    """Reject unmapped panel paths and direct service management before dispatch."""

    async def start(self, command: str) -> RehearsalProcess:
        remaining = self.translate(command).replace(f"{self.root}/", "")
        remaining = remaining.replace(sys.executable, "")
        assert not re.search(
            r"/(?:etc|var|data|run)/|/systemctl\b|\b(?:reboot|shutdown|halt|poweroff)\b", remaining
        )
        path = f"{self.bin}:{os.environ['PATH']}"
        assert shutil.which("systemctl", path=path) == str(self.bin / "systemctl")
        return await super().start(command)

    def _check_destination(self, remote_path: str) -> None:
        assert Path(self.translate(remote_path)).resolve().is_relative_to(self.root.resolve())

    async def put_dir(self, local_dir: str, remote_dir: str) -> None:
        await asyncio.to_thread(self._check_destination, remote_dir)
        await super().put_dir(local_dir, remote_dir)

    async def put_bytes(self, data: bytes, remote_path: str, mode: int) -> None:
        await asyncio.to_thread(self._check_destination, remote_path)
        await super().put_bytes(data, remote_path, mode)


def _legacy_onboarding_provisioner(
    hass: HomeAssistant, shell: RehearsalShell, harness: _Harness
) -> PanelProvisioner:
    shell._pinned = harness.shell.pinned_host_key()
    provisioner = harness.provisioner()
    provisioner._shell_factory = lambda _host, _password, _key: shell
    provisioner._operations = panel_ops
    provisioner._release_provider = panel_release_provider(hass)
    provisioner._journal = ProvisioningJournal(hass)
    return provisioner


@pytest.mark.parametrize("health_failure", [False, True], ids=["named", "compensate"])
async def test_legacy_onboarding_conversion_and_rollback(
    hass: HomeAssistant, tmp_path: Path, health_failure: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from uuid import UUID

    from custom_components.brilliant_mqtt.broker import BrokerProfile
    from custom_components.brilliant_mqtt.broker_validation import BrokerValidationResult
    from custom_components.brilliant_mqtt.panel_health import PanelHealthEvidence
    from custom_components.brilliant_mqtt.panel_provisioner import PanelPreflightLauncher
    from custom_components.brilliant_mqtt.release_identity import ReleaseIdentity

    shell = _ConversionShell(tmp_path / "panel")
    root = shell.install()
    payload = panel_ops._identity_payload_dir()
    for component in ("wifi_watchdog", "bus_watchdog"):
        watchdog = root / component / f"brilliant_{component}"
        watchdog.mkdir(parents=True)
        (watchdog / "run.py").write_text("legacy = True\n")
    for name in (
        "brilliant-mqtt.service",
        "brilliant-bus-watchdog.service",
        "brilliant-wifi-watchdog.service",
    ):
        (shell.units / name).write_text(shell.translate((payload / name).read_text()))
    shell._update_state(
        lambda services: services.update(
            {"brilliant-bus-watchdog": [True, True], "brilliant-wifi-watchdog": [True, True]}
        )
    )
    request = _request()
    fleet = _fleet()

    candidates = await panel_ops.candidate_identities(str(payload))
    before = await panel_ops.snapshot_panel(shell)
    assert before.layout is panel_ops.PanelLayout.LEGACY_FIXED
    original = await panel_ops._read_release_identities(shell, probe=True)
    bridge = original["bridge"]
    assert bridge is not None and bridge.deployment_id is not None
    incumbents = {key: value for key, value in original.items() if value is not None}
    assert set(incumbents) == {"bridge", "bus_watchdog", "wifi_watchdog"}
    for key, incumbent in incumbents.items():
        assert incumbent.layout == "legacy_fixed" and incumbent.digest != candidates[key].digest
    current = root / "current"
    records: list[ProvisioningRecord] = []
    snapshots: list[panel_ops.PanelSnapshot] = []

    class Onboarding(_Harness):
        async def async_validate_panel(
            self,
            profile: BrokerProfile,
            launcher: PanelPreflightLauncher,
            setup_id: UUID | None = None,
        ) -> BrokerValidationResult:
            record = await ProvisioningJournal(hass).async_load()
            assert record is not None
            target = root / "releases" / f"{record.staged_version}--{record.transaction_id.hex}"
            assert target.is_dir() and not target.is_symlink()
            assert not current.is_symlink() and not current.exists()
            assert await panel_ops.candidate_identities(str(target)) == candidates
            snapshots.append(await panel_ops.snapshot_panel(shell))
            records.append(record)
            return await super().async_validate_panel(profile, launcher, setup_id)

    installed: dict[str, ReleaseIdentity | None] = {}
    targets: list[Path] = []
    harness = Onboarding()
    harness.observer.fail_wait = health_failure
    wait_for_health = harness.observer.async_wait

    async def candidate_health(version: str, seconds: float) -> PanelHealthEvidence:
        record = await ProvisioningJournal(hass).async_load()
        assert record is not None
        records.append(record)
        snapshots.append(await panel_ops.snapshot_panel(shell))
        installed.update(await panel_ops._read_release_identities(shell, probe=True))
        targets.append(current.readlink())
        (root / "vendor/original.py").unlink()
        (root / "app/brilliant_mqtt/config.py").write_text("changed = True\n")
        (root / "bus_watchdog/brilliant_bus_watchdog/run.py").write_text("changed = True\n")
        (root / "wifi_watchdog/brilliant_wifi_watchdog/run.py").unlink()
        (root / "tls/mqtt-ca.pem").unlink()
        (root / "system/brilliant-mqtt.env").unlink()
        return await wait_for_health(version, seconds)

    monkeypatch.setattr(harness.observer, "async_wait", candidate_health)
    provisioner = _legacy_onboarding_provisioner(hass, shell, harness)
    if health_failure:
        with pytest.raises(PanelProvisioningError, match="^health_failed$"):
            await provisioner.async_install(request, fleet, harness.progress)
    else:
        result = await provisioner.async_install(request, fleet, harness.progress)
        await provisioner.async_mark_pending_config_commit(result.transaction_id)
        await provisioner.async_complete_config_commit(
            result.transaction_id, subentry_id="fixture-owner"
        )
        provisioner = _legacy_onboarding_provisioner(hass, shell, _Harness())
        provisioner._credential_resolver = AsyncMock(return_value=request.root_password)
        assert await provisioner._journal.async_load() is None
        retained = await provisioner._journal.async_retained(result.transaction_id)
        assert retained is not None and retained.state == "soak"
        await provisioner.async_rollback(result.transaction_id, expected=retained)

    staged, activated = records
    assert staged.operation is ProvisioningOperation.UPGRADE
    assert staged.phase is ProvisioningPhase.STAGED
    assert staged.prior_snapshot.baseline is not None
    assert staged.prior_snapshot.baseline.identities == incumbents
    assert activated == replace(staged, phase=ProvisioningPhase.ACTIVATED)
    target = root / "releases" / f"{staged.staged_version}--{staged.transaction_id.hex}"
    assert targets == [target]
    inactive, active = snapshots
    assert inactive == before
    assert active.layout is panel_ops.PanelLayout.RELEASE_LINK
    assert active.selected_components == ("bridge", "bus_watchdog")
    assert active.bridge_service.active and active.bus_watchdog_service.active
    assert active.bridge_service.enabled and active.bus_watchdog_service.enabled
    assert any(event[:2] == ("health_wait", staged.staged_version) for event in harness.events)
    bundle = await panel_release_provider(hass)(
        request, fleet, staged.transaction_id, staged.setup_id
    )
    assert active.version_file == panel_ops.FileSnapshot(bundle.version.encode(), 0o644)
    assert active.environment_file == panel_ops.FileSnapshot(bundle.environment.encode(), 0o600)
    for component, service, name in (
        ("bridge", active.bridge_service, "brilliant-mqtt"),
        ("bus_watchdog", active.bus_watchdog_service, "brilliant-bus-watchdog"),
    ):
        template = (payload / f"{name}-release.service").read_text()
        assert service.unit_file == panel_ops.FileSnapshot(
            shell.translate(template).encode(), 0o644
        )
        assert installed[component] == replace(
            candidates[component], layout="release_link", deployment_id=staged.transaction_id.hex
        )
    journal = ProvisioningJournal(hass)
    assert await journal.async_load() is None
    (restored,) = await journal.async_retained_records()
    assert restored.state == "restored"
    assert restored.record.transaction_id == staged.transaction_id
    assert restored.record.prior_snapshot.baseline == staged.prior_snapshot.baseline
    recovery = restored.recovery_deployment_id
    assert recovery and recovery not in (bridge.deployment_id, restored.record.transaction_id.hex)
    assert not current.is_symlink() and not current.exists()
    assert not list((root / "releases").iterdir())
    assert await panel_ops.baseline_retained(shell)
    assert before.environment_file.content is not None
    expected_env = before.environment_file.content.replace(
        bridge.deployment_id.encode(), recovery.encode()
    )
    assert (root / "tls/mqtt-ca.pem").read_bytes() == b"fixture CA\n"
    assert (root / "system/brilliant-mqtt.env").read_bytes() == before.environment_file.content
    recovered = await panel_ops.snapshot_panel(shell)
    assert recovered == replace(
        before, environment_file=replace(before.environment_file, content=expected_env)
    )
    assert await panel_ops._read_release_identities(shell, probe=True) == {
        key: replace(value, deployment_id=recovery) if value else None
        for key, value in original.items()
    }
    if health_failure:
        retry = _Harness()
        retry.ids = iter((uuid4(), uuid4()))
        provisioner = _legacy_onboarding_provisioner(hass, shell, retry)
        provisioner._retained_owner_exists = AsyncMock(return_value=False)
        with pytest.raises(PanelProvisioningError, match="^baseline_retained_finalize_first$"):
            await provisioner.async_install(request, fleet, retry.progress)
        await provisioner.async_finalize_ownerless_restored(
            restored, request.host, request.root_password, await retry.fetch_identity(request.host)
        )
        assert not await panel_ops.baseline_retained(shell)
        assert not await journal.async_retained_records()
        result = await provisioner.async_install(request, fleet, retry.progress)
        assert result.transaction_id != restored.record.transaction_id
        target = root / "releases" / f"{result.version}--{result.transaction_id.hex}"
        assert current.readlink() == target and target.is_dir()
        await provisioner.async_mark_pending_config_commit(result.transaction_id)
        await provisioner.async_complete_config_commit(
            result.transaction_id, subentry_id="fixture-readded"
        )
        assert await journal.async_load() is None
        (replacement,) = await journal.async_retained_records()
        assert replacement.record.transaction_id == result.transaction_id
        assert replacement.state == "soak"
        prior = replacement.record.prior_snapshot
        assert prior.baseline is not None and prior.baseline != staged.prior_snapshot.baseline
        assert replace(prior, baseline=None) == stored_snapshot_from_panel(recovered)
        assert await panel_ops.snapshot_panel(shell) == replace(
            active,
            active_release_target=f"/var/brilliant-mqtt/releases/{target.name}",
            environment_file=replace(
                active.environment_file,
                content=bundle.environment.replace(
                    staged.transaction_id.hex, result.transaction_id.hex
                ).encode(),
            ),
        )


@pytest.mark.parametrize("policy", ["blocked", "unchanged", "override", "auto", "pilot"])
async def test_migration_inherits_shared_identity_admission(
    hass: HomeAssistant,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    policy: str,
) -> None:
    from collections.abc import Mapping
    from uuid import UUID

    from custom_components.brilliant_mqtt.entry_data import FleetConfig
    from custom_components.brilliant_mqtt.panel_provisioner import (
        PanelInstallRequest,
        PanelReleaseBundle,
    )

    shell = RehearsalShell(tmp_path / "panel")
    code = shell.install()
    payload = panel_ops._identity_payload_dir()
    if policy in {"blocked", "override"}:
        (code / "VERSION").write_text("0.11.0\n")
        (shell.panel / "VERSION").write_text("0.11.0\n")
    if policy == "unchanged":
        for tree in ("app", "vendor"):
            shutil.rmtree(code / tree)
            shutil.copytree(payload / tree, code / tree)
    harness = _Harness()
    provisioner = harness.provisioner()
    shell._pinned = harness.shell.pinned_host_key()
    provisioner._shell_factory = lambda _host, _password, _key: shell
    provisioner._operations = panel_ops
    journal = ProvisioningJournal(hass)
    provisioner._journal = journal
    request = replace(_request(), selected_components=("bridge",))

    async def release(
        requested: PanelInstallRequest,
        fleet: FleetConfig,
        transaction: UUID,
        setup: UUID,
    ) -> PanelReleaseBundle:
        bundle = await harness.release(requested, fleet, transaction, setup)
        return replace(bundle, local_payload_dir=str(payload), version="0.18.5")

    provisioner._release_provider = release
    before = await panel_ops.snapshot_panel(shell)
    if policy == "pilot":
        from custom_components.brilliant_mqtt.provisioning_journal import JOURNAL_STORAGE_KEY

        identity = await harness.fetch_identity(request.host)
        monkeypatch.setenv(incumbent_health.PILOT_ENV, identity.fingerprint)
        write = Store._async_write_data

        async def fail_journal(store: Store, data: dict[str, object]) -> None:
            if store.key == JOURNAL_STORAGE_KEY:
                raise OSError("journal disk failure")
            await write(store, data)

        monkeypatch.setattr(Store, "_async_write_data", fail_journal)
        with pytest.raises(PanelProvisioningError, match="journal_failed"):
            await provisioner.async_install(request, _fleet(), harness.progress)
        monkeypatch.setattr(Store, "_async_write_data", write)
        assert shell.commands.count("systemctl restart brilliant-mqtt") == 1
        restarted = ProvisioningJournal(hass)
        assert await restarted.async_load() is None
        (armed,) = await restarted.async_retained_records()
        assert armed.ownerless_unactivated_discard_allowed
        live = await panel_ops.snapshot_panel(shell)
        assert live.environment_file != before.environment_file
        assert replace(armed.record.prior_snapshot, baseline=None) == stored_snapshot_from_panel(
            live
        )
        provisioner._journal = restarted
        provisioner._retained_owner_exists = AsyncMock(return_value=False)
        await provisioner.async_discard_unactivated_ownerless_baseline(
            armed, request.host, request.root_password, identity
        )
        assert await restarted.async_retained_records() == ()
        assert not await panel_ops.baseline_retained(shell)
    elif policy == "auto":
        await provisioner.async_install(request, _fleet(), harness.progress)
        installed = await panel_ops._read_release_identities(shell)
        expected = (await panel_ops.candidate_identities(str(payload)))["bridge"]
        assert installed["bridge"] is not None
        assert installed["bridge"].digest == expected.digest
        assert installed["bridge"].release_ordinal == expected.release_ordinal
        assert await panel_ops.baseline_retained(shell)
        assert list((shell.panel / ".release-identities").glob("auto-admit-*.json"))
        assert not list((shell.panel / ".release-identities").glob("override-*.json"))
    elif policy == "override":
        override: Mapping[str, object] | None = None
        with pytest.raises(panel_ops.ReleaseIdentityBlocked) as blocked:
            async with panel_ops.release_transaction(shell, str(payload), panel=request.slug):
                pytest.fail("unknown incumbent ordinal must block")
        override = blocked.value.override
        await provisioner.async_install(
            request,
            _fleet(),
            harness.progress,
            release_override=override,
        )
        installed = await panel_ops._read_release_identities(shell)
        expected = (await panel_ops.candidate_identities(str(payload)))["bridge"]
        assert installed["bridge"] is not None
        assert installed["bridge"].digest == expected.digest
        assert installed["bridge"].release_ordinal == expected.release_ordinal
        assert installed["bridge"].deployment_id == override["transaction"]
        assert installed["bridge"].layout == "release_link"
        assert list((shell.panel / ".release-identities").glob("override-*.json"))
    else:
        with pytest.raises(
            PanelProvisioningError,
            match="release_identity_blocked" if policy == "blocked" else "release_unchanged",
        ):
            await provisioner.async_install(request, _fleet(), harness.progress)
        assert await panel_ops.snapshot_panel(shell) == before
        assert not (shell.panel / "releases").exists()
        assert not await panel_ops.baseline_retained(shell)
        assert await journal.async_load() is None


@pytest.mark.parametrize("boundary", ["stage", "activate"])
async def test_staged_mutation_boundaries_cannot_bypass_identity(
    tmp_path: Path,
    boundary: str,
) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install()
    (code / "VERSION").write_text("0.11.0\n")
    (shell.panel / "VERSION").write_text("0.11.0\n")
    payload = panel_ops._identity_payload_dir()
    transaction = uuid4()
    staged = panel_ops.StagedRelease(
        "0.10.2",
        transaction,
        f"/var/brilliant-mqtt/releases/0.10.2--{transaction.hex}",
        ("bridge",),
    )
    if boundary == "activate":
        target = Path(shell.translate(staged.release_target))
        target.parent.mkdir(parents=True)
        await shell.put_dir(str(payload), staged.release_target)
    before = await panel_ops.snapshot_panel(shell)
    with pytest.raises(panel_ops.ReleaseIdentityBlocked):
        if boundary == "stage":
            await panel_ops.stage_release(
                shell,
                str(payload),
                "0.10.2",
                "MQTT_PASSWORD=fixture\n",
                ("bridge",),
                transaction,
            )
        else:
            await panel_ops.activate_staged(shell, staged, on_services_stopped=lambda: None)
    assert await panel_ops.snapshot_panel(shell) == before


async def test_cancelled_managed_update_keeps_failed_restore_for_restart(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.test_panel_provisioner import _FakeObserver, _health

    shell = RehearsalShell(tmp_path)
    code = shell.install()
    journal = ProvisioningJournal(hass)
    provisioner = _Harness().provisioner()
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())
    record = _record()
    shell._pinned = record.panel_request.public_key
    provisioner._shell_factory = lambda *_args: shell
    provisioner._credential_resolver = AsyncMock(return_value=record.panel_request.root_password)
    started = asyncio.Event()
    restoring = asyncio.Event()
    release = asyncio.Event()

    async def update() -> None:
        async with provisioner._lock:
            async with provisioner.async_managed_update(
                shell,
                replace(record.panel_request, selected_components=("bridge",)),
                record.fleet_profile,
                record.staged_version,
                subentry_id="fixture-owner",
            ):
                (code / "vendor/original.py").write_text("candidate = True\n")
                started.set()
                await asyncio.Event().wait()

    async def lost_restore(*_args: object) -> None:
        restoring.set()
        await release.wait()
        raise panel_ops.PanelOpError("rollback_restore_failed")

    with monkeypatch.context() as fault:
        fault.setattr(panel_ops, "rollback_snapshot", lost_restore)
        async with asyncio.timeout(60):
            task = asyncio.create_task(update())
            await started.wait()
            task.cancel()
            await restoring.wait()
            task.cancel()
            await asyncio.sleep(0)
            assert provisioner._lock.locked()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task

    provisioner._journal = ProvisioningJournal(hass)
    pending = await provisioner._journal.async_load()
    assert pending and pending.operation is ProvisioningOperation.ROLLBACK
    failed = await journal.async_retained(pending.transaction_id)
    assert failed and failed.state == "rollback_failed"
    await provisioner.async_recover()
    assert await journal.async_load() is None
    retained = await journal.async_retained(pending.transaction_id)
    assert retained and retained.state == "restored" and retained.record == failed.record
    assert (code / "vendor/original.py").read_text() == "original = True\n"


@pytest.mark.parametrize("restore_fails", [False, True])
async def test_commit_save_failure_after_soak_has_replayable_compensation(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restore_fails: bool
) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import (
        ProvisioningJournalError,
    )
    from tests.test_panel_provisioner import _FakeObserver, _health

    shell = RehearsalShell(tmp_path)
    shell.install()
    journal = ProvisioningJournal(hass)
    provisioner = _Harness().provisioner()
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())
    original_save = ProvisioningJournal._async_save
    original_restore = panel_ops.rollback_snapshot
    intents: list[str] = []

    async def failed_commit(self: ProvisioningJournal, record: ProvisioningRecord) -> None:
        if record.phase is ProvisioningPhase.COMMITTED:
            retained = await self._async_retained_load()
            assert retained[str(record.transaction_id)].state == "soak"
            raise ProvisioningJournalError("journal_save_failed")
        await original_save(self, record)

    async def restore(
        active: PanelShell, snapshot: panel_ops.PanelSnapshot, staged: panel_ops.StagedRelease
    ) -> None:
        retained = await journal.async_retained(staged.transaction_id)
        current = await journal.async_load()
        assert retained is not None and retained.state == "restore_requested"
        assert current is not None and current.operation is ProvisioningOperation.ROLLBACK
        intents.append(retained.state)
        if restore_fails:
            raise panel_ops.PanelOpError("rollback_restore_failed")
        await original_restore(active, snapshot, staged)

    monkeypatch.setattr(ProvisioningJournal, "_async_save", failed_commit)
    monkeypatch.setattr(panel_ops, "rollback_snapshot", restore)
    record = _record()
    with pytest.raises((PanelProvisioningError, ProvisioningJournalError)):
        async with provisioner._lock:
            async with provisioner.async_managed_update(
                shell,
                replace(record.panel_request, selected_components=("bridge",)),
                record.fleet_profile,
                record.staged_version,
                subentry_id="fixture-owner",
            ) as transaction:
                (shell.panel / "vendor/original.py").write_text("candidate = True\n")
    assert intents == ["restore_requested"]
    retained = await journal.async_retained(transaction)
    assert retained is not None
    assert retained.state == ("rollback_failed" if restore_fails else "restored")
    current = await journal.async_load()
    if restore_fails:
        assert current is not None and current.operation is ProvisioningOperation.ROLLBACK
        assert current.last_error is not None and current.last_error.code == "rollback_failed"
    else:
        assert current is None


@pytest.mark.parametrize("completion", ["commit", "restore"])
async def test_missing_retained_record_cannot_authorize_completion(
    hass: HomeAssistant, tmp_path: Path, completion: str
) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import ProvisioningJournalError

    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(_record(), prior_snapshot=stored_snapshot_from_panel(snapshot))
    journal = ProvisioningJournal(hass)
    await journal.async_create(record)
    for phase in (
        ProvisioningPhase.ACTIVATION_PENDING,
        ProvisioningPhase.ACTIVATED,
        ProvisioningPhase.VERIFYING,
        ProvisioningPhase.PENDING_CONFIG_COMMIT,
    ):
        await journal.async_transition(record.transaction_id, phase)
    await journal._retained_storage().async_remove()
    with pytest.raises(ProvisioningJournalError):
        if completion == "commit":
            await journal.async_complete_commit(record.transaction_id, subentry_id="fixture")
        else:
            await journal.async_retained_state(record.transaction_id, "restored", evidence="c" * 32)
    pending = await journal.async_load()
    assert pending is not None and pending.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT


async def test_capture_tuned_limits_remain_valid_during_restore(tmp_path: Path) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install(release=True)
    for index in range(4100):
        (code / "vendor" / f"entry_{index}").touch()
    snapshot = await panel_ops.capture_baseline(
        shell, await panel_ops.snapshot_panel(shell), maximum_entries=5000
    )
    transaction = uuid4()
    staged = panel_ops.StagedRelease(
        "0.10.3",
        transaction,
        f"/var/brilliant-mqtt/releases/0.10.3--{transaction.hex}",
        ("bridge",),
    )
    await panel_ops.rollback_snapshot(shell, snapshot, staged)
    assert (code / "vendor/entry_4099").exists()


async def test_mixed_selectors_pin_watchdog_release_and_preserve_current(tmp_path: Path) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install()
    prior = shell.panel / "releases/0.10.2--aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"
    watchdog = prior / "wifi_watchdog/brilliant_wifi_watchdog"
    watchdog.mkdir(parents=True)
    (watchdog / "run.py").write_text("prior_watchdog = True\n")
    (prior / "VERSION").write_text("0.10.2\n")
    (shell.panel / "current").symlink_to(prior)
    (shell.units / "brilliant-wifi-watchdog.service").write_text(
        shell.translate(
            "[Service]\nExecStart=/var/brilliant-mqtt/current/wifi_watchdog/brilliant_wifi_watchdog/run.py\n"
        )
    )
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    assert (prior / ".rollback-retained").exists()
    transaction = uuid4()
    staged = panel_ops.StagedRelease(
        "0.10.3",
        transaction,
        f"/var/brilliant-mqtt/releases/0.10.3--{transaction.hex}",
        ("bridge",),
    )
    await panel_ops.rollback_snapshot(shell, snapshot, staged)
    assert (shell.panel / "current").resolve() == prior
    assert (watchdog / "run.py").read_text() == "prior_watchdog = True\n"


@pytest.mark.parametrize("interrupted_staging", [False, True])
async def test_rollback_intent_creates_explicit_operation_and_preserves_baseline(
    hass: HomeAssistant,
    tmp_path: Path,
    interrupted_staging: bool,
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=ProvisioningOperation.UPGRADE,
        panel_request=replace(_record().panel_request, selected_components=("bridge",)),
        prior_snapshot=stored_snapshot_from_panel(snapshot),
    )
    journal = ProvisioningJournal(hass)
    if interrupted_staging:
        await journal.async_create(record)
    else:
        await journal.async_arm(record)
    await journal.async_request_restore(record.transaction_id)
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "restore_requested"
    await journal.async_begin_restore(record.transaction_id, record.panel_request.root_password)
    restored_journal = await ProvisioningJournal(hass).async_load()
    assert restored_journal is not None
    assert restored_journal.operation is (
        ProvisioningOperation.ONBOARDING_ROLLBACK
        if interrupted_staging
        else ProvisioningOperation.ROLLBACK
    )
    assert restored_journal.phase is ProvisioningPhase.ROLLBACK_PENDING
    assert restored_journal.prior_snapshot == record.prior_snapshot


async def test_provisioner_rejects_incomplete_capture_before_stage(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    harness = _Harness()

    async def incomplete(
        shell: PanelShell, snapshot: panel_ops.PanelSnapshot
    ) -> panel_ops.PanelSnapshot:
        return replace(snapshot, baseline=None)

    monkeypatch.setattr(harness.operations, "capture_baseline", incomplete, raising=False)
    with pytest.raises(PanelProvisioningError, match="snapshot_failed"):
        await harness.provisioner().async_install(_request(), _fleet(), harness.progress)
    assert not any(event[0] == "stage" for event in harness.events)


@pytest.mark.parametrize("reconnect", [True, False], ids=["fresh_session", "reconnect_failure"])
async def test_restore_requires_fresh_session_before_durable_success(
    hass: HomeAssistant,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    reconnect: bool,
) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install()
    baseline = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=ProvisioningOperation.UPGRADE,
        panel_request=replace(_record().panel_request, selected_components=("bridge",)),
        prior_snapshot=stored_snapshot_from_panel(baseline),
    )
    journal = ProvisioningJournal(hass)
    await journal.async_arm(record)
    await journal.async_request_restore(record.transaction_id)
    await journal.async_begin_restore(record.transaction_id, record.panel_request.root_password)
    (code / "vendor/original.py").write_text("candidate = True\n")
    seam = _FakeHaMqtt()
    seam.install(monkeypatch)
    observer = PanelHealthObserver(hass, "office")
    harness = _Harness()
    provisioner = harness.provisioner()
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: observer
    restarted = asyncio.Event()
    release = asyncio.Event()
    captured_ids: list[str] = []
    original_restart = getattr(panel_ops, "restart_restored", None)

    def publish(identifier: str, *, retain: bool = False) -> None:
        seam.fire(AVAILABILITY, AVAILABILITY, "online", retain=retain)
        seam.fire(
            METADATA,
            METADATA,
            json.dumps({"agent_version": "0.10.2", "deployment_id": identifier}),
            retain=retain,
        )
        seam.fire(STATE_FILTER, STATE, '{"on":true}', retain=retain)
        seam.fire(DISCOVERY_FILTER, DISCOVERY, _discovery(), retain=retain)

    async def restart(
        active_shell: PanelShell,
        snapshot: panel_ops.PanelSnapshot,
        deployment_id: str,
        *,
        on_service_stopped: Callable[[], None],
    ) -> None:
        assert original_restart is not None
        await original_restart(
            active_shell, snapshot, deployment_id, on_service_stopped=on_service_stopped
        )
        captured_ids.append(deployment_id)
        publish("b" * 32)
        publish(deployment_id, retain=True)
        assert observer._evidence() is None
        restarted.set()
        await release.wait()
        if reconnect:
            publish(deployment_id)
        else:
            raise PanelHealthError("panel_health_timeout")

    monkeypatch.setattr(panel_ops, "restart_restored", restart, raising=False)
    staged = panel_ops.StagedRelease(
        record.staged_version,
        record.transaction_id,
        f"/var/brilliant-mqtt/releases/{record.staged_version}--{record.transaction_id.hex}",
        ("bridge",),
    )
    current = await journal.async_load()
    assert current is not None
    started = time.monotonic()
    task = asyncio.create_task(
        provisioner._async_recovery_rollback(
            current, shell, baseline, staged, original_code="operator_requested"
        )
    )
    boundary = asyncio.create_task(restarted.wait())
    await asyncio.wait({task, boundary}, return_when=asyncio.FIRST_COMPLETED)
    if task.done():
        boundary.cancel()
        await asyncio.gather(boundary, return_exceptions=True)
        await task
    assert restarted.is_set(), "rollback was declared successful without fresh MQTT verification"
    assert await journal.async_load() is not None
    assert captured_ids[0] != "b" * 32
    release.set()
    if reconnect:
        await task
        assert await journal.async_load() is None
        retained = await journal.async_retained(record.transaction_id)
        assert retained is not None and retained.state == "restored"
        assert retained.recovery_deployment_id == captured_ids[0]
        print(f"recovery_seconds={time.monotonic() - started:.6f}; mqtt=simulated")
    else:
        with pytest.raises(PanelProvisioningError, match="rollback_health_failed"):
            await task
        assert await journal.async_load() is not None
        retained = await journal.async_retained(record.transaction_id)
        assert retained is not None and retained.state == "rollback_failed"
    env = (shell.root / "etc/brilliant-mqtt.env").read_text()
    assert "fixture-secret" in env and captured_ids[0] in env
    assert (code / "vendor/original.py").read_text() == "original = True\n"


@pytest.mark.parametrize("operation", ["rollback", "finalize"])
@pytest.mark.allow_lingering_timers
async def test_targeted_canary_operator_services_require_one_panel(
    hass: HomeAssistant,
    mqtt_mock: object,
    operation: str,
) -> None:
    from homeassistant.exceptions import HomeAssistantError
    from homeassistant.helpers import entity_registry as er

    from custom_components.brilliant_mqtt.const import DOMAIN
    from tests.test_services import _setup_fleet_entry

    entry = await _setup_fleet_entry(hass)
    office = entry.runtime_data.panels["panel-office"]
    kitchen = entry.runtime_data.panels["panel-kitchen"]
    office.async_canary_operation = AsyncMock()
    kitchen.async_canary_operation = AsyncMock()
    name = str(uuid4())
    entity = er.async_get(hass).async_get_entity_id(
        "binary_sensor", DOMAIN, "SHA256:office_bridge_health"
    )
    assert entity is not None
    try:
        with pytest.raises(HomeAssistantError, match="exactly one"):
            await hass.services.async_call(
                DOMAIN, "canary_" + operation, {"name": name}, blocking=True
            )
        await hass.services.async_call(
            DOMAIN, "canary_" + operation, {"name": name, "entity_id": entity}, blocking=True
        )
        office.async_canary_operation.assert_awaited_once_with(operation, name)
        kitchen.async_canary_operation.assert_not_awaited()
    finally:
        await hass.config_entries.async_unload(entry.entry_id)


async def test_retained_baseline_defers_legacy_retirement(
    hass: HomeAssistant,
    tmp_path: Path,
) -> None:
    from tests.test_manager import _fleet_panel_manager

    shell = RehearsalShell(tmp_path)
    shell.install()
    await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    _, manager = _fleet_panel_manager(hass)
    shell.commands.clear()
    assert await manager._async_retire_legacy_ha_mirror_on_shell(shell) is None
    assert not any("brilliant-ha-mirror" in command for command in shell.commands)


async def test_repair_reports_actionable_failure_codes(hass: HomeAssistant) -> None:
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt.const import DOMAIN
    from custom_components.brilliant_mqtt.fleet_manager import _ProvisioningRepairReporter

    transaction = uuid4()
    await _ProvisioningRepairReporter(hass).async_report_rollback_failure(
        transaction, original_code="health_failed", rollback_code="rollback_health_failed"
    )
    issues = [item for (domain, _), item in ir.async_get(hass).issues.items() if domain == DOMAIN]
    assert len(issues) == 1
    assert issues[0].translation_placeholders is not None
    assert "rollback_health_failed" in issues[0].translation_placeholders["reason"]


async def test_manual_update_arms_before_mutation_and_retains_soak(
    hass: HomeAssistant,
    tmp_path: Path,
) -> None:
    from tests.test_panel_provisioner import _FakeObserver, _health

    shell = RehearsalShell(tmp_path)
    shell.install()
    journal = ProvisioningJournal(hass)
    harness = _Harness()
    provisioner = harness.provisioner()
    provisioner._journal = journal
    provisioner._operations = panel_ops

    class Observer(_FakeObserver):
        def mark_activation_started(
            self, expected_version: str, expected_deployment_id: str
        ) -> None:
            self.evidence = replace(
                _health(), agent_version=expected_version, deployment_id=expected_deployment_id
            )

    provisioner._health_observer_factory = lambda _slug: Observer([], _health())
    record = _record()
    async with provisioner._lock:
        async with provisioner.async_managed_update(
            shell,
            record.panel_request,
            record.fleet_profile,
            record.staged_version,
            subentry_id="fixture-owner",
        ) as transaction:
            current = await journal.async_load()
            assert current is not None and current.phase is ProvisioningPhase.ACTIVATION_PENDING
            assert current.prior_snapshot.baseline is not None
            retained = await journal.async_retained(transaction)
            assert retained is not None and retained.state == "armed"
            (shell.panel / "vendor/original.py").write_text("candidate = True\n")
    assert await journal.async_load() is None
    retained = await journal.async_retained(transaction)
    assert retained is not None and retained.state == "soak"

    async with provisioner._lock:
        with pytest.raises(PanelProvisioningError, match="baseline_retained_finalize_first"):
            async with provisioner.async_managed_update(
                shell,
                record.panel_request,
                record.fleet_profile,
                record.staged_version,
                subentry_id="fixture-owner",
            ):
                pytest.fail("retained baseline must block another update")
    assert await journal.async_retained(transaction) == retained
    provisioner._credential_resolver = AsyncMock(return_value="SECRET-password")
    shell._pinned = record.panel_request.public_key
    provisioner._shell_factory = lambda *_args: shell
    await provisioner.async_finalize(transaction)
    assert await journal.async_retained(transaction) is None
    async with provisioner._lock:
        async with provisioner.async_managed_update(
            shell,
            record.panel_request,
            record.fleet_profile,
            record.staged_version,
            subentry_id="fixture-owner",
        ):
            pass


@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("extra_component", [False, True])
@pytest.mark.parametrize(
    "phase",
    [
        ProvisioningPhase.STAGED,
        ProvisioningPhase.ACTIVATION_PENDING,
        ProvisioningPhase.ACTIVATED,
        ProvisioningPhase.VERIFYING,
    ],
)
async def test_owned_managed_update_schedules_restart_recovery(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    legacy: bool,
    phase: ProvisioningPhase,
    extra_component: bool,
) -> None:
    from unittest.mock import Mock

    from custom_components.brilliant_mqtt import fleet_manager
    from custom_components.brilliant_mqtt.const import (
        CONF_COMPONENTS,
        CONF_HOST,
        CONF_PANEL,
        CONF_ROOT_PASSWORD,
        CONF_SSH_HOST_KEY,
    )
    from tests.test_fleet_manager import (
        _OFFICE_FINGERPRINT,
        _legacy_entry,
        _panel,
        _pending_record,
        _provisioning_entry,
    )

    pending = _pending_record()
    entry = _provisioning_entry(
        _panel(
            "office", "SHA256:office", subentry_id="panel-office", management_id=_OFFICE_FINGERPRINT
        ),
        scene_owner="panel-office",
    )
    if legacy:
        entry = _legacy_entry()
        entry.add_to_hass(hass)
        hass.config_entries.async_update_entry(
            entry,
            data={
                **entry.data,
                CONF_HOST: pending.panel_request.host,
                CONF_PANEL: pending.panel_request.slug,
                CONF_ROOT_PASSWORD: pending.panel_request.root_password,
                CONF_SSH_HOST_KEY: pending.panel_request.public_key,
            },
        )
        pending = replace(
            pending,
            panel_request=replace(
                pending.panel_request,
                selected_components=("bridge",),
            ),
        )
    else:
        entry.add_to_hass(hass)
    if extra_component:
        if legacy:
            hass.config_entries.async_update_entry(
                entry,
                data={
                    **entry.data,
                    CONF_COMPONENTS: {"bridge": True, "hue_ca": True},
                },
            )
        else:
            owner = entry.subentries["panel-office"]
            hass.config_entries.async_update_subentry(
                entry,
                owner,
                data={
                    **owner.data,
                    CONF_COMPONENTS: {**owner.data[CONF_COMPONENTS], "hue_ca": True},
                },
            )
    harness = _Harness()
    provisioner = harness.provisioner()
    async with provisioner._lock:
        async with provisioner.async_managed_update(
            harness.shell,
            pending.panel_request,
            pending.fleet_profile,
            pending.staged_version,
            subentry_id="fixture-owner",
        ):
            recorded = await harness.journal.async_load()
    assert recorded is not None
    recorded = replace(recorded, phase=phase)
    journal = Mock(
        async_retained_records=AsyncMock(return_value=()),
        async_load=AsyncMock(return_value=recorded),
    )
    monkeypatch.setattr(fleet_manager, "ProvisioningJournal", lambda _hass: journal)
    manager = fleet_manager.FleetManager(hass, entry)
    schedule = Mock()
    monkeypatch.setattr(manager, "_async_schedule_background_recovery", schedule)
    await manager._async_prepare_provisioning()
    schedule.assert_called_once_with(recorded)
    lookup = await fleet_manager._async_transaction_lookup(hass, recorded.transaction_id)
    assert lookup.state.value == "matched"


@pytest.mark.parametrize("phase", [ProvisioningPhase.ACTIVATED, ProvisioningPhase.VERIFYING])
async def test_managed_update_restart_restores_without_a_staged_release(
    phase: ProvisioningPhase,
) -> None:
    harness = _Harness()
    provisioner = harness.provisioner()
    record = _record()
    request = replace(
        record.panel_request, selected_components=("bridge", "bus_watchdog", "wifi_watchdog")
    )
    async with provisioner._lock:
        async with provisioner.async_managed_update(
            harness.shell,
            request,
            record.fleet_profile,
            record.staged_version,
            subentry_id="fixture-owner",
        ):
            captured = await harness.journal.async_load()
    assert captured is not None
    harness.journal.record = replace(captured, phase=phase)
    provisioner._shell_factory = lambda _host, _password, _key: harness.shell
    harness.shell._pinned = request.public_key
    await provisioner.async_recover()
    assert harness.journal.record is None
    assert harness.operations.rolled_back_snapshot is not None


async def test_snapshot_uses_actual_unit_selection_with_surviving_old_current(
    tmp_path: Path,
) -> None:
    shell = RehearsalShell(tmp_path)
    release = shell.install(release=True)
    shutil.copytree(release / "app", shell.panel / "app")
    shutil.copytree(release / "vendor", shell.panel / "vendor")
    unit = shell.units / "brilliant-mqtt.service"
    unit.write_text(unit.read_text().replace("/current/", "/"))
    snapshot = await panel_ops.snapshot_panel(shell)
    assert snapshot.layout is panel_ops.PanelLayout.LEGACY_FIXED
    complete = await panel_ops.capture_baseline(shell, snapshot)
    assert complete.baseline is not None
    assert complete.baseline.identities["bridge"].layout == "legacy_fixed"
    assert not (release / ".rollback-retained").exists()


async def test_reaper_cannot_delete_an_inactive_pinned_baseline(tmp_path: Path) -> None:
    from uuid import UUID

    shell = RehearsalShell(tmp_path)
    release = shell.install(release=True)
    await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    (shell.panel / "current").unlink()
    pinned = panel_ops.StagedRelease(
        "0.10.2",
        UUID("aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa"),
        "/var/brilliant-mqtt/releases/0.10.2--aaaaaaaaaaaa4aaa8aaaaaaaaaaaaaaa",
        ("bridge",),
    )
    with pytest.raises(panel_ops.PanelOpError, match="staged_cleanup_failed"):
        await panel_ops.cleanup_staged(shell, pinned)
    assert (release / "vendor/original.py").read_text() == "original = True\n"


@pytest.mark.parametrize(
    "crash_point", ["intent", "restore", "evidence", "finalize", "armed_update"]
)
async def test_crash_recovery_replays_real_restore_and_finalize(
    hass: HomeAssistant,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    crash_point: str,
) -> None:
    from tests.test_panel_provisioner import _FakeObserver, _health

    shell = RehearsalShell(tmp_path)
    code = shell.install()
    baseline = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=ProvisioningOperation.UPDATE
        if crash_point == "armed_update"
        else ProvisioningOperation.UPGRADE,
        panel_request=replace(_record().panel_request, selected_components=("bridge",)),
        prior_snapshot=stored_snapshot_from_panel(baseline),
    )
    shell._pinned = record.panel_request.public_key
    journal = ProvisioningJournal(hass)
    await journal.async_arm(record)
    if crash_point != "armed_update":
        await journal.async_retained_state(record.transaction_id, "soak")
        (code / "vendor/original.py").write_text("candidate = True\n")
    harness = _Harness()
    provisioner = harness.provisioner()
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._shell_factory = lambda _host, _password, _key: shell
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())

    async def credential(_request: object) -> str:
        return record.panel_request.root_password

    provisioner._credential_resolver = credential

    async def crash(*args: object, **kwargs: object) -> None:
        raise RuntimeError("simulated process loss")

    with monkeypatch.context() as fault:
        if crash_point in {"intent", "armed_update"}:
            fault.setattr(ProvisioningJournal, "async_begin_restore", crash)
        elif crash_point == "restore":
            original_source = panel_ops._identity_source

            async def interrupted_source() -> str:
                return (await original_source()).replace(
                    "os.replace(temporary, path)", "os._exit(76)  # disposable crash injection"
                )

            fault.setattr(panel_ops, "_identity_source", interrupted_source)
        elif crash_point == "evidence":
            fault.setattr(ProvisioningJournal, "async_complete_rollback", crash)
        else:
            await provisioner.async_rollback(record.transaction_id)
            fault.setattr(ProvisioningJournal, "async_remove_retained", crash)
        with pytest.raises((PanelProvisioningError, RuntimeError)):
            if crash_point == "finalize":
                await provisioner.async_finalize(record.transaction_id)
            else:
                await provisioner.async_rollback(record.transaction_id)
    # A new journal view and the existing runner settle durable intent after restart.
    provisioner._journal = ProvisioningJournal(hass)
    await provisioner.async_recover()
    assert await provisioner._journal.async_load() is None
    retained = await provisioner._journal.async_retained(record.transaction_id)
    if crash_point == "finalize":
        assert retained is None
        assert not list((shell.panel / ".rollback").glob("*/complete.json"))
    else:
        assert retained is not None and retained.state == "restored"
    assert (code / "vendor/original.py").read_text() == "original = True\n"


async def test_recovery_cancellation_settles_remote_child_before_return(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.fakes import FakePanelProcess, FakeShell

    process = FakePanelProcess(settled=False)
    shell = FakeShell(processes={"restore-fixture": process})
    await shell.connect()
    close = AsyncMock(wraps=shell.close)
    monkeypatch.setattr(shell, "close", close)
    task = asyncio.create_task(
        panel_ops._provisioning_run(shell, "restore-fixture", "rollback_restore_failed")
    )
    await asyncio.sleep(0)
    assert not task.done(), "restore must own a settleable remote process"
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert process.terminate_count == 1
    assert not process.running
    close.assert_awaited_once()


async def test_finalize_resumes_after_partial_artifact_deletion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install(release=True)
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    original_source = panel_ops._identity_source

    async def interrupted_source() -> str:
        return (await original_source()).replace(
            "shutil.rmtree(directory)",
            "(directory / 'complete.json').unlink(); os._exit(77)",
        )

    with monkeypatch.context() as fault:
        fault.setattr(panel_ops, "_identity_source", interrupted_source)
        with pytest.raises(panel_ops.PanelOpError):
            await panel_ops.finalize_baseline(shell, snapshot)
    await panel_ops.finalize_baseline(shell, snapshot)
    assert not (code / ".rollback-retained").exists()
    assert list((shell.panel / ".rollback").iterdir()) == []


async def test_capture_crash_before_publication_never_authorizes_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install()
    snapshot = await panel_ops.snapshot_panel(shell)
    original_source = panel_ops._identity_source

    async def interrupted_source() -> str:
        return (await original_source()).replace(
            "os.rename(temporary, destination)", "os._exit(78)"
        )

    with monkeypatch.context() as fault:
        fault.setattr(panel_ops, "_identity_source", interrupted_source)
        with pytest.raises(panel_ops.PanelOpError):
            await panel_ops.capture_baseline(shell, snapshot)
    assert not await panel_ops.baseline_retained(shell)
    with pytest.raises(panel_ops.PanelOpError, match="baseline_incomplete"):
        await panel_ops.verify_baseline(shell, snapshot)
    assert (code / "vendor/original.py").read_text() == "original = True\n"


async def test_uninstall_cannot_destroy_retained_recovery_artifacts(tmp_path: Path) -> None:
    shell = RehearsalShell(tmp_path)
    code = shell.install()
    await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    with pytest.raises(panel_ops.PanelOpError, match="baseline_retained_finalize_first"):
        await panel_ops.uninstall(shell)
    assert (code / "vendor/original.py").read_text() == "original = True\n"


async def test_operator_diagnostics_exposes_name_and_state_without_private_data(
    hass: HomeAssistant,
    tmp_path: Path,
) -> None:
    from custom_components.brilliant_mqtt.diagnostics import _async_provisioning_diagnostics

    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(_record(), prior_snapshot=stored_snapshot_from_panel(snapshot))
    await ProvisioningJournal(hass).async_arm(record)
    output = await _async_provisioning_diagnostics(hass)
    assert output["retained"] == [
        {
            "name": str(record.transaction_id),
            "panel": "office",
            "state": "armed",
            "recovery_deployment_id": None,
        }
    ]
    encoded = json.dumps(output)
    assert record.panel_request.root_password not in encoded
    assert "environment_file" not in encoded and "public_key" not in encoded


async def test_overall_recovery_deadline_covers_connection_and_reconciliation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from custom_components.brilliant_mqtt import panel_provisioner

    entered, release = asyncio.Event(), asyncio.Event()
    provisioner = _Harness().provisioner()
    deadlines: list[asyncio.Timeout] = []
    timeout = asyncio.timeout

    def controlled_timeout(seconds: float | None) -> asyncio.Timeout:
        if seconds == panel_provisioner.RECOVERY_TIMEOUT_SECONDS:
            deadline = timeout(None)
            deadlines.append(deadline)
            return deadline
        return timeout(seconds)

    async def stalled(_progress: object) -> None:
        entered.set()
        await release.wait()

    monkeypatch.setattr(provisioner, "_async_recover_current", stalled)
    monkeypatch.setattr(asyncio, "timeout", controlled_timeout)
    task = asyncio.create_task(provisioner.async_recover())
    await entered.wait()
    try:
        assert deadlines, "the 300s recovery deadline must include connect and retained intent"
        deadlines[0].reschedule(asyncio.get_running_loop().time())
        with pytest.raises(PanelProvisioningError, match="rollback_deadline_exceeded"):
            await task
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)


async def test_other_transaction_is_rejected_before_persisting_restore_intent(
    hass: HomeAssistant,
    tmp_path: Path,
) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import ProvisioningJournalError

    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(_record(), prior_snapshot=stored_snapshot_from_panel(snapshot))
    journal = ProvisioningJournal(hass)
    await journal.async_arm(record)
    await journal.async_retained_state(record.transaction_id, "soak")
    other = replace(_record(), transaction_id=uuid4())
    await journal.async_create(other)
    provisioner = _Harness().provisioner()
    provisioner._journal = journal

    async def credential(_request: object) -> str:
        return record.panel_request.root_password

    provisioner._credential_resolver = credential
    with pytest.raises((PanelProvisioningError, ProvisioningJournalError)):
        await provisioner.async_rollback(record.transaction_id)
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "soak"
    assert await journal.async_load() == other


@pytest.mark.parametrize(
    "watchdogs,already_off",
    [
        ((), False),
        (("wifi_watchdog",), False),
        (("bus_watchdog",), False),
        (("wifi_watchdog", "bus_watchdog"), False),
        (("wifi_watchdog", "bus_watchdog"), True),
    ],
)
async def test_stopped_pre_ordinal_bridge_recovers_only_through_canaried_update(
    hass: HomeAssistant,
    tmp_path: Path,
    payload_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    watchdogs: tuple[str, ...],
    already_off: bool,
) -> None:
    """Documented #181 recovery: repair is blocked; uninstall + update is canaried."""
    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt import fleet_manager
    from custom_components.brilliant_mqtt.const import CONF_COMPONENTS, CONF_SSH_HOST_KEY
    from tests.test_manager import _fleet_panel_manager
    from tests.test_panel_provisioner import _FakeObserver, _health

    (payload_dir / "VERSION").write_text("0.11.0")
    (payload_dir / "RELEASE_ORDINAL").write_text("2\n")
    shell = RehearsalShell(tmp_path / "panel")
    shell.install()
    states: dict[str, list[bool]] = {"brilliant-mqtt": [True, False]}
    selected: dict[str, bool] = {"bridge": True}
    for watchdog in watchdogs:
        service = "brilliant-" + watchdog.replace("_", "-")
        package = shell.panel / f"{watchdog}/brilliant_{watchdog}"
        package.mkdir(parents=True)
        (package / "run.py").write_text("old_watchdog = True\n")
        (shell.panel / f"{watchdog}/VERSION").write_text("0.10.2\n")
        template = Path(__file__).parents[2] / "deploy" / f"{service}.service"
        (shell.units / f"{service}.service").write_text(shell.translate(template.read_text()))
        states[service] = [True, True]
        selected[watchdog] = not already_off
    shell.state.write_text(json.dumps(states))
    shell._pinned = _record().panel_request.public_key
    _, manager = _fleet_panel_manager(
        hass,
        panel_overrides={CONF_SSH_HOST_KEY: shell._pinned, CONF_COMPONENTS: selected},
    )
    await shell.connect()
    journal = ProvisioningJournal(hass)
    provisioner = _Harness().provisioner(manager._ssh_lock)
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())
    monkeypatch.setattr(fleet_manager, "_get_recovery_provisioner", lambda _hass: provisioner)
    monkeypatch.setattr(manager, "_connect_for_repair", AsyncMock(return_value=shell))
    monkeypatch.setattr(
        manager, "_async_stage_broker_ca", AsyncMock(return_value="MQTT_TLS_ENABLED=0\n")
    )
    try:
        with pytest.raises(HomeAssistantError) as raised:
            await manager.async_update_agent()
        assert raised.value.translation_placeholders
        assert "baseline_correlation_unsupported" in raised.value.translation_placeholders["error"]
        await manager.async_repair(trigger="button")
        assert manager.problem_reason and "release_identity_blocked" in manager.problem_reason
        legacy = (await panel_ops._read_release_identities(shell))["bridge"]
        assert legacy is not None and legacy.version == "0.10.2"
        for watchdog in watchdogs:
            # Explicit turn-off retries removal even if HA already reports off.
            await manager.async_remove_component(watchdog)
            assert not (
                shell.units / ("brilliant-" + watchdog.replace("_", "-") + ".service")
            ).exists()
            assert manager.store.data[CONF_COMPONENTS][watchdog] is False
        await manager.async_uninstall()
        await manager.async_update_agent()
        installed = (await panel_ops._read_release_identities(shell))["bridge"]
        assert installed is not None
        assert (installed.version, installed.release_ordinal) == ("0.11.0", 2)
        retained = await journal.async_retained_records()
        assert len(retained) == 1 and retained[0].state == "soak"
        for watchdog in watchdogs:
            # The soak baseline freezes core code (#220): finalize before enabling.
            with pytest.raises(panel_ops.PanelOpError, match="baseline_retained_finalize_first"):
                await manager.async_install_component(watchdog)
            assert (await panel_ops._read_release_identities(shell))[watchdog] is None
        provisioner._credential_resolver = AsyncMock(return_value="SECRET-password")
        provisioner._shell_factory = lambda *_args: shell
        await provisioner.async_finalize(retained[0].record.transaction_id)
        await shell.connect()
        for watchdog in watchdogs:
            await manager.async_install_component(watchdog)
            reinstalled = (await panel_ops._read_release_identities(shell))[watchdog]
            assert reinstalled is not None
            assert (reinstalled.version, reinstalled.release_ordinal) == ("0.11.0", 2)
    finally:
        await manager.async_shutdown()


@pytest.mark.parametrize(
    ("selected_watchdog", "pilot"), [(False, False), (True, False), (True, True)]
)
async def test_manager_update_cannot_reach_ca_without_durable_complete_baseline(
    hass: HomeAssistant,
    tmp_path: Path,
    payload_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
    selected_watchdog: bool,
    pilot: bool,
) -> None:
    from custom_components.brilliant_mqtt import fleet_manager
    from custom_components.brilliant_mqtt.const import CONF_COMPONENTS, CONF_SSH_HOST_KEY
    from tests.test_manager import _fleet_panel_manager
    from tests.test_panel_provisioner import _FakeObserver, _health

    shell = RehearsalShell(tmp_path / "panel")
    shell.install()
    if selected_watchdog:
        package = shell.panel / "wifi_watchdog/brilliant_wifi_watchdog"
        package.mkdir(parents=True)
        (package / "run.py").write_text("old_watchdog = True\n")
        (shell.panel / "wifi_watchdog/VERSION").write_text("0.10.2\n")
        template = Path(__file__).parents[2] / "deploy/brilliant-wifi-watchdog.service"
        (shell.units / "brilliant-wifi-watchdog.service").write_text(
            shell.translate(template.read_text())
        )
        shell.state.write_text(
            json.dumps({"brilliant-mqtt": [True, True], "brilliant-wifi-watchdog": [True, True]})
        )
    shell._pinned = _record().panel_request.public_key
    if pilot:
        monkeypatch.setenv(incumbent_health.PILOT_ENV, _record().panel_request.fingerprint)
    _, manager = _fleet_panel_manager(
        hass,
        panel_overrides={
            CONF_SSH_HOST_KEY: shell._pinned,
            CONF_COMPONENTS: {"bridge": True, "wifi_watchdog": selected_watchdog},
        },
    )
    await shell.connect()
    with pytest.raises(panel_ops.ReleaseIdentityBlocked) as blocked:
        async with panel_ops.release_transaction(
            shell,
            str(payload_dir),
            panel="office",
            components=("wifi_watchdog",) if selected_watchdog else (),
        ):
            pytest.fail("legacy ordinal must require explicit approval")
    journal = ProvisioningJournal(hass)
    provisioner = _Harness().provisioner(manager._ssh_lock)
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())
    monkeypatch.setattr(fleet_manager, "_get_recovery_provisioner", lambda _hass: provisioner)
    monkeypatch.setattr(manager, "_connect_for_repair", AsyncMock(return_value=shell))
    original_ca = manager._async_stage_broker_ca
    reached = asyncio.Event()

    async def stage_ca(active_shell: PanelShell) -> str:
        record = await journal.async_load()
        assert record is not None and record.phase is ProvisioningPhase.ACTIVATION_PENDING
        assert record.prior_snapshot.baseline is not None
        if pilot:
            assert shell.commands.count("systemctl restart brilliant-mqtt") == 1
            identities = record.prior_snapshot.baseline.identities
            rotated = identities["bridge"].deployment_id
            assert rotated and rotated != "b" * 32 and rotated != record.transaction_id.hex
            assert identities["wifi_watchdog"].deployment_id == rotated
        retained = await journal.async_retained(record.transaction_id)
        assert retained is not None and retained.state == "armed"
        reached.set()
        return await original_ca(active_shell)

    monkeypatch.setattr(manager, "_async_stage_broker_ca", stage_ca)
    try:
        await manager.async_update_agent(release_override=blocked.value.override)
        assert reached.is_set()
        assert await journal.async_load() is None
        retained_records = await journal.async_retained_records()
        assert len(retained_records) == 1 and retained_records[0].state == "soak"
        if selected_watchdog:
            assert (shell.panel / "wifi_watchdog/brilliant_wifi_watchdog/run.py").read_bytes() == (
                payload_dir / "wifi_watchdog/brilliant_wifi_watchdog/run.py"
            ).read_bytes()
    finally:
        await manager.async_shutdown()


async def test_ownerless_finalization_marker_is_backward_compatible_and_requires_verified_restore(
    hass: HomeAssistant, tmp_path: Path
) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import RetainedRollback

    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=ProvisioningOperation.INSTALL,
        prior_snapshot=stored_snapshot_from_panel(snapshot),
    )
    old = RetainedRollback(record, "restored", "a" * 32)
    assert RetainedRollback._from_storage(old._to_storage()) == old
    journal = ProvisioningJournal(hass)
    await journal.async_arm(record)
    await journal.async_retained_state(record.transaction_id, "restored", evidence="a" * 32)
    expected = await journal.async_retained(record.transaction_id)
    assert expected is not None
    marked = await journal.async_begin_ownerless_finalize(expected)
    assert marked.finalization_origin == "ownerless_restored"
    assert marked.state == "finalizing"
    assert RetainedRollback._from_storage(marked._to_storage()) == marked
    assert "root_password" not in json.dumps(marked._to_storage())
    assert record.panel_request.root_password not in json.dumps(marked._to_storage())


@pytest.mark.parametrize(
    "state", ["armed", "soak", "restore_requested", "rollback_failed", "finalizing"]
)
async def test_ownerless_finalization_refuses_unverified_or_unmarked_state(
    hass: HomeAssistant, tmp_path: Path, state: str
) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import (
        ProvisioningJournalError,
        RetainedRollback,
    )

    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=ProvisioningOperation.INSTALL,
        prior_snapshot=stored_snapshot_from_panel(snapshot),
    )
    journal = ProvisioningJournal(hass)
    retained = RetainedRollback(record, state, "a" * 32)
    await journal._async_retained_save({str(record.transaction_id): retained})
    with pytest.raises(ProvisioningJournalError):
        await journal.async_begin_ownerless_finalize(retained)
    assert await journal.async_retained(record.transaction_id) == retained


@pytest.mark.parametrize("absent", [False, True])
async def test_ownerless_finalize_settles_cancel_and_requires_fresh_retry_after_failure(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, absent: bool
) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import RetainedRollback
    from custom_components.brilliant_mqtt.shell import HostIdentity

    shell = RehearsalShell(tmp_path)
    if absent:
        shell.state.write_text(json.dumps({"brilliant-mqtt": [False, False]}))
    else:
        shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=ProvisioningOperation.INSTALL,
        prior_snapshot=stored_snapshot_from_panel(snapshot),
    )
    retained = RetainedRollback(record, "restored", None if absent else "a" * 32)
    journal = ProvisioningJournal(hass)
    await journal._async_retained_save({str(record.transaction_id): retained})
    provisioner = _Harness().provisioner()
    provisioner._journal, provisioner._operations = journal, panel_ops
    provisioner._retained_owner_exists = AsyncMock(return_value=False)
    identity = HostIdentity(record.panel_request.public_key, record.panel_request.fingerprint)
    provisioner._identity_fetcher = AsyncMock(return_value=identity)
    shell._pinned = identity.public_key
    passwords: list[str] = []

    def fresh_shell(_host: str, password: str, _key: str) -> PanelShell:
        passwords.append(password)
        return shell

    provisioner._shell_factory = fresh_shell
    provisioner._credential_resolver = AsyncMock(side_effect=AssertionError("must reauthenticate"))
    original = panel_ops.finalize_baseline

    async def interrupted(transport: PanelShell, state: panel_ops.PanelSnapshot) -> None:
        await original(transport, state)
        raise RuntimeError("SECRET interrupted finalization")

    monkeypatch.setattr(panel_ops, "finalize_baseline", interrupted)
    with pytest.raises(PanelProvisioningError, match="cleanup_failed"):
        await provisioner.async_finalize_ownerless_restored(
            retained, "moved-panel", "fresh-secret", identity
        )
    marked = await journal.async_retained(record.transaction_id)
    assert marked is not None and marked.finalization_origin == "ownerless_restored"
    assert "fresh-secret" not in json.dumps(marked._to_storage())
    with pytest.raises(
        PanelProvisioningError, match="ownerless_finalize_reauthentication_required"
    ):
        await provisioner.async_recover()
    provisioner._credential_resolver.assert_not_awaited()

    entered, release = asyncio.Event(), asyncio.Event()

    async def stalled(transport: PanelShell, state: panel_ops.PanelSnapshot) -> None:
        entered.set()
        await release.wait()
        await original(transport, state)

    monkeypatch.setattr(panel_ops, "finalize_baseline", stalled)
    task = asyncio.create_task(
        provisioner.async_finalize_ownerless_restored(
            marked, "moved-panel", "fresh-secret-again", identity
        )
    )
    await entered.wait()
    try:
        task.cancel()
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done() and provisioner._lock.locked()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        release.set()
        await asyncio.gather(task, return_exceptions=True)
    assert not provisioner._lock.locked()
    assert passwords == ["fresh-secret", "fresh-secret-again"]
    assert await journal.async_retained(record.transaction_id) is None
    assert await journal.async_load() is None
    from tests.test_config_flow import _fleet_entry, _start_subentry_confirm

    entry = _fleet_entry(hass)
    retry = await _start_subentry_confirm(hass, entry, identity=identity)
    assert retry["step_id"] == "panel_confirm"
    hass.config_entries.subentries.async_abort(retry["flow_id"])


@pytest.mark.parametrize("mutation", ["active", "owner", "changed", "unverified", "update"])
async def test_ownerless_finalize_admission_refuses_before_password(
    hass: HomeAssistant, tmp_path: Path, mutation: str
) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import RetainedRollback
    from custom_components.brilliant_mqtt.shell import HostIdentity

    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=ProvisioningOperation.INSTALL,
        prior_snapshot=stored_snapshot_from_panel(snapshot),
    )
    assert RetainedRollback(record, "restored", "a" * 32).ownerless_finalization_allowed
    retained = RetainedRollback(record, "restored", None if mutation == "unverified" else "a" * 32)
    if mutation == "update":
        retained = replace(retained, record=replace(record, operation=ProvisioningOperation.UPDATE))
    journal = ProvisioningJournal(hass)
    await journal._async_retained_save({str(record.transaction_id): retained})
    if mutation == "active":
        await journal.async_create(record)
    expected = replace(retained, state="restored")
    if mutation == "changed":
        await journal.async_retained_state(record.transaction_id, "rollback_failed")
    provisioner = _Harness().provisioner()
    provisioner._journal = journal
    provisioner._retained_owner_exists = AsyncMock(return_value=mutation == "owner")
    provisioner._shell_factory = AsyncMock(side_effect=AssertionError("must not offer password"))
    identity = HostIdentity(record.panel_request.public_key, record.panel_request.fingerprint)
    with pytest.raises(PanelProvisioningError, match="ownerless_recovery_unavailable"):
        await provisioner.async_finalize_ownerless_restored(
            expected, record.panel_request.host, "fresh", identity
        )
    provisioner._shell_factory.assert_not_called()


@pytest.mark.parametrize("bad", ["unknown_key", "bad_origin", "wrong_state", "wrong_operation"])
def test_ownerless_marker_parser_refuses_invalid_authority(bad: str) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import (
        ProvisioningJournalError,
        RetainedRollback,
    )
    from custom_components.brilliant_mqtt.release_identity import RollbackBaseline

    record = _record()
    record = replace(
        record,
        prior_snapshot=replace(
            record.prior_snapshot, baseline=RollbackBaseline("c" * 32, "d" * 64, {})
        ),
    )
    raw = RetainedRollback(record, "restored", "a" * 32)._to_storage()
    raw["finalization_origin"] = "ownerless_restored"
    raw["state"] = "finalizing"
    if bad == "unknown_key":
        raw["unexpected"] = True
    elif bad == "bad_origin":
        raw["finalization_origin"] = "soak"
    elif bad == "wrong_state":
        raw["state"] = "rollback_failed"
    else:
        inner = raw["record"]
        assert isinstance(inner, dict)
        inner["operation"] = "update"
    with pytest.raises(ProvisioningJournalError):
        RetainedRollback._from_storage(raw)


async def test_ownerless_pending_connection_failure_diagnostics_preserve_armed_baseline(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from custom_components.brilliant_mqtt.panel_provisioner import (
        TransactionLookup,
        TransactionLookupState,
    )

    shell = RehearsalShell(tmp_path)
    code = shell.install()
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        panel_request=replace(_record().panel_request, selected_components=("bridge",)),
        prior_snapshot=stored_snapshot_from_panel(snapshot),
    )
    journal = ProvisioningJournal(hass)
    await journal.async_create(record)
    for phase in (
        ProvisioningPhase.ACTIVATION_PENDING,
        ProvisioningPhase.ACTIVATED,
        ProvisioningPhase.VERIFYING,
        ProvisioningPhase.PENDING_CONFIG_COMMIT,
    ):
        record = await journal.async_transition(record.transaction_id, phase)
    shell._pinned = record.panel_request.public_key
    harness = _Harness()
    harness.lookup = TransactionLookup(TransactionLookupState.FLOW_ABORTED_OR_ABSENT)
    provisioner = harness.provisioner()
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._shell_factory = lambda _host, _password, _key: shell
    monkeypatch.setattr(shell, "connect", AsyncMock(side_effect=OSError("SECRET connection data")))
    with pytest.raises(PanelProvisioningError, match="recovery_connection_failed"):
        await provisioner.async_recover()
    restarted = ProvisioningJournal(hass)
    remaining = await restarted.async_load()
    assert remaining is not None
    assert remaining.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT
    retained = await restarted.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "armed"
    assert not retained.ownerless_finalization_allowed
    from custom_components.brilliant_mqtt.diagnostics import _async_provisioning_diagnostics

    diagnostics = await _async_provisioning_diagnostics(hass)
    assert diagnostics["name"] == str(record.transaction_id)
    assert diagnostics["panel"] == record.panel_request.slug
    assert diagnostics["operation"] == record.operation.value
    # #214: the pre-restore failure is durable, typed and allowlisted.
    assert diagnostics["last_error"] == {"stage": "recovery", "code": "recovery_connection_failed"}
    assert "SECRET" not in json.dumps(diagnostics)
    assert (code / "vendor/original.py").read_text() == "original = True\n"


# --- #214: an interrupted ownerless install journal must be settleable ---------

_MOVED_HOST = "moved-office.iot.example"
_FRESH_PASSWORD = "fresh-root-password"


async def _stuck_ownerless_install(
    hass: HomeAssistant, tmp_path: Path, *, staged_version: str = "0.11.2"
) -> tuple[RehearsalShell, ProvisioningRecord]:
    """The #214 state: first install interrupted at pending_config_commit, no owner."""
    shell = RehearsalShell(tmp_path)
    shell.state.write_text(json.dumps({"brilliant-mqtt": [False, False]}))
    snapshot = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    record = replace(
        _record(),
        operation=ProvisioningOperation.INSTALL,
        staged_version=staged_version,
        panel_request=replace(
            _record().panel_request,
            selected_components=("bridge", "wifi_watchdog", "bus_watchdog"),
        ),
        prior_snapshot=stored_snapshot_from_panel(snapshot),
    )
    journal = ProvisioningJournal(hass)
    await journal.async_create(record)
    for phase in (
        ProvisioningPhase.ACTIVATION_PENDING,
        ProvisioningPhase.ACTIVATED,
        ProvisioningPhase.VERIFYING,
        ProvisioningPhase.PENDING_CONFIG_COMMIT,
    ):
        record = await journal.async_transition(record.transaction_id, phase)
    shell._pinned = record.panel_request.public_key
    return shell, record


def _routed_provisioner(
    hass: HomeAssistant,
    routes: dict[tuple[str, str], PanelShell],
    calls: list[tuple[str, str]],
    *,
    dead_error: Exception | None = None,
) -> PanelProvisioner:
    """Real journal and recipes; only listed (host, password) pairs reach the panel."""
    from custom_components.brilliant_mqtt.panel_provisioner import (
        TransactionLookup,
        TransactionLookupState,
    )
    from tests.fakes import FakeShell
    from tests.test_panel_provisioner import _FakeObserver, _health

    harness = _Harness()
    harness.lookup = TransactionLookup(TransactionLookupState.FLOW_ABORTED_OR_ABSENT)
    provisioner = harness.provisioner()
    provisioner._journal = ProvisioningJournal(hass)
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())
    provisioner._retained_owner_exists = AsyncMock(return_value=False)

    def factory(host: str, password: str, key: str) -> PanelShell:
        calls.append((host, password))
        routed = routes.get((host, password))
        if routed is not None:
            return routed
        return FakeShell(connect_error=dead_error or OSError("SECRET no route"), pinned=key)

    provisioner._shell_factory = factory
    return provisioner


def _identity_for(record: ProvisioningRecord) -> HostIdentity:
    return HostIdentity(record.panel_request.public_key, record.panel_request.fingerprint)


async def test_recovery_after_integration_upgrade_uses_journal_recorded_candidate(
    hass: HomeAssistant, tmp_path: Path
) -> None:
    """Reporter hypothesis refuted: recovery never rebuilds from the current bundle."""
    shell, record = await _stuck_ownerless_install(hass, tmp_path, staged_version="0.11.2")
    stored = record.panel_request
    calls: list[tuple[str, str]] = []
    provisioner = _routed_provisioner(hass, {(stored.host, stored.root_password): shell}, calls)
    # The currently bundled payload is a different release (0.7.0 in the harness).
    provisioner._release_provider = AsyncMock(side_effect=AssertionError("bundle not needed"))
    await provisioner.async_recover()
    journal = ProvisioningJournal(hass)
    assert await journal.async_load() is None
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "restored"
    assert retained.ownerless_finalization_allowed
    target = f"releases/0.11.2--{record.transaction_id.hex}"
    assert any(target in command for command in shell.commands)
    provisioner._release_provider.assert_not_awaited()


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        ("unreachable", "recovery_connection_failed"),
        ("password", "panel_authentication_failed"),
        ("host_key", "panel_identity_mismatch"),
        ("pin", "panel_identity_mismatch"),
        ("artifact", "recovery_artifact_invalid"),
        ("bad_address", "recovery_connection_failed"),
        ("bad_pin", "panel_identity_mismatch"),
    ],
)
async def test_pre_restore_recovery_failure_is_typed_durable_and_never_erases(
    hass: HomeAssistant, tmp_path: Path, failure: str, code: str
) -> None:
    import asyncssh

    from custom_components.brilliant_mqtt.diagnostics import _async_provisioning_diagnostics
    from custom_components.brilliant_mqtt.provisioning_journal import StoredJournalError
    from tests.fakes import FakeShell

    shell, record = await _stuck_ownerless_install(hass, tmp_path)
    stored = record.panel_request
    calls: list[tuple[str, str]] = []
    errors: dict[str, Exception] = {
        "unreachable": OSError("SECRET no route"),
        "password": asyncssh.PermissionDenied("SECRET rejected"),
        "host_key": asyncssh.HostKeyNotVerifiable("SECRET changed key"),
    }
    provisioner = _routed_provisioner(hass, {}, calls, dead_error=errors.get(failure))
    if failure == "pin":
        provisioner._shell_factory = lambda _h, _p, _k: FakeShell(pinned="ssh-ed25519 OTHER")
    if failure in {"bad_address", "bad_pin"}:
        # Shell construction failures: an unusable address is connection-level,
        # only a malformed pin is an identity failure.
        construction = PanelIdentityError(
            "invalid_host" if failure == "bad_address" else "host_key_malformed"
        )

        def refuse(_host: str, _password: str, _key: str) -> PanelShell:
            raise construction

        provisioner._shell_factory = refuse
    if failure == "artifact":
        provisioner._staged_release_factory = lambda version, transaction, _components: (
            panel_ops.StagedRelease(
                version,
                transaction,
                f"/var/brilliant-mqtt/releases/{version}--{transaction.hex}",
                ("bridge",),
            )
        )
    for _restart in range(2):
        with pytest.raises(PanelProvisioningError) as raised:
            await provisioner.async_recover()
        assert raised.value.code == code
        journal = ProvisioningJournal(hass)
        remaining = await journal.async_load()
        assert remaining is not None
        assert remaining.phase is ProvisioningPhase.PENDING_CONFIG_COMMIT
        assert remaining.last_error == StoredJournalError(stage="recovery", code=code)
        retained = await journal.async_retained(record.transaction_id)
        assert retained is not None and retained.state == "armed"
    diagnostics = await _async_provisioning_diagnostics(hass)
    assert diagnostics["last_error"] == {"stage": "recovery", "code": code}
    assert "SECRET" not in json.dumps(diagnostics)
    assert stored.root_password not in json.dumps(diagnostics)


async def test_ownerless_flow_authority_recovers_stuck_install_then_finalizes(
    hass: HomeAssistant, tmp_path: Path
) -> None:
    """Fresh credentials at the panel's current address settle the #214 journal."""
    shell, record = await _stuck_ownerless_install(hass, tmp_path)
    calls: list[tuple[str, str]] = []
    provisioner = _routed_provisioner(hass, {(_MOVED_HOST, _FRESH_PASSWORD): shell}, calls)
    identity = _identity_for(record)
    provisioner._identity_fetcher = AsyncMock(return_value=identity)
    with pytest.raises(PanelProvisioningError, match="recovery_connection_failed"):
        await provisioner.async_recover()
    journal = ProvisioningJournal(hass)
    stuck = await journal.async_load()
    assert stuck is not None

    await provisioner.async_recover_ownerless_journal(stuck, _MOVED_HOST, _FRESH_PASSWORD, identity)

    assert await journal.async_load() is None
    retained = await journal.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "restored"
    assert retained.ownerless_finalization_allowed
    assert _FRESH_PASSWORD not in json.dumps(retained._to_storage())
    provisioner._identity_fetcher.assert_awaited_with(_MOVED_HOST)
    # The existing verified-restored path is the only one that removes the baseline.
    await provisioner.async_finalize_ownerless_restored(
        retained, _MOVED_HOST, _FRESH_PASSWORD, identity
    )
    assert await journal.async_retained(record.transaction_id) is None
    assert calls[-1] == (_MOVED_HOST, _FRESH_PASSWORD)


@pytest.mark.parametrize(
    "refusal", ["changed", "owner", "flow_pending", "identity", "update", "soak"]
)
async def test_ownerless_journal_recovery_refuses_before_offering_password(
    hass: HomeAssistant, tmp_path: Path, refusal: str
) -> None:
    from custom_components.brilliant_mqtt.panel_provisioner import (
        TransactionLookup,
        TransactionLookupState,
    )

    shell, record = await _stuck_ownerless_install(hass, tmp_path)
    calls: list[tuple[str, str]] = []
    provisioner = _routed_provisioner(hass, {(_MOVED_HOST, _FRESH_PASSWORD): shell}, calls)
    identity = _identity_for(record)
    provisioner._identity_fetcher = AsyncMock(return_value=identity)
    journal = ProvisioningJournal(hass)
    expected = await journal.async_load()
    assert expected is not None
    expected_code = "ownerless_recovery_unavailable"
    if refusal == "changed":
        expected = replace(expected, phase=ProvisioningPhase.VERIFYING)
    elif refusal == "owner":
        provisioner._retained_owner_exists = AsyncMock(return_value=True)
    elif refusal == "flow_pending":
        provisioner._transaction_lookup = AsyncMock(
            return_value=TransactionLookup(TransactionLookupState.FLOW_PENDING)
        )
    elif refusal == "identity":
        provisioner._identity_fetcher = AsyncMock(
            return_value=HostIdentity(
                "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIG/koBYdTnHujqIpcXlQkQqzGBoZJ6Y4rm22iGIdAu4B",
                "SHA256:8mIRtm2GlHfcML0pUZInHQk3nT+hlkTq4k2FGR/Y0KM",
            )
        )
        expected_code = "panel_identity_mismatch"
    elif refusal == "update":
        expected = replace(expected, operation=ProvisioningOperation.UPDATE)
    else:
        await journal.async_retained_state(record.transaction_id, "soak")
    before = await journal.async_load()
    with pytest.raises(PanelProvisioningError) as raised:
        await provisioner.async_recover_ownerless_journal(
            expected, _MOVED_HOST, _FRESH_PASSWORD, identity
        )
    assert raised.value.code == expected_code
    assert calls == []
    assert await journal.async_load() == before


async def test_restart_during_ownerless_recovery_stays_durable_and_resumable(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shell, record = await _stuck_ownerless_install(hass, tmp_path)
    calls: list[tuple[str, str]] = []
    provisioner = _routed_provisioner(hass, {(_MOVED_HOST, _FRESH_PASSWORD): shell}, calls)
    identity = _identity_for(record)
    provisioner._identity_fetcher = AsyncMock(return_value=identity)
    stuck = await ProvisioningJournal(hass).async_load()
    assert stuck is not None

    async def process_loss(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("SECRET simulated HA restart")

    with monkeypatch.context() as fault:
        fault.setattr(panel_ops, "rollback_snapshot", process_loss)
        with pytest.raises(PanelProvisioningError, match="rollback_failed"):
            await provisioner.async_recover_ownerless_journal(
                stuck, _MOVED_HOST, _FRESH_PASSWORD, identity
            )
    # HA restarts: a new journal view and the background runner see durable intent.
    restarted = ProvisioningJournal(hass)
    interrupted = await restarted.async_load()
    assert interrupted is not None
    assert interrupted.operation is ProvisioningOperation.ONBOARDING_ROLLBACK
    assert interrupted.phase is ProvisioningPhase.ROLLBACK_PENDING
    retained = await restarted.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "rollback_failed"
    assert not retained.ownerless_finalization_allowed
    provisioner._journal = restarted
    with pytest.raises(PanelProvisioningError, match="recovery_connection_failed"):
        await provisioner.async_recover()  # stored address still unreachable
    assert await restarted.async_retained(record.transaction_id) == retained
    # The operator re-runs Add Brilliant panel with fresh authority.
    resumed = await restarted.async_load()
    assert resumed is not None
    await provisioner.async_recover_ownerless_journal(
        resumed, _MOVED_HOST, _FRESH_PASSWORD, identity
    )
    assert await restarted.async_load() is None
    settled = await restarted.async_retained(record.transaction_id)
    assert settled is not None and settled.state == "restored"
    assert "SECRET" not in json.dumps(settled._to_storage())


async def test_stuck_journal_blocks_unrelated_panels_with_actionable_code_and_serializes(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from uuid import UUID

    front, record = await _stuck_ownerless_install(hass, tmp_path / "front")
    back = RehearsalShell(tmp_path / "back")
    back.install()
    back_snapshot = await panel_ops.capture_baseline(back, await panel_ops.snapshot_panel(back))
    other = replace(
        _record(),
        transaction_id=UUID("66639807-c9e6-4253-8748-6c7518853685"),
        panel_request=replace(
            _record().panel_request,
            host="back.iot.example",
            slug="back",
            public_key=(
                "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIG/koBYdTnHujqIpcXlQkQqzGBoZJ6Y4rm22iGIdAu4B"
            ),
            fingerprint="SHA256:8mIRtm2GlHfcML0pUZInHQk3nT+hlkTq4k2FGR/Y0KM",
            selected_components=("bridge",),
        ),
        prior_snapshot=stored_snapshot_from_panel(back_snapshot),
    )
    journal = ProvisioningJournal(hass)
    await journal.async_arm(other)
    await journal.async_retained_state(other.transaction_id, "soak")
    back._pinned = other.panel_request.public_key
    calls: list[tuple[str, str]] = []
    provisioner = _routed_provisioner(
        hass,
        {
            (_MOVED_HOST, _FRESH_PASSWORD): front,
            ("back.iot.example", other.panel_request.root_password): back,
        },
        calls,
    )
    provisioner._credential_resolver = AsyncMock(return_value=other.panel_request.root_password)
    identity = _identity_for(record)
    provisioner._identity_fetcher = AsyncMock(return_value=identity)

    # Unrelated operations are refused with an actionable, typed reason.
    with pytest.raises(PanelProvisioningError, match="provisioning_recovery_required"):
        await provisioner.async_finalize(other.transaction_id)
    async with provisioner._lock:
        with pytest.raises(PanelProvisioningError, match="provisioning_recovery_required"):
            async with provisioner.async_managed_update(
                back,
                other.panel_request,
                other.fleet_profile,
                "0.11.3",
                subentry_id="back",
            ):
                pass
    soak = await journal.async_retained(other.transaction_id)
    assert soak is not None and soak.state == "soak"

    # Settlement holds the shared lock; the unrelated finalize waits behind it.
    entered, release = asyncio.Event(), asyncio.Event()
    original = panel_ops.rollback_snapshot

    async def held(*args: Any, **kwargs: Any) -> None:
        entered.set()
        await release.wait()
        await original(*args, **kwargs)

    monkeypatch.setattr(panel_ops, "rollback_snapshot", held)
    stuck = await journal.async_load()
    assert stuck is not None
    settle = asyncio.create_task(
        provisioner.async_recover_ownerless_journal(stuck, _MOVED_HOST, _FRESH_PASSWORD, identity)
    )
    await entered.wait()
    finalize = asyncio.create_task(provisioner.async_finalize(other.transaction_id))
    await asyncio.sleep(0.05)
    assert not finalize.done()
    release.set()
    await settle
    await finalize
    assert await journal.async_load() is None
    assert await journal.async_retained(other.transaction_id) is None
    restored = await journal.async_retained(record.transaction_id)
    assert restored is not None and restored.state == "restored"


class _ProcessLoss(BaseException):
    """A crash: not an Exception, so no handler can settle it as a failed rollback."""


async def test_crash_with_restore_intent_resumes_with_new_password_and_pin(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """HA dies right after durable restore intent; the runner resumes it on restart."""
    shell, record = await _stuck_ownerless_install(hass, tmp_path)
    stored = record.panel_request
    calls: list[tuple[str, str]] = []
    # The panel kept its address; only its root password changed.
    provisioner = _routed_provisioner(hass, {(stored.host, _FRESH_PASSWORD): shell}, calls)
    identity = _identity_for(record)
    provisioner._identity_fetcher = AsyncMock(return_value=identity)
    keys: list[str] = []
    routed = provisioner._shell_factory

    def pinned_factory(host: str, password: str, key: str) -> PanelShell:
        keys.append(key)
        return routed(host, password, key)

    provisioner._shell_factory = pinned_factory
    stuck = await ProvisioningJournal(hass).async_load()
    assert stuck is not None

    async def crash(*_args: object, **_kwargs: object) -> None:
        raise _ProcessLoss

    with monkeypatch.context() as fault:
        fault.setattr(ProvisioningJournal, "async_record_error", crash)
        with pytest.raises(PanelProvisioningError, match="recovery_failed"):
            await provisioner.async_recover_ownerless_journal(
                stuck, stored.host, _FRESH_PASSWORD, identity
            )
    restarted = ProvisioningJournal(hass)
    interrupted = await restarted.async_load()
    assert interrupted is not None
    assert interrupted.operation is ProvisioningOperation.ONBOARDING_ROLLBACK
    assert interrupted.phase is ProvisioningPhase.ROLLBACK_PENDING
    retained = await restarted.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "restore_requested"
    assert retained.compensation_password(interrupted) == _FRESH_PASSWORD
    assert _FRESH_PASSWORD not in json.dumps(retained._to_storage())
    calls.clear()
    keys.clear()
    provisioner._journal = restarted
    await provisioner.async_recover()  # background runner after restart
    assert calls == [(stored.host, _FRESH_PASSWORD)]
    assert keys == [stored.public_key]
    assert await restarted.async_load() is None
    settled = await restarted.async_retained(record.transaction_id)
    assert settled is not None and settled.state == "restored"


async def test_crash_after_verified_restore_is_settled_by_fresh_flow_authority(
    hass: HomeAssistant, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The verified-restored-but-uncleared crash window must not recreate #214."""
    from custom_components.brilliant_mqtt.provisioning_journal import (
        ownerless_journal_recovery_allowed,
    )

    shell, record = await _stuck_ownerless_install(hass, tmp_path)
    calls: list[tuple[str, str]] = []
    provisioner = _routed_provisioner(hass, {(_MOVED_HOST, _FRESH_PASSWORD): shell}, calls)
    identity = _identity_for(record)
    provisioner._identity_fetcher = AsyncMock(return_value=identity)
    stuck = await ProvisioningJournal(hass).async_load()
    assert stuck is not None

    async def crash(self: ProvisioningJournal, transaction_id: Any) -> None:
        # The verified evidence is durable; HA dies before the journal is removed.
        await self.async_retained_state(transaction_id, "restored")
        raise _ProcessLoss

    with monkeypatch.context() as fault:
        fault.setattr(ProvisioningJournal, "async_complete_absent_rollback", crash)
        with pytest.raises(PanelProvisioningError, match="recovery_failed"):
            await provisioner.async_recover_ownerless_journal(
                stuck, _MOVED_HOST, _FRESH_PASSWORD, identity
            )
    restarted = ProvisioningJournal(hass)
    provisioner._journal = restarted
    pending = await restarted.async_load()
    assert pending is not None and pending.phase is ProvisioningPhase.ROLLBACK_PENDING
    retained = await restarted.async_retained(record.transaction_id)
    assert retained is not None and retained.state == "restored"
    assert ownerless_journal_recovery_allowed(pending, retained)
    assert not ownerless_journal_recovery_allowed(
        replace(pending, phase=ProvisioningPhase.PENDING_CONFIG_COMMIT), retained
    )
    # Background recovery keeps using the dead recorded address: typed, preserved.
    with pytest.raises(PanelProvisioningError, match="recovery_connection_failed"):
        await provisioner.async_recover()
    assert await restarted.async_retained(record.transaction_id) == retained
    resumed = await restarted.async_load()
    assert resumed is not None
    with monkeypatch.context() as guard:
        guard.setattr(
            panel_ops, "rollback_snapshot", AsyncMock(side_effect=AssertionError("re-restore"))
        )
        await provisioner.async_recover_ownerless_journal(
            resumed, _MOVED_HOST, _FRESH_PASSWORD, identity
        )
    assert await restarted.async_load() is None
    settled = await restarted.async_retained(record.transaction_id)
    assert settled == retained and settled.ownerless_finalization_allowed
    assert calls[-1] == (_MOVED_HOST, _FRESH_PASSWORD)
    await provisioner.async_finalize_ownerless_restored(
        settled, _MOVED_HOST, _FRESH_PASSWORD, identity
    )
    assert await restarted.async_retained(record.transaction_id) is None


async def test_flow_attempt_tolerates_new_error_and_keeps_background_error(
    hass: HomeAssistant, tmp_path: Path
) -> None:
    import asyncssh

    from custom_components.brilliant_mqtt.provisioning_journal import StoredJournalError

    shell, record = await _stuck_ownerless_install(hass, tmp_path)
    calls: list[tuple[str, str]] = []
    provisioner = _routed_provisioner(
        hass,
        {(_MOVED_HOST, _FRESH_PASSWORD): shell},
        calls,
        dead_error=asyncssh.PermissionDenied("SECRET wrong fresh password"),
    )
    identity = _identity_for(record)
    provisioner._identity_fetcher = AsyncMock(return_value=identity)
    journal = ProvisioningJournal(hass)
    stale = await journal.async_load()
    assert stale is not None
    background = StoredJournalError(stage="recovery", code="recovery_connection_failed")
    await journal.async_record_error(record.transaction_id, background)
    # A mistyped fresh password is shown in the flow, not saved over the diagnosis.
    with pytest.raises(PanelProvisioningError, match="panel_authentication_failed"):
        await provisioner.async_recover_ownerless_journal(stale, _MOVED_HOST, "mistyped", identity)
    current = await journal.async_load()
    assert current is not None and current.last_error == background
    # A selection made before a new error was recorded remains valid.
    await provisioner.async_recover_ownerless_journal(stale, _MOVED_HOST, _FRESH_PASSWORD, identity)
    assert await journal.async_load() is None


# --- #226: crash-looping core units --------------------------------------------


def _rollback_entries(shell: RehearsalShell) -> list[Path]:
    parent = shell.panel / ".rollback"
    return sorted(parent.iterdir()) if parent.exists() else []


def _release_pins(shell: RehearsalShell) -> list[Path]:
    return list(shell.panel.glob("releases/*/.rollback-retained"))


@pytest.mark.parametrize("release", [False, True], ids=["legacy", "release_link"])
async def test_transient_activating_flip_still_matches_capture_resnapshot(
    tmp_path: Path, release: bool
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install(release=release)
    snapshot = await panel_ops.snapshot_panel(shell)
    shell.queue_samples("brilliant-mqtt", "activating|start|0", "active|running|0")

    captured = await panel_ops.capture_baseline(shell, snapshot)

    assert captured.baseline is not None
    assert replace(captured, baseline=None) == snapshot


@pytest.mark.parametrize("release", [False, True], ids=["legacy", "release_link"])
async def test_stuck_crash_loop_is_refused_before_any_baseline(
    tmp_path: Path, release: bool
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install(release=release)
    shell.crash_loop("brilliant-mqtt")

    with pytest.raises(panel_ops.PanelOpError, match="^service_crash_looping$"):
        await panel_ops.snapshot_panel(shell)

    assert _rollback_entries(shell) == []
    assert _release_pins(shell) == []


@pytest.mark.parametrize("release", [False, True], ids=["legacy", "release_link"])
async def test_crash_loop_starting_during_capture_is_refused_and_baseline_removed(
    tmp_path: Path, release: bool
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install(release=release)
    snapshot = await panel_ops.snapshot_panel(shell)
    shell.crash_loop("brilliant-mqtt")

    with pytest.raises(panel_ops.PanelOpError, match="^service_crash_looping$"):
        await panel_ops.capture_baseline(shell, snapshot)

    assert _rollback_entries(shell) == []
    assert _release_pins(shell) == []
    assert not await panel_ops.baseline_retained(shell)


async def test_failed_finalize_after_refused_capture_is_typed_interrupted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install(release=True)
    snapshot = await panel_ops.snapshot_panel(shell)
    shell.crash_loop("brilliant-mqtt")
    start = shell.start

    async def failing_finalize(command: str) -> Any:
        if "BRILLIANT_BASELINE_ACTION" in command and "'finalize'" in command:
            return await start("exit 1")
        return await start(command)

    monkeypatch.setattr(shell, "start", failing_finalize)

    with pytest.raises(panel_ops.PanelOpError, match="^baseline_capture_interrupted$"):
        await panel_ops.capture_baseline(shell, snapshot)

    assert await panel_ops.baseline_retained(shell)


async def test_rollback_verification_refuses_crash_looping_restored_bridge(
    tmp_path: Path,
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install()
    baseline = await panel_ops.capture_baseline(shell, await panel_ops.snapshot_panel(shell))
    transaction = uuid4()
    staged = panel_ops.StagedRelease(
        "0.10.3",
        transaction,
        f"/var/brilliant-mqtt/releases/0.10.3--{transaction.hex}",
        ("bridge",),
    )
    shell.crash_loop("brilliant-mqtt")

    with pytest.raises(panel_ops.PanelOpError, match="^rollback_verification_failed$"):
        await panel_ops.rollback_snapshot(shell, baseline, staged)

    assert await panel_ops.baseline_retained(shell)


@pytest.mark.parametrize(
    "fault",
    [
        "once",
        "twice",
        "invalid",
        "interrupted",
        "cancel",
        "changed",
        "expired",
        "pin",
        "file",
        "capture",
        "late",
        "unstable",
        "journal",
        "retained",
        "checkpoint",
    ],
)
async def test_only_initial_snapshot_timing_failure_can_retry(
    hass: HomeAssistant,
    payload_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fault: str,
) -> None:
    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt import fleet_manager
    from custom_components.brilliant_mqtt import manager as manager_module
    from custom_components.brilliant_mqtt.const import CONF_SSH_HOST_KEY
    from custom_components.brilliant_mqtt.shell import RunResult
    from tests.test_manager import _fleet_panel_manager
    from tests.test_panel_provisioner import _FakeObserver, _health

    (payload_dir / "VERSION").write_text("0.11.0")
    shell = RehearsalShell(tmp_path / "panel")
    shell.install()
    shell._pinned = _record().panel_request.public_key
    _, manager = _fleet_panel_manager(hass, panel_overrides={CONF_SSH_HOST_KEY: shell._pinned})
    journal = ProvisioningJournal(hass)
    provisioner = _Harness().provisioner(manager._ssh_lock)
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())
    monkeypatch.setattr(fleet_manager, "_get_recovery_provisioner", lambda _hass: provisioner)
    monkeypatch.setattr(manager, "_shell", lambda: shell)
    original = shell.run
    probes = 0
    waits = 0
    now = 1000.0

    async def probe(command: str) -> RunResult:
        nonlocal probes, now
        if fault == "file" and command in panel_ops.SNAPSHOT_FILE_COMMANDS.values():
            return RunResult(46, "", "")
        if command == panel_ops.SNAPSHOT_LAYOUT_COMMAND:
            probes += 1
            if fault in {"file", "capture"}:
                return await original(command)
            if probes == 1 or fault == "twice":
                return RunResult(45 if fault == "invalid" else 46, "", "", fault == "interrupted")
            if fault == "unstable":
                # The fresh window saw restart evidence: it must keep exit 45.
                return RunResult(45, "", "")
            if fault == "late":
                now += 301
        return await original(command)

    def corrupt_checkpoint() -> None:
        (path,) = Path(hass.config.path(".storage")).glob("brilliant_mqtt.update.*")
        path.write_text("{}")

    async def backoff(delay: float) -> None:
        nonlocal waits, now
        waits += 1
        assert delay > 0 and manager._ssh_lock.locked()
        assert await journal.async_load() is None
        assert not await journal.async_retained_records()
        if fault == "cancel":
            raise asyncio.CancelledError
        if fault == "changed":
            (payload_dir / "app/changed.py").write_text("changed")
        if fault == "pin":
            shell._pinned = "changed"
        if fault == "journal":
            await journal.async_create(_record())
        if fault == "retained":
            retained = Mock(record=_record())
            real = ProvisioningJournal.async_retained_records

            async def retained_once(self: ProvisioningJournal) -> tuple[Any, ...]:
                monkeypatch.setattr(ProvisioningJournal, "async_retained_records", real)
                return (retained,)

            monkeypatch.setattr(ProvisioningJournal, "async_retained_records", retained_once)
        if fault == "checkpoint":
            await hass.async_add_executor_job(corrupt_checkpoint)
        now += 301 if fault == "expired" else delay

    statuses: list[int | None] = []
    snapshot_panel = panel_ops.snapshot_panel

    async def observed_snapshot(target: Any) -> panel_ops.PanelSnapshot:
        try:
            return await snapshot_panel(target)
        except panel_ops.PanelOpError as error:
            statuses.append(error.exit_status)
            raise

    monkeypatch.setattr(shell, "run", probe)
    monkeypatch.setattr(panel_ops, "snapshot_panel", observed_snapshot)
    monkeypatch.setattr(manager_module, "_connect_retry_clock", lambda: now)
    monkeypatch.setattr(manager_module, "_connect_retry_sleep", backoff)
    if fault == "capture":
        capture = AsyncMock(
            side_effect=panel_ops.PanelOpError("snapshot_probe_failed", exit_status=46)
        )
        monkeypatch.setattr(panel_ops, "capture_baseline", capture)
    try:
        if fault == "once":
            await manager.async_update_agent()
            retained = await journal.async_retained_records()
            assert len(retained) == 1 and retained[0].state == "soak"
            assert len(shell.bridge_publications) == 1
        else:
            with pytest.raises(asyncio.CancelledError if fault == "cancel" else HomeAssistantError):
                await manager.async_update_agent()
            assert not await journal.async_retained_records()
            assert not shell.bridge_publications
            assert probes == (2 if fault in {"twice", "late", "unstable"} else 1)
            # Retry verification keeps its own typed failure, not a generic probe code.
            assert manager.update_status["error"] == {
                "cancel": "cancelled",
                "changed": "release_candidate_changed",
                "journal": "provisioning_recovery_required",
                "retained": "baseline_retained_finalize_first",
                "checkpoint": "update_state_failed",
            }.get(fault, "snapshot_probe_failed")
        if fault in {"twice", "unstable", "invalid"}:
            assert statuses == [45 if fault in {"unstable", "invalid"} else 46]
        if fault == "capture":
            capture.assert_awaited_once()
        assert waits == (0 if fault in {"invalid", "interrupted", "file", "capture"} else 1)
        assert (await journal.async_load() is None) is (fault != "journal")
        assert shell.connect_count == 1 and not manager._ssh_lock.locked()
    finally:
        await manager.async_shutdown()


@pytest.mark.parametrize(
    "fault",
    [
        "partial",
        "lost_ack",
        "twice",
        "persistent",
        "stale",
        "candidate",
        "denied",
        "expired",
        "expired_during_verify",
        "pilot",
        "replaced_during_verify",
        "cancel",
        "state",
    ],
)
async def test_interrupted_archive_recovery(
    hass: HomeAssistant,
    payload_dir: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fault: str,
) -> None:
    import asyncssh
    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt import fleet_manager
    from custom_components.brilliant_mqtt import manager as manager_module
    from custom_components.brilliant_mqtt.const import CONF_SSH_HOST_KEY
    from custom_components.brilliant_mqtt.mutation_fence import PanelWriterError
    from custom_components.brilliant_mqtt.shell import _OPERATION_TIMEOUT, RunResult
    from tests.test_manager import _fleet_panel_manager
    from tests.test_panel_provisioner import _FakeObserver, _health

    (payload_dir / "VERSION").write_text("0.11.0")
    shell = RehearsalShell(tmp_path / "panel")
    shell.install()
    shell._pinned = _record().panel_request.public_key
    if fault == "pilot":
        monkeypatch.setenv(incumbent_health.PILOT_ENV, _record().panel_request.fingerprint)
    _, manager = _fleet_panel_manager(hass, panel_overrides={CONF_SSH_HOST_KEY: shell._pinned})
    journal = ProvisioningJournal(hass)
    provisioner = _Harness().provisioner(manager._ssh_lock)
    provisioner._journal = journal
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())
    monkeypatch.setattr(fleet_manager, "_get_recovery_provisioner", lambda _hass: provisioner)
    monkeypatch.setattr(manager, "_shell", lambda: shell)
    original = shell.put_bytes
    run = shell.run
    transfers: list[tuple[str, bytes]] = []
    progress: list[int] = []
    waits: list[float] = []
    now = 1000.0

    def report_progress(percent: int) -> None:
        nonlocal now
        progress.append(percent)
        if percent == 40:
            # Admission, baseline rehearsal (up to 90 s for health) and CA staging.
            now += 180.0 if fault == "expired" else 120.0

    async def backoff(delay: float) -> None:
        nonlocal now
        now += delay
        waits.append(delay)
        assert manager._ssh_lock.locked() and manager._repairing
        assert manager.update_status["next_attempt"] == len(waits) + 1
        assert manager.update_status["stage"] == "transfer"
        assert progress[-1] == 40
        if fault == "candidate":
            (payload_dir / "app/changed.py").write_text("changed")
        elif fault == "cancel":
            raise asyncio.CancelledError
        elif fault == "state":
            from custom_components.brilliant_mqtt.update_intent import UpdateIntent

            monkeypatch.setattr(UpdateIntent, "_persist", Mock(side_effect=OSError("private")))

    async def fenced(command: str) -> RunResult:
        nonlocal now
        if shell.connect_count == 2 and command == "true":
            if fault == "stale":
                raise PanelWriterError("panel_writer_unsettled")
            if fault == "expired_during_verify":
                now += 60.0
            if fault == "replaced_during_verify":
                active = await journal.async_load()
                assert active is not None
                await journal._async_save(replace(active, setup_id=uuid4()))
        return await run(command)

    async def interrupt(data: bytes, path: str, mode: int) -> None:
        nonlocal now
        if path == panel_ops._STAGING_TARBALL:
            active = await journal.async_load()
            assert active is not None and active.prior_snapshot.baseline is not None
            transfers.append((active.transaction_id.hex, data))
            if fault == "denied":
                raise asyncssh.SFTPPermissionDenied("private")
            if (
                len(transfers) == 1
                or fault == "persistent"
                or (fault == "twice" and len(transfers) == 2)
            ):
                if fault in {"lost_ack", "expired", "expired_during_verify"}:
                    await original(data, path, mode)
                    now += _OPERATION_TIMEOUT
                    raise TimeoutError
                await original(data[:20], path, mode)
                raise asyncssh.SFTPConnectionLost("private")
        await original(data, path, mode)

    monkeypatch.setattr(manager_module, "_connect_retry_clock", lambda: now)
    monkeypatch.setattr(manager_module, "_connect_retry_sleep", backoff)
    monkeypatch.setattr(shell, "run", fenced)
    monkeypatch.setattr(shell, "put_bytes", interrupt)
    try:
        if fault == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await manager.async_update_agent(progress=report_progress)
            assert manager.update_status["error"] == "cancelled"
            assert shell.connect_count == len(transfers) == 1
            assert not manager._ssh_lock.locked() and not manager._repairing
            assert "next_attempt" not in manager.update_status
            return
        if fault not in {"partial", "lost_ack", "pilot", "twice"}:
            with pytest.raises(HomeAssistantError) as raised:
                await manager.async_update_agent(progress=report_progress)
            assert "private" not in str(raised.value.translation_placeholders)
            assert len(waits) == (
                0 if fault in {"denied", "expired"} else 2 if fault == "persistent" else 1
            )
            reconnected = fault in {
                "stale",
                "persistent",
                "expired_during_verify",
                "replaced_during_verify",
            }
            assert shell.connect_count == (3 if fault == "persistent" else 2 if reconnected else 1)
            assert len(transfers) == (3 if fault == "persistent" else 1)
            assert not shell.bridge_publications
            assert 100 not in progress
            retained = await ProvisioningJournal(hass).async_retained_records()
            assert len(retained) == 1 and retained[0].state != "soak"
            if fault == "stale":
                active = await ProvisioningJournal(hass).async_load()
                assert active and active.transaction_id.hex == transfers[0][0]
                assert retained[0].state == "rollback_failed"
            if fault == "persistent":
                assert retained[0].state == "restored"
                assert await journal.async_load() is None
            if fault == "state":
                assert manager.update_status["error"] == "update_state_failed"
            if fault == "replaced_during_verify":
                current = await journal.async_load()
                assert current and current.phase is ProvisioningPhase.ACTIVATION_PENDING
                assert retained[0].state == "armed"
                assert current.setup_id != retained[0].record.setup_id
                assert manager.update_status["error"] == "provisioning_recovery_required"
            return
        await manager.async_update_agent(progress=report_progress)
        attempts = 3 if fault == "twice" else 2
        assert shell.connect_count == attempts
        assert len(waits) == attempts - 1
        assert len(transfers) == attempts and len(set(transfers)) == 1
        assert len(shell.bridge_publications) == 1
        if fault == "pilot":
            assert shell.commands.count("systemctl restart brilliant-mqtt") == 2
        assert progress.count(100) == 1
        assert await journal.async_load() is None
        retained = await journal.async_retained_records()
        assert len(retained) == 1 and retained[0].state == "soak"
        assert retained[0].record.transaction_id.hex == transfers[0][0]
        assert manager.update_status == {"stage": "complete", "attempt": attempts}
    finally:
        await manager.async_shutdown()


@pytest.mark.parametrize("deleted", [False, True])
async def test_restart_settles_only_old_rollover_archive(
    hass: HomeAssistant,
    tmp_path: Path,
    deleted: bool,
) -> None:
    from custom_components.brilliant_mqtt.provisioning_journal import RetainedRollback

    shell = RehearsalShell(tmp_path)
    shell.install(release=False)
    current = await panel_ops.snapshot_panel(shell)
    old = await panel_ops.capture_baseline(shell, current)
    new = await panel_ops.capture_baseline(shell, current)
    original = replace(
        _record(),
        operation=ProvisioningOperation.UPDATE,
        panel_request=replace(_record().panel_request, selected_components=("bridge",)),
        prior_snapshot=stored_snapshot_from_panel(old),
    )
    shell._pinned = original.panel_request.public_key
    replacement = replace(
        original, transaction_id=uuid4(), prior_snapshot=stored_snapshot_from_panel(new)
    )
    journal = ProvisioningJournal(hass)
    await journal.async_arm(original)
    await journal.async_retained_state(original.transaction_id, "soak")
    await journal.async_begin_rollover(
        RetainedRollback(original, "soak"),
        replacement,
        lambda: None,
        lambda: None,
    )
    if deleted:
        await panel_ops.finalize_baseline(shell, old)

    provisioner = _Harness().provisioner()
    provisioner._journal = ProvisioningJournal(hass)
    provisioner._operations = panel_ops
    provisioner._shell_factory = lambda *_args: shell
    provisioner._credential_resolver = AsyncMock(return_value="synthetic")
    await provisioner.async_recover()
    assert await journal.async_retained_records() == (RetainedRollback(replacement),)
    await panel_ops.check_rollback_slot(shell, new.baseline)
    await panel_ops.verify_baseline(shell, new)


_WATCHDOG = "wifi_watchdog"
_WATCHDOG_SERVICE = "brilliant-wifi-watchdog"


class _UnitlessWatchdog:
    """A panel that runs from ``current``; HA selected a watchdog that has no unit there."""

    def __init__(self, shell: RehearsalShell, manager: PanelManager, payload: Path) -> None:
        self.shell = shell
        self.release = (shell.panel / "current").resolve()
        self.manager = manager
        self.payload = payload
        self.unit = shell.units / f"{_WATCHDOG_SERVICE}.service"

    def running(self) -> bool:
        states = json.loads(self.shell.state.read_text())
        return self.unit.is_file() and states.get(_WATCHDOG_SERVICE) == [True, True]

    async def identity(self, component: str = _WATCHDOG) -> panel_ops.ReleaseIdentity | None:
        return (await panel_ops._read_release_identities(self.shell))[component]


@pytest.fixture
async def unitless(
    hass: HomeAssistant, tmp_path: Path, payload_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[_UnitlessWatchdog]:
    from custom_components.brilliant_mqtt import fleet_manager
    from custom_components.brilliant_mqtt.const import CONF_COMPONENTS, CONF_SSH_HOST_KEY
    from tests.test_manager import _fleet_panel_manager
    from tests.test_panel_provisioner import _FakeObserver, _health

    (payload_dir / "VERSION").write_text("0.11.0")
    (payload_dir / "RELEASE_ORDINAL").write_text("2\n")
    shell = RehearsalShell(tmp_path / "panel")
    release = shell.install(release=True)
    code = release / f"{_WATCHDOG}/brilliant_{_WATCHDOG}"
    code.mkdir(parents=True)
    (code / "run.py").write_text("# stub\n")
    (release / f"{_WATCHDOG_SERVICE}-release.service").write_text(
        shell.translate(
            (payload_dir / f"{_WATCHDOG_SERVICE}.service")
            .read_text()
            .replace("/var/brilliant-mqtt/", "/var/brilliant-mqtt/current/")
        )
    )
    shell._pinned = _record().panel_request.public_key
    _, manager = _fleet_panel_manager(
        hass,
        panel_overrides={
            CONF_SSH_HOST_KEY: shell._pinned,
            CONF_COMPONENTS: {"bridge": True, _WATCHDOG: True},
        },
    )
    await shell.connect()
    provisioner = _Harness().provisioner(manager._ssh_lock)
    provisioner._journal = ProvisioningJournal(hass)
    provisioner._operations = panel_ops
    provisioner._health_observer_factory = lambda _slug: _FakeObserver([], _health())
    monkeypatch.setattr(fleet_manager, "_get_recovery_provisioner", lambda _hass: provisioner)
    monkeypatch.setattr(manager, "_connect_for_repair", AsyncMock(return_value=shell))
    monkeypatch.setattr(
        manager, "_async_stage_broker_ca", AsyncMock(return_value="MQTT_TLS_ENABLED=0\n")
    )
    try:
        yield _UnitlessWatchdog(shell, manager, payload_dir)
    finally:
        await manager.async_shutdown()


@pytest.mark.parametrize("same_code", [True, False])
async def test_update_installs_a_selected_watchdog_without_a_unit(
    unitless: _UnitlessWatchdog, same_code: bool
) -> None:
    """The update itself moves the bridge off the release the watchdog was read from."""
    if not same_code:
        run = unitless.payload / f"{_WATCHDOG}/brilliant_{_WATCHDOG}/run.py"
        run.write_text("# new release\n")
    before = await unitless.identity()
    assert before is not None and before.layout == "release_link" and not unitless.running()

    await unitless.manager.async_update_agent()

    bridge, watchdog = await unitless.identity("bridge"), await unitless.identity()
    assert bridge is not None and bridge.layout == "legacy_fixed"
    assert watchdog is not None and watchdog.layout == "legacy_fixed"
    assert (watchdog.version, watchdog.release_ordinal) == ("0.11.0", 2)
    assert unitless.running()


async def test_turning_a_watchdog_on_again_starts_it_from_the_release(
    unitless: _UnitlessWatchdog,
) -> None:
    """Matching code in the release is not enough: the watchdog also needs its unit."""
    for tree in ("app", "vendor"):
        shutil.copytree(unitless.release / tree, unitless.payload / tree, dirs_exist_ok=True)
    await unitless.manager.async_remove_component(_WATCHDOG)
    assert not unitless.running()

    await unitless.manager.async_install_component(_WATCHDOG)

    assert unitless.running()
    assert "/current/" in unitless.unit.read_text()
