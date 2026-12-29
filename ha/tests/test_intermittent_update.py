"""Deterministic transport faults in one admitted update, without a network or panel."""

from __future__ import annotations

import asyncio
import errno
import json
from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import asyncssh
import pytest
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError

from custom_components.brilliant_mqtt import fleet_manager, panel_ops
from custom_components.brilliant_mqtt import manager as manager_module
from custom_components.brilliant_mqtt.const import CONF_COMPONENTS
from custom_components.brilliant_mqtt.incumbent_health import PILOT_ENV
from custom_components.brilliant_mqtt.panel_health import PanelHealthEvidence, PanelHealthObserver
from custom_components.brilliant_mqtt.panel_provisioner import PanelProvisioner
from custom_components.brilliant_mqtt.provisioning_journal import (
    ProvisioningJournal,
    ProvisioningOperation,
    ProvisioningPhase,
)
from custom_components.brilliant_mqtt.release_identity import ReleaseIdentity, RollbackBaseline
from custom_components.brilliant_mqtt.shell import PanelProcess, RunResult
from tests.canary_rehearsal import RehearsalShell
from tests.fakes import FakePanelProcess, FakeShell
from tests.test_canary_rollback import durable_store as durable_store
from tests.test_fleet_manager import _OFFICE_PUBLIC_KEY
from tests.test_manager import _fleet_panel_manager
from tests.test_panel_health import (
    AVAILABILITY,
    DISCOVERY,
    DISCOVERY_FILTER,
    METADATA,
    STATE,
    STATE_FILTER,
    _discovery,
    _FakeHaMqtt,
    _metadata,
)
from tests.test_panel_ops import _snapshot_responses
from tests.test_panel_provisioner import _FakeObserver, _Harness, _health

_PRIVATE = "synthetic-private-transport-detail"
_INCUMBENT = ReleaseIdentity("0.10.2", None, "a" * 64, "b" * 32, "legacy_fixed")
_BASELINE = RollbackBaseline("d" * 32, "e" * 64, {"bridge": _INCUMBENT})
_ENABLE = "systemctl enable brilliant-mqtt"
_RESTART = "systemctl restart brilliant-mqtt"
_WATCHDOG_RESTART = "systemctl restart brilliant-bus-watchdog"


class _Panel(FakeShell):
    """Only the transport is scripted. A lost reply can follow an applied write."""

    def __init__(self, hass: HomeAssistant) -> None:
        super().__init__(
            pinned=_OFFICE_PUBLIC_KEY,
            responses=_snapshot_responses(
                layout="legacy_fixed",
                target=None,
                env=b"BRILLIANT_DEPLOYMENT_ID=" + b"b" * 32 + b"\n",
                version=b"0.10.2",
                wifi_unit=None,
                bus_unit=None,
                wifi_state=(False, False),
                bus_state=(False, False),
            ),
        )
        self.hass = hass
        self.release_identities["bridge"] = _INCUMBENT.as_dict()
        self.faults: set[str] = set()
        self.layout_stderr = ""
        self.captures = 0
        self.restores = 0
        self.transactions: list[UUID] = []
        self.audits: list[str] = []
        self.entered = asyncio.Event()
        self.resume = asyncio.Event()

    async def run(self, command: str) -> RunResult:
        if command == panel_ops.SNAPSHOT_LAYOUT_COMMAND and "layout" in self.faults:
            self.faults.remove("layout")
            return RunResult(panel_ops.SNAPSHOT_TIMING_EXIT, "", self.layout_stderr)
        result = await super().run(command)
        if "BRILLIANT_RELEASE_IDENTITY_WRITE" in command and "auto-admit-" in command:
            self.audits.append(json.loads(self.identity_uploads[-1][1])["transaction"])
            if "audit" in self.faults:
                raise asyncssh.ConnectionLost(_PRIVATE)
        if command == _ENABLE and "enable" in self.faults:
            return RunResult(1, "", _PRIVATE)
        if command == _RESTART and "restart" in self.faults:
            raise TimeoutError(_PRIVATE)
        if "BRILLIANT_BRIDGE_PUBLISH" in command and "swap" in self.faults:
            raise asyncssh.ConnectionLost(_PRIVATE)
        if command == _WATCHDOG_RESTART:
            if "watchdog_restart" in self.faults:
                raise TimeoutError(_PRIVATE)
            if "watchdog_interrupted" in self.faults:
                return RunResult(-1, "", _PRIVATE, interrupted=True)
        if command == panel_ops._bus_watchdog_swap_command() and "watchdog_swap" in self.faults:
            raise asyncssh.ConnectionLost(_PRIVATE)
        return result

    async def start(self, command: str) -> PanelProcess:
        if "BRILLIANT_BASELINE_CAPTURE" in command:
            self.captures += 1
            self.baseline_retained = True
            if "capture" in self.faults:
                return FakePanelProcess(RunResult(-1, "", _PRIVATE, interrupted=True))
            return FakePanelProcess(RunResult(0, json.dumps(_BASELINE.as_dict()), ""))
        if "BRILLIANT_BASELINE_ACTION" in command and "'restore')" in command:
            if "restore" in self.faults:
                raise asyncssh.ConnectionLost(_PRIVATE)
            if "hold_restore" in self.faults:
                self.entered.set()
                await self.resume.wait()
            self.restores += 1
            self.release_identities["bridge"] = _INCUMBENT.as_dict()
        return await super().start(command)

    async def put_bytes(self, data: bytes, remote_path: str, mode: int) -> None:
        await super().put_bytes(data, remote_path, mode)
        if remote_path.endswith("bus_watchdog.staging.tar.gz") and "watchdog_upload" in self.faults:
            raise asyncssh.SFTPConnectionLost(_PRIVATE)
        if remote_path == panel_ops._STAGING_TARBALL:
            current = await ProvisioningJournal(self.hass).async_load()
            assert current and current.phase is ProvisioningPhase.ACTIVATION_PENDING
            self.transactions.append(current.transaction_id)
            if "upload" in self.faults:
                self.faults.remove("upload")
                raise asyncssh.SFTPConnectionLost(_PRIVATE)


class _Run:
    def __init__(self, hass: HomeAssistant, payload: Path) -> None:
        self.hass = hass
        self.payload = payload
        (payload / "VERSION").write_text("0.11.0")
        self.panel = _Panel(hass)
        self.mqtt = _FakeHaMqtt()
        _, self.manager = _fleet_panel_manager(hass)
        self.lock = self.manager._ssh_lock
        self.journal = ProvisioningJournal(hass)
        self.now = 1000.0
        self.waits: list[tuple[str, float]] = []
        self.progress: list[int] = []
        self.verified: list[PanelHealthEvidence] = []
        self.initial_failures = 0

    def shell(self) -> FakeShell:
        if self.initial_failures:
            self.initial_failures -= 1
            return FakeShell(connect_error=OSError(errno.EHOSTUNREACH, _PRIVATE))
        return self.panel

    async def backoff(self, seconds: float) -> None:
        stage = self.manager.update_status["stage"]
        assert self.lock.locked() is (stage != "connect")
        assert self.manager._repairing
        assert self.manager.update_status["next_attempt"] == len(self.waits) + 2
        self.waits.append((stage, seconds))
        self.now += seconds
        if stage == "transfer" and "deadline" in self.panel.faults:
            self.now += 300

    def checkpoint_path(self) -> Path:
        (path,) = Path(self.hass.config.path(".storage")).glob("brilliant_mqtt.update.*")
        return path

    def checkpoint(self) -> dict[str, Any]:
        return dict(json.loads(self.checkpoint_path().read_bytes()))

    def provisioner(self) -> PanelProvisioner:
        run = self

        class Observer(PanelHealthObserver):
            async def _async_wait_for_evidence(self) -> PanelHealthEvidence:
                assert run.lock.locked()
                version = self._expected_version
                deployment = self._expected_deployment_id
                assert version and deployment
                if version == "0.11.0":
                    assert deployment == run.panel.transactions[0].hex
                    if "checkpoint" in run.panel.faults:
                        path = await asyncio.to_thread(run.checkpoint_path)
                        await asyncio.to_thread(path.write_text, "{}")
                    if "stale" in run.panel.faults:
                        deployment = "b" * 32
                run.mqtt.fire(AVAILABILITY, AVAILABILITY, "online")
                run.mqtt.fire(
                    METADATA, METADATA, _metadata(version=version, deployment_id=deployment)
                )
                run.mqtt.fire(DISCOVERY_FILTER, DISCOVERY, _discovery())
                run.mqtt.fire(STATE_FILTER, STATE, '{"state":"OFF"}')
                evidence = await super()._async_wait_for_evidence()
                run.verified.append(evidence)
                return evidence

        provisioner = _Harness().provisioner(self.lock)
        provisioner._journal = ProvisioningJournal(self.hass)
        provisioner._operations = panel_ops
        provisioner._health_observer_factory = lambda slug: Observer(self.hass, slug)
        provisioner._health_timeout = 0.5
        provisioner._shell_factory = lambda *_args: self.panel
        provisioner._retained_deferred = lambda _row: False
        return provisioner

    async def update(self) -> None:
        await self.manager.async_update_agent(progress=self.progress.append)


@pytest.fixture
async def run(
    hass: HomeAssistant, payload_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[_Run]:
    state = _Run(hass, payload_dir)
    monkeypatch.delenv(PILOT_ENV, raising=False)
    state.mqtt.install(monkeypatch)
    monkeypatch.setattr(state.manager, "_shell", state.shell)
    monkeypatch.setattr(
        fleet_manager, "_get_recovery_provisioner", lambda _hass: state.provisioner()
    )
    monkeypatch.setattr(manager_module, "_connect_retry_clock", lambda: state.now)
    monkeypatch.setattr(manager_module, "_connect_retry_sleep", state.backoff)
    monkeypatch.setattr(manager_module, "_connect_retry_jitter", lambda: 1.0)
    try:
        yield state
    finally:
        await state.manager.async_shutdown()
        assert not state.lock.locked() and not state.manager._repairing
        assert not state.mqtt.callbacks and not state.panel.connected
        assert not any(process.running for process in state.panel.started_processes)


async def test_repeat_update_during_healthy_soak_is_not_a_repair(run: _Run) -> None:
    await run.update()
    retained = await run.journal.async_retained_records()
    assert len(retained) == 1 and retained[0].state == "soak"
    checkpoint = await asyncio.to_thread(run.checkpoint)
    connects = run.panel.connect_count
    with pytest.raises(HomeAssistantError):
        await run.update()
    assert run.manager.update_status["error"] == "baseline_retained_finalize_first"
    assert run.manager.problem_reason is None
    assert run.panel.connect_count == connects
    assert await asyncio.to_thread(run.checkpoint) == checkpoint
    assert await run.journal.async_retained_records() == retained


async def test_update_starts_the_bridge_at_boot_too(run: _Run) -> None:
    """After an uninstall the panel has no enabled unit that an update could keep."""
    await run.update()
    assert run.panel.commands.count(_ENABLE) == run.panel.commands.count(_RESTART) == 1
    assert run.panel.commands.index(_ENABLE) < run.panel.commands.index(_RESTART)


@pytest.mark.parametrize("stop", ["none", "attempts", "deadline"])
async def test_one_budget_across_connect_layout_and_archive(run: _Run, stop: str) -> None:
    run.initial_failures = 3 if stop == "attempts" else 2
    run.panel.faults.update({"layout", "upload", stop})
    async with asyncio.timeout(20):
        if stop == "none":
            await run.update()
        else:
            with pytest.raises(HomeAssistantError):
                await run.update()
    assert run.waits == [
        ("connect", 5.0),
        ("connect", 10.0),
        ("connect" if stop == "attempts" else "baseline", 20.0),
        ("baseline" if stop == "attempts" else "transfer", 30.0),
    ]
    stored = await asyncio.to_thread(run.checkpoint)
    assert stored["max_attempts"] == 5
    assert stored["attempt"] == (4 if stop == "deadline" else 5)
    candidate = await panel_ops.candidate_identities(str(run.payload))
    assert stored["panel"] == "office" and stored["owner"] == run.manager.management_id
    assert stored["candidate"] == {name: identity.as_dict() for name, identity in candidate.items()}
    assert run.panel.audits == [stored["audit"]]
    assert run.panel.captures == 1
    assert await run.journal.async_load() is None
    (row,) = await run.journal.async_retained_records()
    assert row.record.transaction_id.hex == stored["transaction"]
    assert row.record.prior_snapshot.baseline == _BASELINE
    assert len(set(run.panel.transactions)) == 1
    if stop == "none":
        archives = [
            data for path, data, _ in run.panel.uploads if path == panel_ops._STAGING_TARBALL
        ]
        assert len(archives) == 2 and archives[0] == archives[1]
        assert run.panel.connect_count == 2
        assert len(run.panel.bridge_publications) == 1
        assert run.panel.commands.count(_RESTART) == run.progress.count(100) == 1
        assert run.verified[0].deployment_id == stored["transaction"]
        assert stored["stage"] == "complete" and row.state == "soak"
    else:
        assert run.panel.connect_count == 1 and len(run.panel.transactions) == 1
        assert not run.panel.bridge_publications
        assert _RESTART not in run.panel.commands and 100 not in run.progress
        assert run.panel.restores == 1 and row.state == "restored"


@pytest.mark.parametrize("stderr", ["call_timeout\n", "sample_gap\n"])
async def test_layout_timing_reason_token_still_retries(run: _Run, stderr: str) -> None:
    """#219/#406: allowlisted exit-46 timing tokens on stderr trigger the layout retry."""
    run.panel.faults.add("layout")
    run.panel.layout_stderr = stderr
    await run.update()
    assert run.waits == [("baseline", 5.0)]
    assert run.panel.commands.count(panel_ops.SNAPSHOT_LAYOUT_COMMAND) == 2


async def test_layout_exit_46_with_arbitrary_stderr_does_not_retry(run: _Run) -> None:
    """Exit 46 with unexpected stderr must still fail closed without retrying."""
    run.panel.faults.add("layout")
    run.panel.layout_stderr = "unexpected traceback\n"
    with pytest.raises(HomeAssistantError):
        await run.update()
    assert "layout" not in run.panel.faults
    assert run.waits == []
    assert panel_ops.SNAPSHOT_LAYOUT_COMMAND not in run.panel.commands


@pytest.mark.parametrize("fault", ["audit", "capture"])
async def test_lost_publication_reply_blocks_second_request(run: _Run, fault: str) -> None:
    run.panel.faults.add(fault)
    async with asyncio.timeout(20):
        with pytest.raises(HomeAssistantError):
            await run.update()
        first = await asyncio.to_thread(run.checkpoint)
        run.panel.faults.clear()
        with pytest.raises(HomeAssistantError):
            await run.update()
    assert run.panel.audits == [first["audit"]]
    assert run.panel.captures == int(fault == "capture")
    assert run.panel.baseline_retained is (fault == "capture")
    assert not run.panel.transactions and not run.waits
    assert not await run.journal.async_retained_records()
    assert await run.journal.async_load() is None
    assert run.manager.update_status["error"] == (
        "update_audit_uncertain" if fault == "audit" else "baseline_admission_occupied"
    )
    if fault == "capture":
        assert first["stage"] == "baseline"
        assert run.manager.update_status["stage"] == "admission"
        assert (await asyncio.to_thread(run.checkpoint))["stage"] == "admission"


@pytest.mark.parametrize(
    ("result", "code"),
    [
        (RunResult(0, "ambiguous\n", ""), "baseline_inventory_ambiguous"),
        (RunResult(0, _PRIVATE, ""), "baseline_read_failed"),
        (RunResult(0, "ready\n", _PRIVATE), "baseline_read_failed"),
        (RunResult(0, "ready\n", "", interrupted=True), "baseline_read_failed"),
        (RunResult(1, "ready\n", _PRIVATE), "baseline_read_failed"),
    ],
)
async def test_admission_inventory_failure_never_captures(
    run: _Run, monkeypatch: pytest.MonkeyPatch, result: RunResult, code: str
) -> None:
    async def inventory(command: str) -> PanelProcess:
        assert "BRILLIANT_BASELINE_INVENTORY" in command
        return FakePanelProcess(result)

    monkeypatch.setattr(run.panel, "start", inventory)
    with pytest.raises(HomeAssistantError) as raised:
        await run.update()
    checkpoint = await asyncio.to_thread(run.checkpoint)
    assert run.manager.update_status["stage"] == checkpoint["stage"] == "admission"
    assert run.manager.update_status["error"] == code
    assert "admission before baseline capture" in str(raised.value.translation_placeholders)
    assert _PRIVATE not in str(raised.value.translation_placeholders) + str(checkpoint)
    assert "transaction" not in checkpoint and not run.panel.audits
    assert not run.waits and not run.panel.uploads and not run.panel.captures
    assert not await run.journal.async_retained_records() and not await run.journal.async_load()


@pytest.mark.parametrize("fault", ["swap", "enable", "restart", "stale", "checkpoint"])
async def test_post_write_fault_never_reapplies_candidate(run: _Run, fault: str) -> None:
    run.panel.faults.add(fault)
    async with asyncio.timeout(20):
        with pytest.raises(HomeAssistantError) as raised:
            await run.update()
    assert _PRIVATE not in str(raised.value.translation_placeholders)
    assert _PRIVATE not in str(run.manager.update_status) + str(run.manager.problem_reason)
    assert len(run.panel.bridge_publications) == 1
    assert run.panel.commands.count(_RESTART) == int(fault not in ("swap", "enable"))
    assert run.panel.captures == run.panel.restores == 1
    assert run.panel.release_identities["bridge"] == _INCUMBENT.as_dict()
    assert 100 not in run.progress and not run.waits
    assert await run.journal.async_load() is None
    (row,) = await run.journal.async_retained_records()
    assert row.state == "restored" and row.record.prior_snapshot.baseline == _BASELINE
    restored = run.verified[-1]
    assert restored.agent_version == _INCUMBENT.version
    assert restored.deployment_id == row.recovery_deployment_id != row.record.transaction_id.hex


async def test_failed_restoration_requires_recovery_not_new_update(run: _Run) -> None:
    run.panel.faults.update({"restart", "restore"})
    async with asyncio.timeout(20):
        with pytest.raises(HomeAssistantError):
            await run.update()
        pending = await run.journal.async_load()
        assert pending and pending.operation is ProvisioningOperation.ROLLBACK
        failed = await run.journal.async_retained(pending.transaction_id)
        assert failed and failed.state == "rollback_failed"
        checkpoint = await asyncio.to_thread(run.checkpoint)
        with pytest.raises(HomeAssistantError):
            await run.update()
        assert await asyncio.to_thread(run.checkpoint) == checkpoint
        assert await run.journal.async_load() == pending
        run.panel.faults.clear()
        await run.provisioner().async_recover()
    assert await run.journal.async_load() is None
    restored = await run.journal.async_retained(pending.transaction_id)
    assert restored and restored.record == failed.record and restored.state == "restored"
    assert run.panel.commands.count(_RESTART) == run.panel.restores == 1
    assert len(run.panel.audits) == run.panel.captures == len(run.panel.transactions) == 1


async def test_cancel_during_settlement_excludes_other_writers(run: _Run) -> None:
    run.panel.faults.update({"restart", "hold_restore"})
    async with asyncio.timeout(20):
        task = asyncio.create_task(run.update())
        try:
            await run.panel.entered.wait()
            task.cancel()
            await asyncio.sleep(0)
            assert run.lock.locked() and run.manager._repairing
            with pytest.raises(HomeAssistantError, match="progress"):
                await run.update()
            assert not task.done()
        finally:
            run.panel.resume.set()
            with pytest.raises(asyncio.CancelledError):
                await task
    assert run.panel.restores == run.panel.commands.count(_RESTART) == 1
    assert 100 not in run.progress and await run.journal.async_load() is None
    (row,) = await run.journal.async_retained_records()
    assert row.state == "restored" and row.recovery_deployment_id == run.verified[-1].deployment_id


async def test_unload_after_activation_restores_original_files_on_restart(
    hass: HomeAssistant, tmp_path: Path, payload_dir: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Lose the restart reply after the swap and revoke the old manager's authority."""
    monkeypatch.delenv(PILOT_ENV, raising=False)
    (payload_dir / "VERSION").write_text("0.11.0")
    shell = RehearsalShell(tmp_path / "panel")
    shell.install()
    shell._pinned = _OFFICE_PUBLIC_KEY
    _, manager = _fleet_panel_manager(hass)
    monkeypatch.setattr(manager, "_shell", lambda: shell)

    def provisioner() -> PanelProvisioner:
        worker = _Harness().provisioner(manager._ssh_lock)
        worker._journal = ProvisioningJournal(hass)
        worker._operations = panel_ops
        worker._shell_factory = lambda *_args: shell
        worker._health_observer_factory = lambda _slug: _FakeObserver([], _health())
        worker._retained_deferred = lambda _row: False
        return worker

    monkeypatch.setattr(fleet_manager, "_get_recovery_provisioner", lambda _hass: provisioner())
    original = shell.run

    async def unload(command: str) -> RunResult:
        result = await original(command)
        if command == _RESTART:
            await manager.async_shutdown()
            raise asyncio.CancelledError
        return result

    async with asyncio.timeout(120):
        with monkeypatch.context() as fault:
            fault.setattr(shell, "run", unload)
            with pytest.raises(asyncio.CancelledError):
                await manager.async_update_agent()
        assert not manager._ssh_lock.locked() and not manager._repairing
        assert not shell.connected and manager.update_status["error"] == "cancelled"
        journal = ProvisioningJournal(hass)
        pending = await journal.async_load()
        assert pending and pending.operation is ProvisioningOperation.UPDATE
        assert pending.phase is ProvisioningPhase.ACTIVATION_PENDING
        armed = await journal.async_retained(pending.transaction_id)
        assert armed and armed.state == "armed"
        assert (shell.panel / "VERSION").read_text() == "0.11.0"
        assert not (shell.panel / "vendor/original.py").exists()
        (artifact,) = (shell.panel / ".rollback").glob("*/complete.json")
        manifest = artifact.read_bytes()
        (payload_dir / "VERSION").write_text("0.12.0")
        worker = provisioner()
        previous = len(shell.commands)
        assert not await worker.async_recover(expected_record=replace(pending, setup_id=uuid4()))
        assert len(shell.commands) == previous
        assert await worker.async_recover(expected_record=pending)
        assert not await worker.async_recover(expected_record=pending)
        assert await journal.async_load() is None
        restored = await journal.async_retained(pending.transaction_id)
        assert restored and restored.state == "restored" and restored.record == armed.record
        assert restored.recovery_deployment_id not in {None, pending.transaction_id.hex}
        assert (shell.panel / "VERSION").read_text().strip() == "0.10.2"
        assert (shell.panel / "vendor/original.py").read_text() == "original = True\n"
        assert artifact.read_bytes() == manifest
        assert len(shell.bridge_publications) == 1
        assert shell.commands.count(_RESTART) == 1
        assert not manager._ssh_lock.locked() and not shell.connected


async def test_connect_diagnostics_exclude_remote_text(
    run: _Run, caplog: pytest.LogCaptureFixture
) -> None:
    run.panel.connect_error = asyncssh.PermissionDenied(_PRIVATE)
    with pytest.raises(HomeAssistantError) as raised:
        await run.update()
    assert not run.waits and run.panel.connect_count == 1
    assert run.manager.update_status["error"] == "authentication_failed"
    assert _PRIVATE not in str(raised.value.translation_placeholders)
    assert _PRIVATE not in caplog.text


@pytest.mark.parametrize(
    "fault", ["watchdog_upload", "watchdog_swap", "watchdog_restart", "watchdog_interrupted"]
)
async def test_lost_companion_reply_is_not_a_known_failure(
    run: _Run, fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(manager_module, "_WATCHDOG_RELAY_RETRY_DELAY_S", 0)
    store = run.manager.store
    store.update_data({**store.data, CONF_COMPONENTS: {"bridge": True, "bus_watchdog": True}})
    run.panel.faults.add(fault)
    run.panel.responses[panel_ops.BUS_WATCHDOG_INSPECT_COMMAND] = RunResult(
        0, "unit=0\nenabled=0\nactive=0\npayload=0\n\n", ""
    )
    async with asyncio.timeout(20):
        with pytest.raises(HomeAssistantError):
            await run.update()
    uploads = [
        path for path, _, _ in run.panel.uploads if path.endswith("bus_watchdog.staging.tar.gz")
    ]
    assert len(uploads) == 1
    assert run.panel.commands.count(panel_ops._bus_watchdog_swap_command()) == int(
        fault != "watchdog_upload"
    )
    assert run.panel.commands.count(_WATCHDOG_RESTART) == int(
        fault in {"watchdog_restart", "watchdog_interrupted"}
    )
    assert _RESTART not in run.panel.commands and 100 not in run.progress
    assert run.manager.update_status["error"] == "panel_writer_unsettled"
    assert run.panel.restores == 1 and await run.journal.async_load() is None
