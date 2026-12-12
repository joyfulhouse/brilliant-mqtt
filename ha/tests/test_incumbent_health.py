"""Off-device rehearsal with the real panel recipes and disposable files."""

import asyncio
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from custom_components.brilliant_mqtt import incumbent_health as pilot
from custom_components.brilliant_mqtt import panel_ops
from custom_components.brilliant_mqtt.shell import RunResult
from tests.canary_rehearsal import RehearsalShell
from tests.test_panel_provisioner import _Harness

PIN = "SHA256:" + "a" * 43


@pytest.mark.parametrize("release", [False, True])
async def test_rotated_capture_supports_exact_arm_proof(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, release: bool
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install(release=release)
    before = await panel_ops.snapshot_panel(shell)
    incumbent = await panel_ops._read_release_identities(shell)
    admission = panel_ops.ReleaseAdmission(shell, {}, incumbent, {"bridge": True}, uuid4().hex)
    token = panel_ops._RELEASE_ADMISSION.set(admission)
    monkeypatch.setenv(pilot.PILOT_ENV, PIN)
    harness = _Harness()
    try:
        observed = await pilot.async_rehearse(
            shell, before, PIN, "office", harness.provisioner()._health_observer_factory, 90
        )
        await panel_ops._revalidate_release(shell, admission)
    finally:
        panel_ops._RELEASE_ADMISSION.reset(token)
    deployment = admission.incumbent["bridge"]
    assert deployment is not None and deployment.deployment_id is not None
    assert deployment.deployment_id != "b" * 32
    original = before.environment_file.content
    assert original is not None
    assert observed.environment_file.content == original.replace(
        b"b" * 32, deployment.deployment_id.encode()
    )
    assert shell.commands.count("systemctl restart brilliant-mqtt") == 1
    assert all("fixture-secret" not in command for command in shell.commands)
    captured = await panel_ops.capture_baseline(shell, observed)
    assert captured.baseline is not None
    assert captured.baseline.identities["bridge"] == deployment
    await panel_ops.prove_unactivated_capture(
        shell, captured, version="0.11.0", transaction_id=uuid4()
    )


async def test_edit_after_snapshot_is_preserved(tmp_path: Path) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install()
    before = await panel_ops.snapshot_panel(shell)
    command, _ = pilot._rotation(before, uuid4().hex)
    env = tmp_path / "etc/brilliant-mqtt.env"
    edited = env.read_bytes() + b"MQTT_HOST=changed\n"
    env.write_bytes(edited)
    assert (await shell.run(command)).exit_status != 0
    assert env.read_bytes() == edited


async def test_failed_restart_recovers_despite_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shell = RehearsalShell(tmp_path)
    entered = asyncio.Event()
    resume = asyncio.Event()
    calls: list[str] = []

    async def run(command: str) -> RunResult:
        calls.append(command)
        if len(calls) == 1:
            entered.set()
            await resume.wait()
            raise OSError("private late failure")
        return RunResult(0, "", "")

    monkeypatch.setattr(shell, "run", run)
    task = asyncio.create_task(pilot._restart(shell))
    await entered.wait()
    task.cancel()
    await asyncio.sleep(0)
    resume.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == ["systemctl restart brilliant-mqtt", "systemctl start brilliant-mqtt"]


@pytest.mark.parametrize("release", [False, True])
async def test_cancel_after_restart_recovers_before_unlock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, release: bool
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install(release=release)
    before = await panel_ops.snapshot_panel(shell)
    incumbent = await panel_ops._read_release_identities(shell)
    monkeypatch.setenv(pilot.PILOT_ENV, PIN)
    harness = _Harness()
    waiting = asyncio.Event()
    recovering = asyncio.Event()
    resume = asyncio.Event()
    lock = asyncio.Lock()
    run = shell.run

    async def lose_health(*_args: object) -> None:
        await run("systemctl stop brilliant-mqtt")
        waiting.set()
        await asyncio.Event().wait()

    async def hold_recovery(command: str) -> RunResult:
        if command == "systemctl start brilliant-mqtt":
            recovering.set()
            await resume.wait()
        return await run(command)

    monkeypatch.setattr(harness.observer, "async_wait", lose_health)
    monkeypatch.setattr(shell, "run", hold_recovery)

    async def attempt() -> None:
        async with lock:
            admission = panel_ops.ReleaseAdmission(
                shell, {}, incumbent, {"bridge": True}, uuid4().hex
            )
            with panel_ops._RELEASE_ADMISSION.set(admission):
                await pilot.async_rehearse(
                    shell, before, PIN, "office", harness.observer_factory, 90
                )

    async with asyncio.timeout(30):
        task = asyncio.create_task(attempt())
        await waiting.wait()
        task.cancel()
        await recovering.wait()
        task.cancel()
        await asyncio.sleep(0)
        assert lock.locked()
        resume.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        async with lock:
            assert (await run("systemctl is-active brilliant-mqtt")).exit_status == 0
    assert shell.commands.count("systemctl restart brilliant-mqtt") == 1
    assert shell.commands.count("systemctl start brilliant-mqtt") == 1
    assert not (shell.panel / ".rollback").exists()
    assert ("health_close",) in harness.events


async def test_disabled_unmatched_or_absent_skip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install()
    snapshot = await panel_ops.snapshot_panel(shell)
    harness = _Harness()
    shell.commands.clear()
    monkeypatch.delenv(pilot.PILOT_ENV, raising=False)
    for pin in (None, "other", PIN):
        if pin is not None:
            monkeypatch.setenv(pilot.PILOT_ENV, pin)
        before = harness.operations.snapshot if pin == PIN else snapshot
        assert (
            await pilot.async_rehearse(shell, before, PIN, "office", harness.observer_factory, 90)
            is before
        )
    assert not shell.commands
    assert not harness.events


@pytest.mark.parametrize("delivered", [False, True])
@pytest.mark.parametrize("boundary", ["entry", "restart"])
async def test_pending_cancel_prevents_mutation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, delivered: bool, boundary: str
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install()
    before = await panel_ops.snapshot_panel(shell)
    shell.commands.clear()
    monkeypatch.setenv(pilot.PILOT_ENV, PIN)
    harness = _Harness()

    async def attempt() -> None:
        owner = asyncio.current_task()
        assert owner is not None
        owner.cancel()
        if delivered:
            # A dependency caught the cancellation without clearing the request.
            with pytest.raises(asyncio.CancelledError):
                await asyncio.sleep(0)
        if boundary == "entry":
            await pilot.async_rehearse(shell, before, PIN, "office", harness.observer_factory, 90)
        else:
            await pilot._restart(shell)

    with pytest.raises(asyncio.CancelledError):
        await asyncio.create_task(attempt())
    assert not shell.commands
    assert not harness.events


async def test_hung_acknowledgements_are_bounded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shell = RehearsalShell(tmp_path)
    calls: list[str] = []
    release = asyncio.Event()

    async def hung(command: str) -> RunResult:
        calls.append(command)
        try:
            await release.wait()
        except asyncio.CancelledError:
            await release.wait()
        raise OSError("late transport detail")

    monkeypatch.setattr(shell, "run", hung)
    monkeypatch.setattr(pilot, "_ACK_SECONDS", 0.02)
    try:
        async with asyncio.timeout(2):
            with pytest.raises(panel_ops.PanelOpError, match="rehearsal_restart_timeout"):
                await pilot._restart(shell)
    finally:
        release.set()
        await asyncio.sleep(0)
    assert calls == ["systemctl restart brilliant-mqtt", "systemctl start brilliant-mqtt"]


async def test_wrong_incumbent_evidence_blocks_managed_update(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from tests.test_provisioning_journal import _record

    shell = RehearsalShell(tmp_path)
    shell.install()
    harness = _Harness()
    record = _record()
    request = replace(record.panel_request, slug="office")
    monkeypatch.setenv(pilot.PILOT_ENV, request.fingerprint)
    monkeypatch.setattr(
        harness.observer, "async_wait", AsyncMock(return_value=harness.observer.evidence)
    )
    provisioner = harness.provisioner()
    provisioner._operations = panel_ops
    incumbent = await panel_ops._read_release_identities(shell)
    admission = panel_ops.ReleaseAdmission(shell, {}, incumbent, {"bridge": True}, uuid4().hex)
    token = panel_ops._RELEASE_ADMISSION.set(admission)
    try:
        async with provisioner._lock:
            with pytest.raises(panel_ops.PanelOpError, match="rehearsal_health_mismatch"):
                async with provisioner.async_managed_update(
                    shell, request, record.fleet_profile, "0.11.0", subentry_id="office"
                ):
                    pytest.fail("candidate write reached")
    finally:
        panel_ops._RELEASE_ADMISSION.reset(token)
    assert not (shell.panel / ".rollback").exists()
    assert ("health_close",) in harness.events


@pytest.mark.parametrize(
    ("inner", "reported"),
    [
        ("service_crash_looping", "service_crash_looping"),
        ("release_identity_changed: inspect", "release_identity_changed"),
        ("snapshot_payload_invalid", "rehearsal_snapshot_failed"),
    ],
)
async def test_post_health_snapshot_keeps_actionable_panel_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, inner: str, reported: str
) -> None:
    shell = RehearsalShell(tmp_path)
    shell.install()
    before = await panel_ops.snapshot_panel(shell)
    incumbent = await panel_ops._read_release_identities(shell)
    monkeypatch.setenv(pilot.PILOT_ENV, PIN)

    async def resample(_shell: object) -> panel_ops.PanelSnapshot:
        raise panel_ops.PanelOpError(inner)

    monkeypatch.setattr(panel_ops, "snapshot_panel", resample)
    admission = panel_ops.ReleaseAdmission(shell, {}, incumbent, {"bridge": True}, uuid4().hex)
    with (
        panel_ops._RELEASE_ADMISSION.set(admission),
        pytest.raises(panel_ops.PanelOpError) as raised,
    ):
        await pilot.async_rehearse(shell, before, PIN, "office", _Harness().observer_factory, 90)
    assert str(raised.value) == reported
    assert shell.commands.count("systemctl restart brilliant-mqtt") == 1
    assert "systemctl start brilliant-mqtt" not in shell.commands
