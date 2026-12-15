"""Run real competing panel commands locally, without SSH or a panel."""

from __future__ import annotations

import asyncio
import os
import signal
import sys
from pathlib import Path
from typing import Any, cast

import asyncssh
import pytest

from custom_components.brilliant_mqtt import manager, panel_ops
from custom_components.brilliant_mqtt import mutation_fence as fence
from custom_components.brilliant_mqtt.shell import RunResult, _LegacyAsyncsshShell


@pytest.fixture
def local_panel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(fence, "_PYTHON", sys.executable)
    monkeypatch.setattr(fence, "_DIRECTORY", str(tmp_path / "lock"))
    monkeypatch.setattr(panel_ops, "PANEL_VAR_DIR", str(tmp_path / "live"))
    monkeypatch.setattr(panel_ops, "_STAGING_DIR", str(tmp_path / "stage"))
    monkeypatch.setattr(panel_ops, "_PANEL_PYTHON", sys.executable)
    return tmp_path


async def _start(command: str) -> asyncio.subprocess.Process:
    return await asyncio.create_subprocess_shell(
        command, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
    )


class _Local:
    async def run(self, command: str, **kwargs: Any) -> RunResult:
        process = await _start(command)
        stdout, stderr = await process.communicate()
        assert process.returncode is not None
        return RunResult(process.returncode, stdout.decode(), stderr.decode())


_CONN = cast(asyncssh.SSHClientConnection, _Local())


@pytest.mark.parametrize(
    ("status", "stderr", "interrupted"),
    [(None, "", True), (128, "BRILLIANT_SUPERVISOR_STOPPED\n", True), (128, "", False)],
)
async def test_reboot_disconnect_after_dispatch(
    monkeypatch: pytest.MonkeyPatch, status: int | None, stderr: str, interrupted: bool
) -> None:
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    shell = _LegacyAsyncsshShell("test", "", None)
    conn = AsyncMock()
    conn.run.side_effect = [
        RunResult(0, "a" * 32, ""),
        SimpleNamespace(exit_status=status, stdout="", stderr=stderr),
    ]
    monkeypatch.setattr(shell, "_conn", conn)
    if interrupted:
        await panel_ops.reboot(shell)
    else:
        with pytest.raises(panel_ops.PanelOpError, match="reboot_failed"):
            await panel_ops.reboot(shell)
    assert conn.run.await_count == 2


async def test_reboot_channel_refusal_after_probe_is_not_a_disconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock

    shell = _LegacyAsyncsshShell("test", "", None)
    conn = AsyncMock()
    conn.run.side_effect = [
        RunResult(0, "a" * 32, ""),
        asyncssh.ChannelOpenError(asyncssh.OPEN_ADMINISTRATIVELY_PROHIBITED, "refused"),
    ]
    monkeypatch.setattr(shell, "_conn", conn)
    with pytest.raises(fence.PanelWriterError, match="panel_writer_unsettled"):
        await panel_ops.reboot(shell)
    assert conn.run.await_count == 2


@pytest.mark.parametrize("disconnect", [False, True], ids=["channel_timeout", "transport_loss"])
async def test_inflight_swap_cannot_overwrite_recovery(local_panel: Path, disconnect: bool) -> None:
    root = local_panel
    for tree in ("live", "stage"):
        (root / tree / "app").mkdir(parents=True)
        (root / tree / "vendor").mkdir()
        (root / tree / "app/version").write_text(tree)
    (root / "stage/VERSION").write_text("1.2.3")
    (root / "stage/RELEASE_ORDINAL").write_text("42")
    candidate = (await panel_ops.candidate_identities(str(root / "stage")))["bridge"]
    publish = (
        panel_ops._bridge_publish_command(
            await panel_ops._identity_source(), candidate, selected=True
        )
        .replace("/etc/systemd/system", str(root / "units"))
        .replace("/etc/brilliant-mqtt.env", str(root / "env"))
    )
    writer = fence.MutationFence()
    command = (
        f"echo started; while ! test -f {root}/release; do sleep 0.02; done; "
        "echo resumed; echo resumed >&2; " + publish
    )
    command_wrapper = await writer.wrap(_CONN, command)
    reader, writer_fd = os.pipe()
    with os.fdopen(writer_fd, "wb") as output:
        process = await asyncio.create_subprocess_shell(
            command_wrapper, stdout=output, stderr=output
        )
    try:
        assert await asyncio.wait_for(asyncio.to_thread(os.read, reader, 8), 5) == b"started\n"
        if disconnect:
            os.close(reader)
            os.kill(process.pid, signal.SIGHUP)
        recovery = fence.MutationFence() if disconnect else writer

        async def recover() -> RunResult:
            command = await recovery.wrap(_CONN, f"echo restored > {root}/live/app/version")
            return await _Local().run(command)

        restore = asyncio.create_task(recover())
        await asyncio.sleep(0.15)
        assert not restore.done()
        assert (root / "live/app/version").read_text() == "live"
    finally:
        (root / "release").touch()
        await asyncio.wait_for(process.wait(), 5)
        if not disconnect:
            os.close(reader)
    assert process.returncode == 0
    assert (root / "live/VERSION").read_text() == "1.2.3"
    assert (root / "live/.release-identities/bridge.json").is_file()
    assert (await restore).exit_status == 0
    assert (await _Local().run(command_wrapper)).exit_status == 125
    assert (root / "live/app/version").read_text().strip() == "restored"


async def test_delayed_dispatch_loses_generation(local_panel: Path) -> None:
    late = await fence.MutationFence().wrap(_CONN, f"touch {local_panel}/stale")
    current = await fence.MutationFence().wrap(_CONN, "true")
    assert (await _Local().run(current)).exit_status == 0
    assert (await _Local().run(late)).exit_status == 125
    assert not (local_panel / "stale").exists()


async def test_panel_reboot_clears_busy_but_rejects_preboot_dispatch(
    local_panel: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    boot_id = local_panel / "boot_id"
    boot_id.write_text("11111111-1111-4111-8111-111111111111\n")
    monkeypatch.setattr(
        fence,
        "_SUPERVISOR",
        fence._SUPERVISOR.replace("/proc/sys/kernel/random/boot_id", str(boot_id)),
    )
    live = local_panel / "live"
    live.write_text("incumbent")
    delayed = await fence.MutationFence().wrap(_CONN, f"echo stale > {live}")
    lock = local_panel / "lock"
    (lock / "generation").write_text("BUSY")
    # Restarting HA creates a fresh fence but cannot clear the panel's BUSY.
    with pytest.raises(fence.PanelWriterError, match="unsettled"):
        await fence.MutationFence().wrap(_CONN, "true")

    # Model a panel boot with empty volatile storage and a new kernel boot ID.
    lock.rename(local_panel / "previous-run")
    boot_id.write_text("22222222-2222-4222-8222-222222222222\n")
    assert (await _Local().run(delayed)).exit_status == 125
    assert live.read_text() == "incumbent"
    recovery = await fence.MutationFence().wrap(_CONN, f"echo restored > {live}")
    assert (await _Local().run(recovery)).exit_status == 0
    assert live.read_text().strip() == "restored"


async def test_killed_supervisor_blocks_recovery_and_reboot(
    local_panel: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    command = await fence.MutationFence().wrap(_CONN, "echo started; sleep 0.15")
    process = await _start(command)
    assert process.stdout
    assert await asyncio.wait_for(process.stdout.readline(), 5) == b"started\n"
    process.kill()
    await process.communicate()
    with pytest.raises(OSError, match="unsettled"):
        await fence.MutationFence().wrap(_CONN, "true")
    shell = _LegacyAsyncsshShell("test", "", None)
    monkeypatch.setattr(shell, "_conn", _CONN)
    monkeypatch.setattr(panel_ops, "REBOOT_COMMAND", f"touch {local_panel}/rebooted")
    with pytest.raises(OSError, match="unsettled"):
        await panel_ops.reboot(shell)
    assert not (local_panel / "rebooted").exists()


async def test_terminate_stops_group_and_invalidates_pending_rollback(local_panel: Path) -> None:
    writer = fence.MutationFence()
    command = await writer.wrap(_CONN, f"echo started; sleep 2; touch {local_panel}/continued")
    process = await _start(command)
    assert process.stdout
    assert await asyncio.wait_for(process.stdout.readline(), 5) == b"started\n"
    process.terminate()
    await asyncio.wait_for(process.communicate(), 1)
    assert process.returncode != 0
    assert not (local_panel / "continued").exists()
    late = await writer.wrap(_CONN, f"touch {local_panel}/rollback")
    assert (await _Local().run(late)).exit_status == 125
    assert not (local_panel / "rollback").exists()
    fresh = await fence.MutationFence().wrap(_CONN, "true")
    assert (await _Local().run(fresh)).exit_status == 0


async def test_probe_loss_precedes_reboot_and_preserves_retry_classification(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class LostProbe:
        async def run(self, command: str, **kwargs: object) -> RunResult:
            raise asyncssh.ConnectionLost("lost")

    shell = _LegacyAsyncsshShell("test", "", None)
    monkeypatch.setattr(shell, "_conn", LostProbe())
    with pytest.raises(fence.PanelWriterError) as raised:
        await panel_ops.reboot(shell)
    assert manager._classify_transient_connect_failure(raised.value) == "connection_lost"


async def test_orphan_surviving_signal_blocks_fresh_writer_until_done(local_panel: Path) -> None:
    root = local_panel
    command = f"(trap '' TERM; echo ready; sleep 0.5; echo late > {root}/live) & wait"
    process = await _start(await fence.MutationFence().wrap(_CONN, command))
    assert process.stdout
    assert await asyncio.wait_for(process.stdout.readline(), 5) == b"ready\n"
    process.terminate()
    fresh = await fence.MutationFence().wrap(_CONN, f"echo restored > {root}/live")
    assert (root / "live").read_text().strip() == "late"
    assert (await _Local().run(fresh)).exit_status == 0
    await process.communicate()
    assert process.returncode != 0
    assert (root / "live").read_text().strip() == "restored"


@pytest.mark.parametrize(
    "command",
    [
        "kill -KILL $$",
        "sh -c 'kill -TERM $$'",
        "exit 128",
        "sh -c 'sleep 0.1; kill -TERM $$' & exit 0",
        "(sleep 0.1; exit 143) & exit 0",
    ],
)
async def test_child_interruption_allows_only_fresh_writer(
    local_panel: Path, monkeypatch: pytest.MonkeyPatch, command: str
) -> None:
    shell = _LegacyAsyncsshShell("test", "", None)
    monkeypatch.setattr(shell, "_conn", _CONN)
    assert (await shell.run(command)).exit_status < 0
    with pytest.raises(OSError, match="unsettled"):
        await shell.run(f"touch {local_panel}/rollback")
    assert not (local_panel / "rollback").exists()
    fresh = await fence.MutationFence().wrap(_CONN, "true")
    assert (await _Local().run(fresh)).exit_status == 0


async def test_background_writer_settles_before_next_dispatch(
    local_panel: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(fence, "_LOCK_SECONDS", 0.05)
    shell = _LegacyAsyncsshShell("test", "", None)
    monkeypatch.setattr(shell, "_conn", _CONN)
    command = f"(sleep 0.3; touch {local_panel}/done) >/dev/null 2>&1 & exit 125"
    assert (await shell.run(command)).exit_status == 125
    assert (local_panel / "done").exists()
    assert (await shell.run("true")).exit_status == 0


async def test_lock_contention_is_bounded(
    local_panel: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import fcntl

    monkeypatch.setattr(fence, "_LOCK_SECONDS", 0.1)
    wrapper = await fence.MutationFence().wrap(_CONN, f"touch {local_panel}/late")
    descriptor = os.open(local_panel / "lock", os.O_DIRECTORY)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        result = await asyncio.wait_for(_Local().run(wrapper), timeout=3)
        assert result.exit_status == 125
    finally:
        os.close(descriptor)
    assert not (local_panel / "late").exists()


async def test_delayed_sftp_server_cannot_open_after_restore(
    local_panel: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class DelayedSession(_Local):
        command = ""

        async def open_session(self, command: str, **kwargs: Any) -> None:
            self.command = command
            raise TimeoutError

    session = DelayedSession()
    monkeypatch.setattr(fence, "_SFTP", f"touch {local_panel}/stale-upload")
    with pytest.raises(TimeoutError):
        await fence.MutationFence().open_sftp(cast(asyncssh.SSHClientConnection, session))
    restored = await fence.MutationFence().wrap(_CONN, "true")
    assert (await _Local().run(restored)).exit_status == 0
    assert (await _Local().run(session.command)).exit_status == 125
    assert not (local_panel / "stale-upload").exists()


@pytest.mark.parametrize("superseded", [False, True])
async def test_reconnected_upload_requires_its_own_successor(
    local_panel: Path, monkeypatch: pytest.MonkeyPatch, superseded: bool
) -> None:
    """A surviving upload holds the lock across close and pinned reconnect."""
    from unittest.mock import AsyncMock

    class Connection(_Local):
        def close(self) -> None:
            pass

        async def wait_closed(self) -> None:
            pass

    key = asyncssh.generate_private_key("ssh-ed25519").export_public_key().decode().strip()
    shell = _LegacyAsyncsshShell("test", "", key)
    monkeypatch.setattr(asyncssh, "connect", AsyncMock(side_effect=[Connection(), Connection()]))
    await shell.connect()
    archive = local_panel / "archive"
    release = local_panel / "release"
    old = await shell._fence.wrap(
        _CONN,
        f"echo started; while ! test -f {release}; do sleep 0.02; done; echo partial > {archive}",
    )
    writer = await _start(old)
    try:
        assert writer.stdout
        assert await asyncio.wait_for(writer.stdout.readline(), 5) == b"started\n"
        await shell.close()
        if superseded:
            release.touch()
            await asyncio.wait_for(writer.wait(), 5)
            other = await fence.MutationFence().wrap(_CONN, f"echo restored > {archive}")
            assert (await _Local().run(other)).exit_status == 0
        await shell.connect()
        barrier = asyncio.create_task(shell.run("true"))
        if not superseded:
            await asyncio.sleep(0.1)
            assert not barrier.done()
    finally:
        release.touch(exist_ok=True)
        await asyncio.wait_for(writer.wait(), 5)
    try:
        if superseded:
            with pytest.raises(fence.PanelWriterError):
                await barrier
            assert archive.read_text().strip() == "restored"
        else:
            assert (await barrier).exit_status == 0
            assert archive.read_text().strip() == "partial"
            assert (await shell.run(f"echo complete > {archive}")).exit_status == 0
            assert (await _Local().run(old)).exit_status == 125
            assert archive.read_text().strip() == "complete"
    finally:
        await shell.close()
