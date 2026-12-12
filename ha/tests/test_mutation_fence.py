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

from custom_components.brilliant_mqtt import mutation_fence as fence
from custom_components.brilliant_mqtt import panel_ops
from custom_components.brilliant_mqtt.shell import RunResult


@pytest.fixture
def local_panel(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(fence, "_PYTHON", sys.executable)
    monkeypatch.setattr(fence, "_DIRECTORY", str(tmp_path / "lock"))
    monkeypatch.setattr(panel_ops, "PANEL_VAR_DIR", str(tmp_path / "live"))
    monkeypatch.setattr(panel_ops, "_STAGING_DIR", str(tmp_path / "stage"))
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


@pytest.mark.parametrize("disconnect", [False, True], ids=["channel_timeout", "transport_loss"])
async def test_inflight_swap_cannot_overwrite_recovery(local_panel: Path, disconnect: bool) -> None:
    root = local_panel
    for tree in ("live", "stage"):
        (root / tree / "app").mkdir(parents=True)
        (root / tree / "vendor").mkdir()
        (root / tree / "app/version").write_text(tree)
    writer = fence.MutationFence()
    command = (
        f"touch {root}/started; while ! test -f {root}/release; do sleep 0.02; done; "
        + panel_ops._swap_command()
    )
    command_wrapper = await writer.wrap(_CONN, command)
    process = await _start(command_wrapper)
    try:
        async with asyncio.timeout(5):
            while not (root / "started").exists():  # noqa: ASYNC110 - external process
                await asyncio.sleep(0.02)
        if disconnect:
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
    assert process.returncode == 0
    assert (await restore).exit_status == 0
    assert (await _Local().run(command_wrapper)).exit_status == 125
    assert (root / "live/app/version").read_text().strip() == "restored"


async def test_delayed_dispatch_loses_generation(local_panel: Path) -> None:
    late = await fence.MutationFence().wrap(_CONN, f"touch {local_panel}/stale")
    current = await fence.MutationFence().wrap(_CONN, "true")
    assert (await _Local().run(current)).exit_status == 0
    assert (await _Local().run(late)).exit_status == 125
    assert not (local_panel / "stale").exists()


async def test_unsettled_generation_blocks_recovery(local_panel: Path) -> None:
    command = await fence.MutationFence().wrap(_CONN, "kill -KILL $$")
    assert (await _Local().run(command)).exit_status == 125
    with pytest.raises(OSError, match="unsettled"):
        await fence.MutationFence().wrap(_CONN, "true")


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
