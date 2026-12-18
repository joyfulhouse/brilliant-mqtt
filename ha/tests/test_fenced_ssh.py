"""Exercise the pinned AsyncSSH client and panel supervisor over a private socket pair."""

from __future__ import annotations

import asyncio
import shlex
import socket
import sys
from collections.abc import AsyncIterator
from pathlib import Path

import asyncssh
import pytest

from custom_components.brilliant_mqtt import mutation_fence as fence
from custom_components.brilliant_mqtt.shell import RunResult, _LegacyAsyncsshShell


class _Server(asyncssh.SSHServer):
    def begin_auth(self, username: str) -> bool:
        return False


async def _execute(session: asyncssh.SSHServerProcess[bytes]) -> None:
    assert session.command
    child = await asyncio.create_subprocess_shell(
        session.command,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    await session.redirect(stdin=child.stdin)

    async def forward(source: asyncio.StreamReader, target: asyncssh.SSHWriter[bytes]) -> None:
        while chunk := await source.read(32768):
            target.write(chunk)
            await target.drain()

    # The process can exit while the last generation or digest is still in a pipe.
    assert child.stdout and child.stderr
    await asyncio.gather(
        forward(child.stdout, session.stdout), forward(child.stderr, session.stderr)
    )
    session.exit(await child.wait())
    await session.wait_closed()


# Minimal SFTP v3 peer. Check INIT and reply VERSION. No dependency
# on a system sshd or an installed external sftp-server on the test host.
_HANDSHAKE = """
import sys
assert sys.stdin.buffer.read(9) == bytes.fromhex("00000005 01 00000003")
sys.stdout.buffer.write(bytes.fromhex("00000005 02 00000003"))
sys.stdout.buffer.flush()
"""

_DELAYED_OPEN = (
    _HANDSHAKE
    + """
import time
from pathlib import Path
root = Path(sys.argv[1])
size = int.from_bytes(sys.stdin.buffer.read(4), "big")
packet = sys.stdin.buffer.read(size)
assert packet[0] == 3  # SSH_FXP_OPEN
(root / "opening").touch()
assert sys.stdin.buffer.read() == b""
(root / "eof").touch()
deadline = time.monotonic() + 10
while not (root / "release").exists():
    assert time.monotonic() < deadline
    time.sleep(0.01)
(root / "live").write_bytes(b"")
"""
)


@pytest.fixture
async def connection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[asyncssh.SSHClientConnection]:
    monkeypatch.setattr(fence, "_PYTHON", sys.executable)
    monkeypatch.setattr(fence, "_DIRECTORY", str(tmp_path / "lock"))
    left, right = socket.socketpair()
    async with asyncio.timeout(15):
        server, conn = await asyncio.gather(
            asyncssh.run_server(
                left,
                server_factory=_Server,
                server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
                process_factory=_execute,
                encoding=None,
            ),
            asyncssh.run_client(
                right, host="localhost", known_hosts=None, config=None, client_keys=None
            ),
        )
    async with server, conn:
        yield conn


async def test_real_command_process_and_sftp_share_generation(
    connection: asyncssh.SSHClientConnection, monkeypatch: pytest.MonkeyPatch
) -> None:
    peer = _HANDSHAKE + 'assert sys.stdin.buffer.read() == b""'
    monkeypatch.setattr(fence, "_SFTP", shlex.join([sys.executable, "-I", "-S", "-c", peer]))
    shell = _LegacyAsyncsshShell("test", "", None)
    monkeypatch.setattr(shell, "_conn", connection)
    async with asyncio.timeout(15):
        assert await shell.run("echo ready; echo err >&2") == RunResult(0, "ready\n", "err\n")
        async with await shell._fence.open_sftp(connection) as sftp:
            assert sftp.version == 3
        process = await shell.start("echo settled")
        assert await process.wait() == RunResult(0, "settled\n", "")
        await shell.close()


async def test_cancelled_upload_cannot_truncate_after_recovery(
    connection: asyncssh.SSHClientConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    peer = shlex.join([sys.executable, "-I", "-S", "-c", _DELAYED_OPEN, str(tmp_path)])
    monkeypatch.setattr(fence, "_SFTP", peer)
    monkeypatch.setattr(fence, "_LOCK_SECONDS", 0.1)
    shell = _LegacyAsyncsshShell("test", "", None)
    monkeypatch.setattr(shell, "_conn", connection)
    live = tmp_path / "live"
    live.write_bytes(b"incumbent")
    async with asyncio.timeout(15):
        upload = asyncio.create_task(shell.put_bytes(b"new", str(live), 0o600))

        async def wait_for_peer(marker: str) -> None:
            while not (tmp_path / marker).exists():
                if upload.done():
                    await upload
                    pytest.fail(f"upload finished before peer reported {marker}")
                await asyncio.sleep(0.01)

        try:
            await wait_for_peer("opening")
            upload.cancel()
            await wait_for_peer("eof")
            # The peer received EOF but hasn't yet applied the truncating open.
            with pytest.raises(fence.PanelWriterError, match="unsettled"):
                await fence.MutationFence().wrap(connection, "true")
            assert live.read_bytes() == b"incumbent"
        finally:
            (tmp_path / "release").touch()
            await asyncio.gather(upload, return_exceptions=True)
        assert upload.cancelled()
        assert live.read_bytes() == b""
        restore = await fence.MutationFence().wrap(connection, f"printf restored > {live}")
        await connection.run(restore, check=True)
        assert live.read_bytes() == b"restored"
