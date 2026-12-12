"""Exercise the pinned AsyncSSH client and panel supervisor over a private socket pair."""

from __future__ import annotations

import asyncio
import shlex
import socket
import sys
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
    await session.redirect(stdin=child.stdin, stdout=child.stdout, stderr=child.stderr)
    session.exit(await child.wait())
    await session.wait_closed()


# Minimal SFTP v3 peer. Check INIT, reply VERSION and wait for EOF. No dependency
# on a system sshd or an installed external sftp-server on the test host.
_HANDSHAKE = """
import sys
assert sys.stdin.buffer.read(9) == bytes.fromhex("00000005 01 00000003")
sys.stdout.buffer.write(bytes.fromhex("00000005 02 00000003"))
sys.stdout.buffer.flush()
assert sys.stdin.buffer.read() == b""
"""


async def test_real_command_process_and_sftp_share_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(fence, "_PYTHON", sys.executable)
    monkeypatch.setattr(fence, "_DIRECTORY", str(tmp_path / "lock"))
    monkeypatch.setattr(fence, "_SFTP", shlex.join([sys.executable, "-I", "-S", "-c", _HANDSHAKE]))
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
            shell = _LegacyAsyncsshShell("test", "", None)
            monkeypatch.setattr(shell, "_conn", conn)
            assert await shell.run("echo ready; echo err >&2") == RunResult(0, "ready\n", "err\n")
            async with await shell._fence.open_sftp(conn) as sftp:
                assert sftp.version == 3
            process = await shell.start("echo settled")
            assert await process.wait() == RunResult(0, "settled\n", "")
            await shell.close()
