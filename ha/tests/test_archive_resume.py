"""Exercise real SFTP offsets over an anonymous socket pair and disposable panel files."""

from __future__ import annotations

import asyncio
import os
import shlex
import socket
import sys
from collections.abc import AsyncIterator, Awaitable
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import asyncssh
import pytest

from custom_components.brilliant_mqtt import mutation_fence, panel_ops
from custom_components.brilliant_mqtt.mutation_fence import MutationFence
from custom_components.brilliant_mqtt.shell import PanelShell, RunResult, _LegacyAsyncsshShell
from custom_components.brilliant_mqtt.update_intent import AuthorizedShell
from tests.canary_rehearsal import RehearsalShell
from tests.test_fenced_ssh import _HANDSHAKE
from tests.test_fenced_ssh import connection as connection

PATH = panel_ops._STAGING_TARBALL
CHUNK = 32 * 1024


class _Server(asyncssh.SSHServer):
    def begin_auth(self, username: str) -> bool:
        return False


@pytest.fixture
async def transfer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[tuple[AuthorizedShell, Path, list[int]]]:
    local = RehearsalShell(tmp_path)
    left, right = socket.socketpair()
    server, client = await asyncio.gather(
        asyncssh.run_server(
            left,
            server_factory=_Server,
            server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
            sftp_factory=lambda channel: asyncssh.SFTPServer(channel, chroot=os.fsencode(tmp_path)),
        ),
        asyncssh.run_client(
            right, host="localhost", known_hosts=None, config=None, client_keys=None
        ),
    )

    async def sftp(self: MutationFence, conn: asyncssh.SSHClientConnection) -> asyncssh.SFTPClient:
        return await conn.start_sftp_client()

    monkeypatch.setattr(MutationFence, "open_sftp", sftp)
    raw = _LegacyAsyncsshShell("test", "", None)
    raw._conn = client
    monkeypatch.setattr(raw, "run", local.run)
    reports: list[int] = []
    raw.track_upload(PATH, lambda sent, total: reports.append(sent))
    shell = AuthorizedShell(raw, Mock(data={"stage": "transfer"}), "synthetic")
    monkeypatch.setattr(shell, "_check_replay", AsyncMock())
    try:
        yield shell, Path(local.translate(PATH)), reports
    finally:
        client.close()
        server.close()
        await asyncio.gather(client.wait_closed(), server.wait_closed())


@pytest.mark.parametrize("lost_at", [CHUNK, 2 * CHUNK, 2 * CHUNK + 17])
async def test_lost_write_ack_resumes_after_verified_bytes(
    transfer: tuple[AuthorizedShell, Path, list[int]],
    monkeypatch: pytest.MonkeyPatch,
    lost_at: int,
) -> None:
    shell, path, reports = transfer
    data = os.urandom(2 * CHUNK + 17)
    original = asyncssh.SFTPClientFile.write
    writes: list[tuple[int, int]] = []

    async def write(
        handle: asyncssh.SFTPClientFile, block: bytes, offset: int | None = None
    ) -> int:
        assert offset is not None
        size = await original(handle, block[:lost_at] if not offset else block, offset)
        writes.append((offset, size))
        if offset + size == lost_at:
            raise asyncssh.SFTPConnectionLost("lost acknowledgement")
        return size

    monkeypatch.setattr(asyncssh.SFTPClientFile, "write", write)

    async def retry(error: Exception, archive: bytes) -> None:
        assert isinstance(error, asyncssh.SFTPConnectionLost)
        assert path.read_bytes() == data[:lost_at]
        assert reports[-1] < lost_at
        assert await shell.replay_archive(archive) is None

    shell.retry_archive = retry
    await shell.put_bytes(data, PATH, 0o600)
    assert path.read_bytes() == data
    assert reports == sorted({0, lost_at, len(data)})
    assert writes == [(0, lost_at)] + (
        [(lost_at, len(data) - lost_at)] if lost_at < len(data) else []
    )


@pytest.mark.parametrize("kind", ["partial", "corrupt", "oversize", "missing", "empty", "complete"])
async def test_retry_verifies_prefix_before_extraction(
    transfer: tuple[AuthorizedShell, Path, list[int]], tmp_path: Path, kind: str
) -> None:
    shell, path, reports = transfer
    payload = tmp_path / "payload"
    payload.mkdir()
    content = os.urandom(3 * CHUNK)
    (payload / "code").write_bytes(content)
    archive = panel_ops._build_payload_archive(str(payload))
    offset = len(archive) * 9 // 10
    if kind != "missing":
        path.write_bytes(
            {
                "partial": archive[:offset],
                "corrupt": b"x" * offset,
                "oversize": archive + b"x",
                "empty": b"",
                "complete": archive,
            }[kind]
        )
        path.chmod(0o600)
    assert await shell.replay_archive(archive) is None
    assert reports[0] == {"partial": offset, "complete": len(archive)}.get(kind, 0)
    assert reports[-1] == len(archive)
    assert path.read_bytes() == archive
    result = await shell.run(panel_ops._extract_payload_command(archive))
    assert result.exit_status == 0
    assert not path.exists()
    assert (path.parent / "brilliant-mqtt.staging/code").read_bytes() == content


async def test_wrong_full_digest_never_extracts_a_valid_tar(
    transfer: tuple[AuthorizedShell, Path, list[int]], tmp_path: Path
) -> None:
    shell, path, _ = transfer
    payload = tmp_path / "payload"
    payload.mkdir()
    archive = panel_ops._build_payload_archive(str(payload))
    path.write_bytes(archive)
    path.chmod(0o600)
    result = await shell.run(panel_ops._extract_payload_command(b"x" * len(archive)))
    assert result.exit_status != 0
    assert path.exists()
    assert not (path.parent / "brilliant-mqtt.staging").exists()


@pytest.mark.parametrize("kind", ["symlink", "hardlink", "directory", "public", "fifo"])
async def test_unsafe_partial_is_preserved(
    transfer: tuple[AuthorizedShell, Path, list[int]], kind: str
) -> None:
    shell, path, reports = transfer
    original = path.with_name("private")
    original.write_bytes(b"untouched")
    original.chmod(0o600)
    if kind == "symlink":
        path.symlink_to(original)
    elif kind == "hardlink":
        path.hardlink_to(original)
    elif kind == "directory":
        path.mkdir()
    elif kind == "fifo":
        os.mkfifo(path)
    else:
        path.write_bytes(b"older")
        path.chmod(0o644)
    before = path.lstat()
    with pytest.raises(panel_ops.PanelOpError, match="staging_archive_invalid"):
        await shell.replay_archive(b"new")
    assert path.lstat().st_ino == before.st_ino
    assert original.read_bytes() == b"untouched"
    assert not reports


async def test_owner_revoked_after_probe_blocks_truncate(
    transfer: tuple[AuthorizedShell, Path, list[int]], monkeypatch: pytest.MonkeyPatch
) -> None:
    shell, path, reports = transfer
    path.write_bytes(b"different")
    path.chmod(0o600)
    check = AsyncMock(side_effect=[None, panel_ops.PanelOpError("update_owner_changed")])
    monkeypatch.setattr(shell, "_check_replay", check)
    with pytest.raises(panel_ops.PanelOpError, match="update_owner_changed"):
        await shell.replay_archive(b"new")
    assert path.read_bytes() == b"different"
    assert not reports


async def test_two_interruptions_reverify_each_prefix(
    transfer: tuple[AuthorizedShell, Path, list[int]], monkeypatch: pytest.MonkeyPatch
) -> None:
    shell, path, reports = transfer
    data = os.urandom(3 * CHUNK)
    original = asyncssh.SFTPClientFile.write
    offsets: list[int] = []

    async def write(
        handle: asyncssh.SFTPClientFile, block: bytes, offset: int | None = None
    ) -> int:
        assert offset is not None
        offsets.append(offset)
        size = await original(handle, block[:CHUNK], offset)
        if len(offsets) < 3:
            raise asyncssh.SFTPConnectionLost("lost acknowledgement")
        return size

    monkeypatch.setattr(asyncssh.SFTPClientFile, "write", write)
    for _ in range(2):
        assert isinstance(await shell.replay_archive(data), asyncssh.SFTPConnectionLost)
    assert await shell.replay_archive(data) is None
    assert offsets == [0, CHUNK, 2 * CHUNK]
    assert reports == [0, CHUNK, 2 * CHUNK, len(data)]
    assert path.read_bytes() == data


async def test_window_bounds_requests_and_revalidates_once_per_batch(
    transfer: tuple[AuthorizedShell, Path, list[int]], monkeypatch: pytest.MonkeyPatch
) -> None:
    shell, path, reports = transfer
    archive = os.urandom(17 * CHUNK + 1)
    requests: list[tuple[int, int]] = []
    original = asyncssh.SFTPServer.write

    def record(
        server: asyncssh.SFTPServer, handle: object, offset: int, block: bytes
    ) -> int | Awaitable[int]:
        requests.append((offset, len(block)))
        return original(server, handle, offset, block)

    monkeypatch.setattr(asyncssh.SFTPServer, "write", record)
    check = AsyncMock()
    monkeypatch.setattr(shell, "_check_replay", check)
    assert await shell.replay_archive(archive) is None
    assert sorted(requests) == [(i * CHUNK, CHUNK) for i in range(17)] + [(17 * CHUNK, 1)]
    assert reports == [0, 8 * CHUNK, 16 * CHUNK, len(archive)]
    assert check.await_count < 10
    assert path.read_bytes() == archive


@pytest.mark.parametrize("initial", [b"part", b"bad"])
async def test_changed_size_after_probe_blocks_append_and_replacement(
    transfer: tuple[AuthorizedShell, Path, list[int]],
    monkeypatch: pytest.MonkeyPatch,
    initial: bytes,
) -> None:
    shell, path, reports = transfer
    path.write_bytes(initial)
    path.chmod(0o600)
    original = panel_ops.archive_prefix

    async def changed(raw: PanelShell, data: bytes) -> tuple[int | None, int]:
        result = await original(raw, data)
        path.write_bytes(b"changed")
        return result

    monkeypatch.setattr(panel_ops, "archive_prefix", changed)
    error = await shell.replay_archive(b"partial")
    assert isinstance(error, mutation_fence.PanelWriterError)
    assert str(error) == "staging_archive_changed"
    assert path.read_bytes() == b"changed"
    assert not reports


async def test_prefix_probe_consumes_original_writer_successor_after_lost_ack(
    connection: asyncssh.SSHClientConnection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "bridge.tar.gz"
    monkeypatch.setattr(panel_ops, "_PANEL_PYTHON", sys.executable)
    monkeypatch.setattr(panel_ops, "_STAGING_TARBALL", str(path))
    shell = _LegacyAsyncsshShell("test", "", None)
    shell._conn = connection
    # The peer accepts OPEN, persists WRITE, then closes without returning STATUS.
    peer = (
        _HANDSHAKE
        + """
import os, struct
def receive():
    size = int.from_bytes(sys.stdin.buffer.read(4), "big")
    return sys.stdin.buffer.read(size)
request = receive()
assert request[0] == 3
sys.stdout.buffer.write(struct.pack(">IB4sI1s", 10, 102, request[1:5], 1, b"h"))
sys.stdout.buffer.flush()
write = receive()
assert write[0] == 6 and write[9:10] == b"h"
assert int.from_bytes(write[10:18], "big") == 0
with os.fdopen(os.open(sys.argv[1], os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
    stream.write(write[22:])
"""
    )
    command = shlex.join([sys.executable, "-I", "-S", "-c", peer, str(path)])
    monkeypatch.setattr(mutation_fence, "_SFTP", command)
    async with asyncio.timeout(15):
        with pytest.raises(asyncssh.SFTPConnectionLost):
            await shell.put_archive(b"partial", str(path), None, 0)
    assert await panel_ops.archive_prefix(shell, b"partial archive") == (7, 7)
    other = _LegacyAsyncsshShell("test", "", None)
    other._conn = connection
    assert (await other.run("true")).exit_status == 0
    with pytest.raises(mutation_fence.PanelWriterError):
        await panel_ops.archive_prefix(shell, b"partial archive")
    assert path.read_bytes() == b"partial"


@pytest.mark.parametrize("drop", ["abort", "close", "channel"])
async def test_connection_lost_during_prefix_probe_is_retryable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, drop: str
) -> None:
    from custom_components.brilliant_mqtt.manager import _classify_transient_connect_failure
    from tests.test_fenced_ssh import _execute

    async def process(session: asyncssh.SSHServerProcess[bytes]) -> None:
        if "BRILLIANT_ARCHIVE_CHECK" not in (session.command or ""):
            await _execute(session)
        elif drop == "channel":
            session.close()
        elif drop == "close":
            session.channel.get_connection().close()
        else:
            session.channel.get_connection().abort()

    monkeypatch.setattr(mutation_fence, "_PYTHON", sys.executable)
    monkeypatch.setattr(mutation_fence, "_DIRECTORY", str(tmp_path / "lock"))
    left, right = socket.socketpair()
    async with asyncio.timeout(15):
        server, client = await asyncio.gather(
            asyncssh.run_server(
                left,
                server_factory=_Server,
                server_host_keys=[asyncssh.generate_private_key("ssh-ed25519")],
                process_factory=process,
                encoding=None,
            ),
            asyncssh.run_client(
                right, host="localhost", known_hosts=None, config=None, client_keys=None
            ),
        )
    async with server, client:
        raw = _LegacyAsyncsshShell("test", "", None)
        raw._conn = client
        shell = AuthorizedShell(raw, Mock(data={"stage": "transfer"}), "synthetic")
        monkeypatch.setattr(shell, "_check_replay", AsyncMock())
        async with asyncio.timeout(15):
            assert (await raw.run("true")).exit_status == 0
            # AsyncSSH reports this drop as a missing exit status, not an exception.
            error = await shell.replay_archive(b"archive")
    assert isinstance(error, asyncssh.ConnectionLost)
    assert _classify_transient_connect_failure(error) == "connection_lost"


@pytest.mark.parametrize(
    "result",
    [
        RunResult(128, "", "BRILLIANT_SUPERVISOR_STOPPED\n", True),
        RunResult(1, "", "", False),
        RunResult(-1, "7 ", "", True),
        RunResult(-1, "", "Traceback\n", True),
    ],
)
async def test_panel_refusal_of_prefix_probe_still_stops(result: RunResult) -> None:
    shell = Mock(run=AsyncMock(return_value=result))
    with pytest.raises(panel_ops.PanelOpError, match="staging_archive_invalid"):
        await panel_ops.archive_prefix(shell, b"archive")
