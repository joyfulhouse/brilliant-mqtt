"""Exercise real SFTP offsets over an anonymous socket pair and disposable panel files."""

from __future__ import annotations

import asyncio
import os
import socket
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import asyncssh
import pytest

from custom_components.brilliant_mqtt import panel_ops
from custom_components.brilliant_mqtt.mutation_fence import MutationFence
from custom_components.brilliant_mqtt.shell import _LegacyAsyncsshShell
from custom_components.brilliant_mqtt.update_intent import AuthorizedShell
from tests.canary_rehearsal import RehearsalShell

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
        size = await original(handle, block, offset)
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
    assert reports == [0, CHUNK, 2 * CHUNK, len(data)]
    assert writes == [(0, CHUNK), (CHUNK, CHUNK), (2 * CHUNK, 17)]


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
        size = await original(handle, block, offset)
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
