"""Exercise the update configuration transport with disposable files."""

from __future__ import annotations

import asyncio
import shlex
import stat
import sys
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from custom_components.brilliant_mqtt import config_commit
from custom_components.brilliant_mqtt.mutation_fence import PanelWriterError
from custom_components.brilliant_mqtt.shell import AsyncsshShell
from tests.test_shell import _REAL_ED25519_PUB

_UNIT = b"[Service]\nExecStart=/example\n"
_ENV = b'EXAMPLE="private-value"\n'


@pytest.mark.parametrize("failure", ["none", "short", "trailing", "tamper", "symlink"])
async def test_config_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    paths = [tmp_path / d / f for d in ("etc", "stage") for f in ("service", "environment")]
    for path in paths:
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b"previous")
    monkeypatch.setattr(config_commit, "_PATHS", tuple(map(str, paths)))
    command, packet = config_commit.config_packet(_UNIT, _ENV)
    assert "private-value" not in command
    if failure == "short":
        packet = packet[:-1]
    elif failure == "trailing":
        packet += b"x"
    elif failure == "tamper":
        packet = b"x" + packet[1:]
    elif failure == "symlink":
        paths[-1].unlink()
        paths[-1].symlink_to(paths[0])
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        *shlex.split(command)[2:],
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    expected = b"CONFIG_COMMITTED\n" if failure == "none" else b""
    assert await proc.communicate(packet) == (expected, b"")
    if failure == "none":
        assert proc.returncode == 0
        assert [path.read_bytes() for path in paths] == [_UNIT, _ENV] * 2
        assert [stat.S_IMODE(path.stat().st_mode) for path in paths] == [0o644, 0o600] * 2
    else:
        assert proc.returncode == 1
        assert all(path.read_bytes() == b"previous" for path in paths)
    assert not await asyncio.to_thread(lambda: list(tmp_path.rglob(".brilliant-config-*")))


@pytest.mark.parametrize("failure", ["none", "revoked", "lost", "missing_ack"])
async def test_config_uses_one_fenced_channel(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    shell = AsyncsshShell("test", "", _REAL_ED25519_PUB)
    conn = MagicMock()
    child = conn.create_process.return_value.__aenter__.return_value
    child.stdin = MagicMock()
    child.wait = AsyncMock(
        return_value=MagicMock(
            exit_status=None if failure == "lost" else 0,
            stdout=b"" if failure == "missing_ack" else b"CONFIG_COMMITTED\n",
        )
    )
    monkeypatch.setattr(shell, "_conn", conn)
    wrap = AsyncMock(return_value="fenced")
    monkeypatch.setattr(shell._fence, "wrap", wrap)
    guard = AsyncMock(side_effect=[None, PermissionError() if failure == "revoked" else None])
    shell.guard_uploads(guard)
    if failure == "none":
        await shell.commit_bridge_configs(_UNIT, _ENV)
    else:
        with pytest.raises(PermissionError if failure == "revoked" else PanelWriterError):
            await shell.commit_bridge_configs(_UNIT, _ENV)
    wrap.assert_awaited_once()
    assert "private-value" not in str(wrap.call_args)
    conn.create_process.assert_called_once_with("fenced", encoding=None)
    if failure == "revoked":
        child.stdin.write.assert_not_called()
    else:
        child.stdin.write.assert_called_once_with(config_commit.config_packet(_UNIT, _ENV)[1])
        child.stdin.write_eof.assert_called_once()
