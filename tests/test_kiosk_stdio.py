"""Offline, in-memory kiosk session. No SSH configuration or network."""

import asyncio
import socket
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

from brilliant_kiosk_client import ACK, DOWN, FRAME_BYTES, INPUT, RETURN, UP
from tools import kiosk_stdio as demo
from tools.kiosk_renderer import frame


@pytest.mark.parametrize("fault", ["wrong_key", "closed", "unauthenticated", "network", "named"])
async def test_refuse_before_open(fault: str) -> None:
    connection = Mock()
    pin = "SHA256:" + "A" * 43
    connection.get_server_host_key.return_value.get_fingerprint.return_value = (
        "SHA256:" + "B" * 43 if fault == "wrong_key" else pin
    )
    connection.is_closed.return_value = fault == "closed"
    transport = Mock(family=socket.AF_INET if fault == "network" else socket.AF_UNIX)
    transport.getsockname.return_value = ""
    transport.getpeername.return_value = "named" if fault == "named" else ""
    info = {"socket": transport, "username": None if fault == "unauthenticated" else "offline"}
    connection.get_extra_info.side_effect = info.get
    with pytest.raises(ValueError, match="unverified"):
        await demo.open_display(connection, pin)
    connection.create_process.assert_not_called()


async def test_disconnect_during_redirect_releases_pipes() -> None:
    process = Mock(subsystem=demo.SUBSYSTEM, command=None, term_type=None)
    process.is_closing.return_value = True
    process.redirect = AsyncMock()
    process.wait_closed = AsyncMock()
    await demo._serve(process)
    process.redirect.assert_awaited_with(
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE
    )
    for pipe in process.redirect.await_args_list[0].kwargs.values():
        # The transport owns these ends after the first redirect.
        assert not pipe.closed
        pipe.close()
    process.exit.assert_called_once_with(1)
    process.wait_closed.assert_awaited_once()


async def test_private_ssh_round_trip(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("asyncssh")

    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("unexpected network operation")

    for name in ("connect", "bind", "listen"):
        monkeypatch.setattr(socket.socket, name, forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    async with demo.loopback() as (connection, pin):
        with pytest.raises(ValueError, match="unverified"):
            await demo.open_display(connection, pin[:-1] + ("A" if pin[-1] != "A" else "B"))
        async with await demo.open_display(connection, pin) as process:

            async def receive() -> tuple[Any, ...]:
                return INPUT.unpack(
                    await asyncio.wait_for(process.stdout.readexactly(INPUT.size), 4)
                )

            process.stdin.write(frame(1, b"\0\0\0\xff" * (FRAME_BYTES // 4)))
            assert await receive() == (b"BIN1", 1, ACK, 0, 0)
            assert await receive() == (b"BIN1", 1, DOWN, 180, 422)
            assert await receive() == (b"BIN1", 1, UP, 180, 422)
            process.stdin.write(frame(2, b"\xff" * FRAME_BYTES))
            assert await receive() == (b"BIN1", 2, ACK, 0, 0)
            assert await receive() == (b"BIN1", 2, RETURN, 0, 0)
            await asyncio.wait_for(process.wait_closed(), 3)
            assert process.exit_status == 0
        assert not connection.is_closed()


async def test_truncated_stream_fails_without_closing_connection() -> None:
    pytest.importorskip("asyncssh")
    async with demo.loopback() as (connection, pin):
        async with await demo.open_display(connection, pin) as process:
            process.stdin.write(b"BFR1")
            process.stdin.write_eof()
            await asyncio.wait_for(process.wait_closed(), 3)
            assert process.exit_status == 1
            assert await process.stdout.read() == b""
        assert not connection.is_closed()
