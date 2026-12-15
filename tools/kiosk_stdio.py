"""Rehearse a pinned binary SSH subsystem entirely on anonymous local streams."""

from __future__ import annotations

import argparse
import asyncio
import os
import re
import socket
from collections.abc import AsyncIterator
from contextlib import ExitStack, asynccontextmanager
from importlib import import_module
from typing import Any
from uuid import uuid4

from brilliant_kiosk_client import FRAME_BYTES, MockFramebuffer
from brilliant_kiosk_client.client import _pump
from tools.kiosk_host import RoomHost
from tools.kiosk_loopback import RELAY
from tools.kiosk_preview import DemoDisplay

SUBSYSTEM = "kiosk-offline-v1"


async def open_display(connection: Any, pin: str) -> Any:
    """Borrow an authenticated AsyncSSH connection. Never dial or close it."""
    key = connection.get_server_host_key()
    transport = connection.get_extra_info("socket")
    if (
        connection.is_closed()
        or not connection.get_extra_info("username")
        or transport is None
        or transport.family != socket.AF_UNIX
        or transport.getsockname()
        or transport.getpeername()
        or key is None
        or not re.fullmatch(r"SHA256:[A-Za-z0-9+/]{43}", pin)
        or key.get_fingerprint("sha256") != pin
    ):
        raise ValueError("unverified demo connection")
    return await connection.create_process(
        subsystem=SUBSYSTEM, encoding=None, request_pty=False, stderr=asyncio.subprocess.DEVNULL
    )


class _Screen(DemoDisplay):
    def __init__(self, events: int) -> None:
        super().__init__(events)
        self.display = MockFramebuffer(memoryview(bytearray(FRAME_BYTES * 3)))

    def draw(self, pixels: bytes) -> None:
        self.display.draw(pixels)
        super().draw(pixels)

    def clear(self) -> None:
        self.display.clear()
        super().clear()


def _exercise(source: int, sink: int) -> None:
    with os.fdopen(source, "rb"), os.fdopen(sink, "wb"):
        events, writer = os.pipe()
        with os.fdopen(events, "rb"), os.fdopen(writer, "wb"):
            screen = _Screen(writer)
            result = _pump(source, sink, screen, events, "mt")
            if result != "local_return" or not screen.changed or not screen.cleared:
                raise ValueError("incomplete demo")


async def _serve(process: Any) -> None:
    """The synthetic peer accepts a single fixed subsystem, never a shell command."""
    if process.subsystem != SUBSYSTEM or process.command or process.term_type:
        process.exit(1)
        return
    try:
        with ExitStack() as stack, ExitStack() as redirects:
            source, incoming = os.pipe2(os.O_NONBLOCK)
            stack.enter_context(os.fdopen(source, "rb"))
            frames = redirects.enter_context(os.fdopen(incoming, "wb"))
            outgoing, sink = os.pipe2(os.O_NONBLOCK)
            records = redirects.enter_context(os.fdopen(outgoing, "rb"))
            output = stack.enter_context(os.fdopen(sink, "wb"))
            await process.redirect(stdin=frames, stdout=records)
            redirects.pop_all()  # AsyncSSH now owns both transport ends.
            if process.is_closing():
                # A disconnect during redirect can precede registration of the pipes.
                await process.redirect(
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE
                )
                raise ConnectionError
            await asyncio.to_thread(_exercise, os.dup(source), os.dup(sink))
            output.close()
            # Let the relay consume the last BIN1 local-return record before exit.
            await process.stdout.drain()
    except Exception:
        process.exit(1)
    else:
        process.exit(0)
    await process.wait_closed()


@asynccontextmanager
async def loopback() -> AsyncIterator[tuple[Any, str]]:
    """No listener, user keys, SSH config or agent. Trust only this ephemeral host."""
    ssh = import_module("asyncssh")
    key = ssh.generate_private_key("ssh-ed25519")
    peer, local = socket.socketpair()
    with peer, local:
        server = asyncio.ensure_future(
            ssh.run_server(
                peer,
                config=None,
                server_host_keys=[key],
                encoding=None,
                process_factory=_serve,
                server_factory=lambda: _server(ssh),
            )
        )
        try:
            async with ssh.run_client(
                local,
                config=None,
                host="offline",
                username="offline",
                client_keys=None,
                agent_path=None,
                x509_trusted_certs=None,
                x509_trusted_cert_paths=[],
                gss_auth=False,
                gss_kex=False,
                known_hosts=([key.convert_to_public()], [], []),
            ) as connection:
                async with await server:
                    yield connection, key.get_fingerprint("sha256")
        finally:
            server.cancel()
            await asyncio.gather(server, return_exceptions=True)


def _server(ssh: Any) -> Any:
    server = ssh.SSHServer()
    server.begin_auth = lambda username: False
    return server


async def main() -> None:
    async with loopback() as (connection, pin):
        binding = RELAY["RoomBinding"](
            "office", pin, "/room-panel/office", "a" * 64, 1, str(uuid4()), str(uuid4())
        )

        def active() -> bool:
            return not connection.is_closed()

        host = RoomHost(binding, RELAY["RoomStream"], active, demo=True)
        relay = RELAY["RoomRelay"](binding, active)
        screen, wire = socket.socketpair()
        writer = None
        try:
            await relay.prepare(host.open)
            reader, writer = await asyncio.open_connection(sock=wire)
            async with await open_display(connection, pin) as process:

                async def attach(expected: Any) -> Any:
                    if expected != binding:
                        raise ValueError("unexpected binding")
                    await process.redirect(stdin=reader, stdout=writer)
                    return RELAY["RoomStream"](binding, screen, active)

                await relay.connect(attach)
                await relay.wait_ready()
                await asyncio.wait_for(process.wait_closed(), 20)
                if process.exit_status != 0:
                    raise ValueError("display failed")
                print(
                    "transport=asyncssh pin=verified tap=verified "
                    "local_return=verified cleared=verified"
                )
        finally:
            relay.close()
            await relay.wait_closed()
            host.close()
            await host.wait_closed()
            screen.close()
            if writer is None:
                wire.close()
            else:
                writer.close()
                await writer.wait_closed()


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    asyncio.run(asyncio.wait_for(main(), 60))
