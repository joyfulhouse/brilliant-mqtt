"""Panel-side serialization shared by commands, long-running processes and SFTP."""

from __future__ import annotations

import re
import secrets
import shlex

import asyncssh

_PYTHON = "/data/switch-embedded/env/bin/python3"
_DIRECTORY = "/run/brilliant-mqtt-writer"
_LOCK_SECONDS = 5

# Do not use the deployed tree, a pid, or an SSH channel as the lock. The
# supervisor stays outside the child's session and keeps the lock even when
# sftp-server closes inherited descriptors. A killed supervisor leaves BUSY.
_SUPERVISOR = """\
import fcntl, os, re, signal, subprocess, sys, time
root, seconds, expected, successor, command = sys.argv[1:]
original_mask = os.umask(0o077)
try:
    os.mkdir(root, 0o700)
except FileExistsError:
    pass
fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
info = os.fstat(fd)
if info.st_uid != os.geteuid() or info.st_mode & 0o077:
    sys.exit(125)
deadline = time.monotonic() + float(seconds)
while True:
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        break
    except BlockingIOError:
        if time.monotonic() >= deadline:
            sys.exit(125)
        time.sleep(0.05)
os.fchdir(fd)
try:
    with open("generation") as stream:
        current = stream.read(33)
except FileNotFoundError:
    with open("/proc/sys/kernel/random/boot_id") as stream:
        current = stream.read().strip().replace("-", "")
if not re.fullmatch("[0-9a-f]{32}", current):
    sys.exit(125)
if not expected:
    print(current)
    sys.exit(0)
if current != expected:
    sys.exit(125)

def publish(value):
    with open("next", "w") as stream:
        stream.write(value)
    os.replace("next", "generation")

signal.signal(signal.SIGHUP, signal.SIG_IGN)
publish("BUSY")
child = subprocess.Popen(["/bin/sh", "-c", command], cwd="/", start_new_session=True,
                         pass_fds=(fd,), umask=original_mask)
status = child.wait()
if status < 0 or status >= 128:
    sys.exit(125)
publish(successor)
sys.exit(status)
"""

# External OpenSSH/Dropbear SFTP servers only. A bare subsystem request would
# start an independently scheduled writer outside the generation check.
_SFTP = """\
for server in /usr/lib/openssh/sftp-server /usr/libexec/sftp-server \
/usr/lib/ssh/sftp-server /usr/libexec/openssh/sftp-server /usr/lib/sftp-server; do
    if test -x "$server"; then exec "$server"; fi
done
exit 127"""


def _invocation(expected: str = "", successor: str = "", command: str = "") -> str:
    return "exec " + shlex.join(
        [
            _PYTHON,
            "-I",
            "-S",
            "-c",
            _SUPERVISOR,
            _DIRECTORY,
            str(_LOCK_SECONDS),
            expected,
            successor,
            command,
        ]
    )


class MutationFence:
    """Consume one generation per dispatch. Never rebase a stale session."""

    def __init__(self) -> None:
        self._generation: str | None = None

    async def wrap(self, conn: asyncssh.SSHClientConnection, command: str) -> str:
        if self._generation is None:
            observed = await conn.run(_invocation(), check=False, timeout=15)
            generation = str(observed.stdout).strip()
            if observed.exit_status != 0 or not re.fullmatch("[0-9a-f]{32}", generation):
                raise OSError("panel_writer_unsettled")
            if self._generation is not None:
                raise OSError("concurrent_panel_writer")
            self._generation = generation
        expected = self._generation
        # Even a lost reply must consume this token locally. A following command
        # can only run if its predecessor published the successor under lock.
        self._generation = secrets.token_hex(16)
        return _invocation(expected, self._generation, command)

    async def open_sftp(self, conn: asyncssh.SSHClientConnection) -> asyncssh.SFTPClient:
        import asyncio

        from asyncssh.sftp import start_sftp_client

        command = await self.wrap(conn, _SFTP)
        writer, reader, _ = await conn.open_session(command, encoding=None)
        try:
            return await start_sftp_client(
                conn, asyncio.get_running_loop(), "strict", reader, writer, "utf-8", "strict", 3
            )
        except BaseException:
            writer.close()
            raise
