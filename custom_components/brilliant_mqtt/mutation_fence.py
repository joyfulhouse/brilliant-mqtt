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
import ctypes, fcntl, os, re, signal, subprocess, sys, threading, time

def reject():
    print("BRILLIANT_WRITER_REJECTED", file=sys.stderr)
    sys.exit(125)

root, seconds, expected, successor, command = sys.argv[1:]
original_mask = os.umask(0o077)
try:
    os.mkdir(root, 0o700)
except FileExistsError:
    pass
fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
info = os.fstat(fd)
if info.st_uid != os.geteuid() or info.st_mode & 0o077:
    reject()
deadline = time.monotonic() + float(seconds)
while True:
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        break
    except BlockingIOError:
        if time.monotonic() >= deadline:
            reject()
        time.sleep(0.05)
os.fchdir(fd)
try:
    with open("generation") as stream:
        current = stream.read(33)
except FileNotFoundError:
    with open("/proc/sys/kernel/random/boot_id") as stream:
        current = stream.read().strip().replace("-", "")
if not re.fullmatch("[0-9a-f]{32}", current):
    reject()
if not expected:
    print(current)
    sys.exit(0)
if current != expected:
    reject()

def publish(value):
    with open("next", "w") as stream:
        stream.write(value)
    os.replace("next", "generation")

def relay(source, dest):
    # Stream SFTP and command output with bounded storage. After channel loss,
    # keep draining so the next child write cannot get SIGPIPE.
    with source:
        while data := os.read(source.fileno(), 32768):
            if dest is not None:
                try:
                    while data:
                        data = data[os.write(dest, data):]
                except OSError:
                    dest = None

stopping = False
def stop(signum, frame):
    global stopping
    stopping = True

# Linux PR_SET_CHILD_SUBREAPER. Even a double fork or a helper closing all
# inherited descriptors must settle before recovery can acquire the lock.
if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) != 0:
    reject()
signal.signal(signal.SIGHUP, signal.SIG_IGN)
signal.signal(signal.SIGTERM, stop)
publish("BUSY")
try:
    child = subprocess.Popen(["/bin/sh", "-c", command], cwd="/", start_new_session=True,
                             stdout=subprocess.PIPE, stderr=subprocess.PIPE, umask=original_mask)
except OSError:
    publish(os.urandom(16).hex())
    reject()
streams = [threading.Thread(target=relay, args=pair)
           for pair in ((child.stdout, 1), (child.stderr, 2))]
for stream in streams:
    stream.start()
while True:
    if stopping:
        # The leader has not been reaped, so its group ID cannot be reused.
        try:
            os.killpg(child.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass
        status = child.wait()
        break
    try:
        status = child.wait(timeout=0.05)
        break
    except subprocess.TimeoutExpired:
        pass
interrupted = status < 0 or status >= 128
while True:
    try:
        _, wait_status = os.wait()
    except ChildProcessError:
        break
    # The shell may exit successfully before an adopted writer is interrupted.
    # Keep reaping every survivor, but invalidate this session's successor.
    descendant = os.waitstatus_to_exitcode(wait_status)
    if descendant < 0 or descendant >= 128:
        interrupted = True
for stream in streams:
    stream.join()
if stopping or interrupted:
    # Settlement permits a fresh observation, never a queued dependent write.
    publish(os.urandom(16).hex())
    if stopping and status in (0, -signal.SIGTERM, 128 + signal.SIGTERM):
        print("BRILLIANT_SUPERVISOR_STOPPED", file=sys.stderr)
    sys.exit(128)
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


class PanelWriterError(OSError):
    """The supervisor could not admit this command."""


def command_status(status: int | None, stderr: str) -> int:
    """Separate a supervisor refusal from a command's own exit 125."""
    if status == 125 and stderr.strip() == "BRILLIANT_WRITER_REJECTED":
        raise PanelWriterError("panel_writer_unsettled")
    if status is None or status == 128:
        return -1
    return status


class MutationFence:
    """Consume one generation per dispatch. Never rebase a stale session."""

    def __init__(self) -> None:
        self._generation: str | None = None

    async def wrap(self, conn: asyncssh.SSHClientConnection, command: str) -> str:
        if self._generation is None:
            try:
                observed = await conn.run(_invocation(), check=False, timeout=15)
            except (OSError, asyncssh.Error) as error:
                raise PanelWriterError("panel_writer_unsettled") from error
            generation = str(observed.stdout).strip()
            if observed.exit_status != 0 or not re.fullmatch("[0-9a-f]{32}", generation):
                raise PanelWriterError("panel_writer_unsettled")
            if self._generation is not None:
                raise PanelWriterError("concurrent_panel_writer")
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
