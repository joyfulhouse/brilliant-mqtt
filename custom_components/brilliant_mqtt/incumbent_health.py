"""Opt-in, single-host restart proof before capturing a canary baseline."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from enum import StrEnum
from typing import TYPE_CHECKING
from uuid import uuid4

from . import panel_ops
from .const import PANEL_ENV_FILE, PANEL_VAR_DIR, SERVICE_NAME
from .panel_health import PanelHealthError
from .panel_ops import PanelLayout, PanelOpError, PanelSnapshot
from .shell import PanelShell

if TYPE_CHECKING:
    from .panel_provisioner import _HealthObserver

PILOT_ENV = "BRILLIANT_INCUMBENT_PILOT_FINGERPRINT"
_ACK_SECONDS = 20.0
_SNAPSHOT_SECONDS = 90.0
_IDENTITY_SECONDS = 60.0
_LOGGER = logging.getLogger(__name__)
_DRAINING: set[asyncio.Task[object]] = set()


class RehearsalStage(StrEnum):
    SUBSCRIBE = "subscribe"
    BASELINE = "baseline"
    IDENTITY = "identity"
    ROTATE = "rotate"
    RESTART = "restart"
    HEALTH = "health"
    SNAPSHOT = "snapshot"
    CORRELATION = "correlation"
    CLOSE = "close"


# Actionable panel evidence keeps its own code: a bridge that crash-loops after
# fresh health, or changed release bytes, must not read as a generic stage failure.
_PASSTHROUGH_CODES = frozenset({"service_crash_looping", "release_identity_changed"})

REHEARSAL_ERRORS = frozenset(
    f"rehearsal_{stage}_{reason}" for stage in RehearsalStage for reason in ("timeout", "failed")
) | {"rehearsal_health_mismatch", "rehearsal_snapshot_changed"}


@dataclass(slots=True, repr=False)
class UpdatePilot:
    """A single service call's authorization, never stored on a manager or in HA."""

    fingerprint: str | None
    is_current: Callable[[], bool]
    outcome: str = "not_run"
    elapsed_ms: int = 0

    def require(self, fingerprint: str) -> None:
        if not fingerprint or self.fingerprint != fingerprint or not self.is_current():
            raise PanelOpError("update_owner_changed")

    def report(self) -> dict[str, str | int]:
        return {"rehearsal": self.outcome, "rehearsal_ms": self.elapsed_ms}


def _rotation(snapshot: PanelSnapshot, deployment: str) -> tuple[str, PanelSnapshot]:
    """Replace only the existing correlation bytes, never upload a saved env."""
    env = snapshot.environment_file
    data = env.content
    if data is None or not snapshot.bridge_service.active or snapshot.baseline is not None:
        raise PanelOpError("baseline_correlation_unsupported")
    field = b"BRILLIANT_DEPLOYMENT_ID"
    match = re.search(rb'(?m)^BRILLIANT_DEPLOYMENT_ID=("?)([0-9a-f]{32})\1\r?$', data)
    if match is None or data.count(field) != 1 or not re.fullmatch("[0-9a-f]{32}", deployment):
        raise PanelOpError("baseline_correlation_unsupported")
    offset = match.start(2)
    updated = data[:offset] + deployment.encode() + data[match.end(2) :]
    expected = replace(snapshot, environment_file=replace(env, content=updated))
    package = PANEL_VAR_DIR + ("/current" if snapshot.layout is PanelLayout.RELEASE_LINK else "")
    # An open descriptor pins the inode across concurrent atomic replacements.
    # Check the entire current file under a nonblocking lock before pwrite.
    command = f"""{panel_ops._PANEL_PYTHON} - <<'BRILLIANT_REHEARSE'
import fcntl, hashlib, os, stat
from pathlib import Path
package = Path({package!r}) / "app/brilliant_mqtt"
main = (package / "__main__.py").read_bytes()
if (b"BRILLIANT_DEPLOYMENT_ID" not in (package / "config.py").read_bytes()
        or b'"deployment_id"' not in main or b"settings.deployment_id" not in main):
    raise SystemExit(1)
path = {PANEL_ENV_FILE!r}
fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
info = os.fstat(fd)
if (not stat.S_ISREG(info.st_mode) or info.st_nlink != 1
        or stat.S_IMODE(info.st_mode) != {env.mode!r}
        or hashlib.sha256(os.pread(fd, {len(data) + 1}, 0)).hexdigest()
            != {hashlib.sha256(data).hexdigest()!r}
        or not os.path.samestat(info, os.lstat(path))
        or os.fstat(fd).st_ctime_ns != info.st_ctime_ns):
    raise SystemExit(1)
if os.pwrite(fd, {deployment.encode()!r}, {offset}) != 32:
    raise SystemExit(1)
os.fsync(fd)
if (not os.path.samestat(info, os.lstat(path))
        or hashlib.sha256(os.pread(fd, {len(data) + 1}, 0)).hexdigest()
            != {hashlib.sha256(updated).hexdigest()!r}):
    raise SystemExit(1)
BRILLIANT_REHEARSE"""
    return command, expected


async def _bounded[T](operation: Awaitable[T], seconds: float, stage: RehearsalStage) -> T:
    """Bound even a transport that ignores cancellation during teardown."""
    reason = "failed"
    passthrough: str | None = None

    async def capture() -> tuple[T] | None:
        nonlocal reason, passthrough
        try:
            return (await operation,)
        except PanelOpError as error:
            code = str(error).partition(":")[0]
            if code in _PASSTHROUGH_CODES:
                passthrough = code
            return None
        except TimeoutError:
            reason = "timeout"
            return None
        except PanelHealthError as error:
            if error.code == "panel_health_timeout":
                reason = "timeout"
            elif stage is RehearsalStage.HEALTH and error.code == "panel_health_version_mismatch":
                reason = "mismatch"
            return None
        except (Exception, asyncio.CancelledError):
            return None

    task = asyncio.create_task(capture())
    try:
        done, _ = await asyncio.wait({task}, timeout=seconds)
        if done and not task.cancelled() and (result := task.result()) is not None:
            return result[0]
        if done and passthrough is not None:
            raise PanelOpError(passthrough)
        raise PanelOpError(f"rehearsal_{stage}_{reason if done else 'timeout'}")
    finally:
        if not task.done():
            _DRAINING.add(task)
            task.add_done_callback(_DRAINING.discard)
            task.cancel()


async def _check_cancellation() -> None:
    """Deliver queued cancellation and respect an earlier uncleared request."""
    await asyncio.sleep(0)
    owner = asyncio.current_task()
    if owner is not None and owner.cancelling():
        raise asyncio.CancelledError


async def _settled_ack(shell: PanelShell, action: str) -> None:
    async def acknowledged() -> str | None:
        try:
            result = await _bounded(
                shell.run(f"systemctl {action} {SERVICE_NAME}"),
                _ACK_SECONDS,
                RehearsalStage.RESTART,
            )
            return (
                None
                if result.exit_status == 0 and not result.interrupted
                else "rehearsal_restart_failed"
            )
        except PanelOpError as error:
            if str(error) == "rehearsal_restart_timeout":
                return "rehearsal_restart_timeout"
            return "rehearsal_restart_failed"
        except (Exception, asyncio.CancelledError):
            return "rehearsal_restart_failed"

    task = asyncio.create_task(acknowledged())
    cancellation = None
    while not task.done():
        try:
            await asyncio.wait({task})
        except asyncio.CancelledError as error:
            cancellation = error
    failure = "rehearsal_restart_failed" if task.cancelled() else task.result()
    if action == "start" and failure:
        _LOGGER.warning("Incumbent bridge recovery unconfirmed, check service before retry")
    if cancellation is not None:
        raise cancellation
    if action == "restart" and failure:
        raise PanelOpError(failure)


async def _restart(shell: PanelShell, verify: Callable[[], Awaitable[None]] | None = None) -> None:
    """Settle the one restart and recover even if health observation is cancelled."""
    await _check_cancellation()
    try:
        await _settled_ack(shell, "restart")
        if verify is not None:
            await verify()
    except BaseException:
        await _settled_ack(shell, "start")
        raise


async def async_rehearse(
    shell: PanelShell,
    snapshot: PanelSnapshot,
    fingerprint: str,
    panel: str,
    observer_factory: Callable[[str], _HealthObserver],
    health_seconds: float,
    *,
    pilot: UpdatePilot | None = None,
) -> PanelSnapshot:
    """Rotate before capture so the exact retained-arm proof stays unchanged."""
    if pilot is None:
        if (
            not fingerprint
            or os.environ.get(PILOT_ENV) != fingerprint
            or snapshot.layout is PanelLayout.ABSENT
        ):
            return snapshot
        return await _rehearse(shell, snapshot, panel, observer_factory, health_seconds)

    pilot.require(fingerprint)
    if pilot.outcome != "not_run" or snapshot.layout is PanelLayout.ABSENT:
        raise PanelOpError("baseline_correlation_unsupported")
    pilot.outcome = "running"
    loop = asyncio.get_running_loop()
    start = loop.time()
    try:
        observed = await _rehearse(shell, snapshot, panel, observer_factory, health_seconds)
        pilot.require(fingerprint)
    except asyncio.CancelledError:
        pilot.outcome = "cancelled"
        raise
    except BaseException:
        pilot.outcome = "failed"
        raise
    else:
        pilot.outcome = "passed"
        return observed
    finally:
        pilot.elapsed_ms = round((loop.time() - start) * 1000)


async def _rehearse(
    shell: PanelShell,
    snapshot: PanelSnapshot,
    panel: str,
    observer_factory: Callable[[str], _HealthObserver],
    health_seconds: float,
) -> PanelSnapshot:
    await _check_cancellation()
    admission = panel_ops._RELEASE_ADMISSION.get()
    if (
        admission is None
        or admission.shell is not shell
        or not admission.active
        or admission.owner is not asyncio.current_task()
        or admission.code_policy != "admit"
        or (bridge := admission.incumbent.get("bridge")) is None
    ):
        raise PanelOpError("rehearsal_identity_failed")
    deployment = uuid4().hex
    command, expected = _rotation(snapshot, deployment)
    observer = observer_factory(panel)
    try:
        await _bounded(observer.async_subscribe(), _ACK_SECONDS, RehearsalStage.SUBSCRIBE)
        if await _bounded(
            panel_ops.baseline_retained(shell), _ACK_SECONDS, RehearsalStage.BASELINE
        ):
            raise PanelOpError("baseline_retained_finalize_first")
        await _bounded(
            panel_ops._revalidate_release(shell, admission),
            _IDENTITY_SECONDS,
            RehearsalStage.IDENTITY,
        )
        result = await _bounded(shell.run(command), _ACK_SECONDS, RehearsalStage.ROTATE)
        if result.exit_status != 0 or result.interrupted:
            raise PanelOpError("baseline_changed")
        observer.mark_activation_started(bridge.version, deployment)

        async def verify() -> None:
            seconds = min(health_seconds, 90.0)
            evidence = await _bounded(
                observer.async_wait(bridge.version, seconds), seconds, RehearsalStage.HEALTH
            )
            if (
                evidence.panel != panel
                or evidence.agent_version != bridge.version
                or evidence.deployment_id != deployment
            ):
                raise PanelOpError("rehearsal_health_mismatch")

        await _restart(shell, verify)
        observed = await _bounded(
            panel_ops.snapshot_panel(shell), _SNAPSHOT_SECONDS, RehearsalStage.SNAPSHOT
        )
        if observed != expected:
            raise PanelOpError("rehearsal_snapshot_changed")
        await _bounded(
            panel_ops._refresh_admitted_correlation(
                shell, admission, f"BRILLIANT_DEPLOYMENT_ID={deployment}\n"
            ),
            _IDENTITY_SECONDS,
            RehearsalStage.CORRELATION,
        )
    except BaseException:
        try:
            await _bounded(observer.async_close(), _ACK_SECONDS, RehearsalStage.CLOSE)
        except PanelOpError:
            _LOGGER.warning("Incumbent health observer cleanup unconfirmed")
        raise
    else:
        await _bounded(observer.async_close(), _ACK_SECONDS, RehearsalStage.CLOSE)
        return observed
