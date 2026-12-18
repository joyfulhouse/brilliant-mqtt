"""One versioned install's proof for retiring a named healthy soak."""

from __future__ import annotations

import asyncio
import os
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

from . import panel_ops
from .const import CONF_HOST, CONF_MANAGEMENT_ID, DOMAIN, PANEL_VAR_DIR
from .entry_data import FleetPanelStore, LegacyPanelStore
from .incumbent_health import PILOT_ENV
from .panel_ops import PanelOpError
from .provisioning_journal import ProvisioningOperation, ProvisioningPhase, RetainedRollback
from .release_identity import ReleaseIdentity, _release_version
from .shell import PanelShell

if TYPE_CHECKING:
    from .manager import PanelManager
    from .update_intent import UpdateIntent


class SoakRetained(PanelOpError):
    """A normal rollback hold is not a panel health fault."""


def _require(condition: bool) -> None:
    if not condition:
        raise SoakRetained("baseline_retained_finalize_first")


def bind_soak(
    manager: PanelManager, retained: RetainedRollback, intent: UpdateIntent
) -> tuple[Callable[[], None], Callable[[], None]]:
    from .canary_actions import _candidates
    from .panel_provisioner import normalized_panel_host

    record = retained.record
    request = record.panel_request
    owner = manager.store
    old = _release_version(record.staged_version)
    new = _release_version(intent.candidate["bridge"].version)
    _require(
        retained.state == "soak"
        and retained.recovery_deployment_id is None
        and retained.finalization_origin is None
        and record.operation
        in {
            ProvisioningOperation.UPDATE,
            ProvisioningOperation.INSTALL,
            ProvisioningOperation.UPGRADE,
        }
        and record.phase is ProvisioningPhase.STAGED
        and record.last_error is None
        and old is not None
        and new is not None
        and new > old
        and "bridge" in request.selected_components
        and request.selected_components == manager._identity_components()
        and request.host == owner.data.get(CONF_HOST)
    )
    if not isinstance(owner, (FleetPanelStore, LegacyPanelStore)):
        raise SoakRetained("baseline_retained_finalize_first")
    panel = owner.subentry if isinstance(owner, FleetPanelStore) else None
    data = dict(owner.data)

    def owner_check() -> None:
        intent.authorize()
        matches = _candidates(manager.hass, record)
        _require(
            len(matches) == 1
            and matches[0][0] is owner.entry
            and matches[0][1] is panel
            and dict(owner.data) == data
            and os.environ.get(PILOT_ENV) != request.fingerprint
        )
        for entry in manager.hass.config_entries.async_entries(DOMAIN):
            for other in entry.subentries.values() or (entry,):
                if other is (panel or owner.entry):
                    continue
                host = other.data.get(CONF_HOST)
                _require(
                    (
                        not isinstance(host, str)
                        or normalized_panel_host(host) != normalized_panel_host(request.host)
                    )
                    and other.data.get(CONF_MANAGEMENT_ID) != owner.management_id
                )

    def authorize() -> None:
        owner_check()
        manager._require_healthy_soak(record.staged_version, record.transaction_id.hex)

    authorize()
    return authorize, owner_check


def _proof_command(retained: RetainedRollback, expected: dict[str, ReleaseIdentity]) -> str:
    record = retained.record
    package = PANEL_VAR_DIR + ("/current" if expected["bridge"].layout == "release_link" else "")
    # Check the actual running selection independently of retained MQTT delivery.
    # Only process identity leaves the panel. Never echo process environment data.
    return f"""
import signal, subprocess, time
signal.alarm(60)
root = Path({PANEL_VAR_DIR!r})
expected = { {k: v.as_dict() for k, v in expected.items()}!r}
def service():
    raw = subprocess.check_output(
        ["systemctl", "show", "brilliant-mqtt", "-p", "MainPID", "-p", "ActiveState",
         "-p", "SubState"], timeout=8, text=True)
    state = dict(line.split("=", 1) for line in raw.splitlines())
    pid = int(state["MainPID"])
    if pid <= 1 or state["ActiveState"] != "active" or state["SubState"] != "running":
        raise SystemExit(1)
    proc = Path("/proc") / str(pid)
    started = proc.joinpath("stat").read_text().rsplit(")", 1)[1].split()[19]
    args = proc.joinpath("cmdline").read_bytes().split(b"\\0")
    if args != [{panel_ops._PANEL_PYTHON.encode()!r}, b"-m", b"brilliant_mqtt", b""]:
        raise SystemExit(1)
    if expected["bridge"]["layout"] == "release_link":
        target = root / "releases" / {f"{record.staged_version}--{record.transaction_id.hex}"!r}
        if ((root/"current").resolve(strict=True) != target
                or not (proc/"cwd").samefile(target/"app")):
            raise SystemExit(1)
    # heartbeat.PhaseRecord is updated on successful bus reads at most every 10s.
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    phase = Path("/run/brilliant-mqtt/bus-phase")
    if phase.is_symlink() or not phase.is_file() or phase.stat().st_size > 512:
        raise SystemExit(1)
    fields = phase.read_text().split()
    if (len(fields) != 8 or fields[:5] != ["v2", "bus", str(pid), started, boot]
            or fields[7] != "success" or not 0 <= float(fields[5]) <= float(fields[6])
            or not 0 <= time.monotonic() - float(fields[6]) <= 30):
        raise SystemExit(1)
    environment = proc.joinpath("environ").read_bytes().split(b"\\0")
    for key, value in (
        (b"BRILLIANT_DEPLOYMENT_ID", {record.transaction_id.hex.encode()!r}),
        (b"BRILLIANT_PANEL", {record.panel_request.slug.encode()!r}),
        (b"PYTHONPATH", {f"{package}/app:{package}/vendor".encode()!r}),
    ):
        if [x for x in environment if x.startswith(key+b"=")] != [key+b"="+value]:
            raise SystemExit(1)
    return boot + ":" + str(pid) + ":" + started
before = service()
if installed_identities(root, persist=False, components=list(expected)) != expected:
    raise SystemExit(1)
if any(private_record(root, key) != value for key, value in expected.items()):
    raise SystemExit(1)
if before != service():
    raise SystemExit(1)
print(before)
"""


@dataclass(slots=True, repr=False)
class SoakRollover:
    retained: RetainedRollback
    authorize: Callable[[], None]
    validate: Callable[[], Awaitable[None]]
    command: str
    expected: dict[str, ReleaseIdentity]
    owner_check: Callable[[], None]
    process: str | None = None

    @classmethod
    async def prepare(
        cls,
        manager: PanelManager,
        intent: UpdateIntent,
        shell: PanelShell,
        retained: RetainedRollback,
        validate: Callable[[], Awaitable[None]],
    ) -> SoakRollover:
        authorize, owner_check = bind_soak(manager, retained, intent)
        record = retained.record
        request = record.panel_request
        _require(shell.pinned_host_key() == request.public_key)
        expected = {}
        for key in request.selected_components:
            current = (intent.probe or {}).get(key)
            if current is None or current.deployment_id != record.transaction_id.hex:
                raise SoakRetained("baseline_retained_finalize_first")
            expected[key] = current
        bridge = expected["bridge"]
        target = intent.candidate["bridge"]
        _require(
            bridge.version == record.staged_version
            and bridge.digest != target.digest
            and bridge.release_ordinal is not None
            and target.release_ordinal is not None
            and target.release_ordinal > bridge.release_ordinal
        )
        command = panel_ops._identity_command(
            await panel_ops._identity_source(),
            _proof_command(retained, expected),
            "BRILLIANT_SOAK_PROOF",
        )
        rollover = cls(retained, authorize, validate, command, expected, owner_check)
        # Check the private records before ordinary admission can enroll anything.
        await rollover.check(shell)
        return rollover

    async def check(self, shell: PanelShell) -> None:
        self.authorize()
        async with asyncio.timeout(75):
            result = await shell.run(self.command)
        _require(
            result.exit_status == 0
            and not result.interrupted
            and not result.stderr
            and re.fullmatch(r"[0-9a-f-]{36}:[1-9][0-9]{0,9}:[0-9]{1,20}\n", result.stdout)
            is not None
            and self.process in (None, result.stdout)
        )
        self.process = result.stdout
        await self.validate()
        self.authorize()
