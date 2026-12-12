"""Write-ahead evidence for an explicitly requested panel update."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import asyncssh
from homeassistant.core import HomeAssistant
from homeassistant.helpers import json as json_util

from . import panel_ops
from .provisioning_journal import (
    ProvisioningJournal,
    ProvisioningOperation,
    ProvisioningPhase,
    RetainedRollback,
    _async_settle_storage,
)
from .release_identity import ReleaseIdentity
from .shell import PanelProcess, PanelShell, RunResult, _ShellOperations


class UpdateIntent:
    """Keep passive evidence across restart. Never reconstruct write authority."""

    def __init__(
        self,
        hass: HomeAssistant,
        owner: str,
        panel: str,
        components: tuple[str, ...],
        candidate: dict[str, ReleaseIdentity],
        audit: str | None,
        authorize: Callable[[], None],
    ) -> None:
        self.hass = hass
        self.authorize = authorize
        self.candidate = candidate
        self.audit = uuid4()
        self.request = uuid4().hex
        self.probe: dict[str, ReleaseIdentity | None] | None = None
        self.deadline = 0.0
        key = hashlib.sha256(owner.encode()).hexdigest()
        self.path = Path(hass.config.path(".storage", "brilliant_mqtt.update." + key))
        self.data: dict[str, Any] = {
            "request": self.request,
            "owner": owner,
            "panel": panel,
            "components": list(components),
            "candidate": {k: v.as_dict() for k, v in candidate.items()},
            "audit": audit or self.audit.hex,
            "attempt": 0,
            "stage": "queued",
        }

    def _persist(self, data: dict[str, Any]) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            previous = json.loads(self.path.read_bytes())
        except FileNotFoundError:
            previous = None
        if data["stage"] == self.data["stage"] == "transfer" and previous != self.data:
            raise panel_ops.PanelOpError("update_state_failed")
        if previous is not None:
            if not isinstance(previous, dict) or previous.get("owner") != data["owner"]:
                raise ValueError
            if previous["stage"] == "publishing" and previous["request"] != data["request"]:
                raise panel_ops.PanelOpError("update_audit_uncertain")
        json_util.save_json(str(self.path), data, private=True, atomic_writes=True)
        if json.loads(self.path.read_bytes()) != data:
            raise ValueError

    async def checkpoint(self, stage: str, **values: object) -> None:
        self.authorize()
        record = {**self.data, **values, "stage": stage}

        async def save() -> None:
            await self.hass.async_add_executor_job(self._persist, record)

        outcome = await _async_settle_storage(self.hass, save())
        if outcome.cancellation is not None:
            raise outcome.cancellation
        if isinstance(outcome.error, panel_ops.PanelOpError):
            raise outcome.error
        if outcome.error is not None:
            raise panel_ops.PanelOpError("update_state_failed")
        self.data = record
        self.authorize()

    async def check_candidate(self, path: str) -> None:
        if await panel_ops.candidate_identities(path) != self.candidate:
            raise panel_ops.PanelOpError("release_candidate_changed")
        self.authorize()


class AuthorizedShell:
    """Stop dispatching on unload, removal, or replacement of the pinned owner."""

    def __init__(self, shell: PanelShell, intent: UpdateIntent, path: str) -> None:
        self._shell = shell
        self._intent = intent
        self._revoked = False
        self._path = path
        self.retry_archive: Callable[[Exception, bytes], Awaitable[None]] | None = None
        if isinstance(shell, _ShellOperations):
            shell.guard_uploads(self._check_upload_owner)

    def _authorize(self) -> None:
        self._intent.authorize()
        if self._revoked:
            raise panel_ops.PanelOpError("panel_writer_unsettled")

    async def reconnect_for_transfer(self, pin: str) -> None:
        """A failed reconciliation must never lend a fresh connection to rollback."""
        self._authorize()
        try:
            await self._shell.connect()
            if self.pinned_host_key() != pin:
                raise panel_ops.PanelOpError("update_owner_changed")
            await self._verify_transfer()
        except BaseException:
            self._revoked = True
            raise

    async def _verify_transfer(self) -> None:
        """Require the live admission, its armed journal and the original writer chain."""
        from .panel_provisioner import panel_snapshot_from_stored

        intent = self._intent
        transaction = UUID(intent.data["transaction"])
        journal = ProvisioningJournal(intent.hass)
        active = await journal.async_load()
        if (
            active is None
            or active.operation is not ProvisioningOperation.UPDATE
            or active.transaction_id != transaction
            or active.phase is not ProvisioningPhase.ACTIVATION_PENDING
            or active.panel_request.slug != intent.data["panel"]
            or active.panel_request.public_key != self.pinned_host_key()
            or active.staged_version != intent.candidate["bridge"].version
            or active.prior_snapshot.baseline is None
            or await journal.async_retained(transaction)
            != RetainedRollback(replace(active, phase=ProvisioningPhase.STAGED))
        ):
            raise panel_ops.PanelOpError("provisioning_recovery_required")
        # The first command on the reconnected adapter consumes the interrupted
        # SFTP writer's successor. Never observe a fresh generation here.
        await self.verify_update()
        if await panel_ops._read_release_identities(self, probe=True) != intent.probe:
            raise panel_ops.PanelOpError("release_identity_changed")
        await panel_ops.verify_baseline(self, panel_snapshot_from_stored(active.prior_snapshot))
        await intent.check_candidate(self._path)

    async def before_audit(self) -> None:
        await self._intent.check_candidate(self._path)
        await self._intent.checkpoint("publishing")
        await self._intent.check_candidate(self._path)

    async def verify_update(self) -> None:
        # A fresh deployment acknowledgement alone cannot settle a late writer.
        await self._intent.check_candidate(self._path)
        if (await self.run("true")).exit_status != 0:
            raise panel_ops.PanelOpError("panel_writer_unsettled")

    async def connect(self) -> None:
        raise RuntimeError("already connected")

    async def close(self) -> None:
        await self._shell.close()

    def connect_reached_auth(self) -> bool:
        return self._shell.connect_reached_auth()

    def pinned_host_key(self) -> str | None:
        self._authorize()
        return self._shell.pinned_host_key()

    async def run(self, command: str) -> RunResult:
        if self._intent.data["stage"] == "publishing":
            await self._intent.check_candidate(self._path)
        self._authorize()
        result = await self._shell.run(command)
        self._authorize()
        return result

    async def start(self, command: str) -> PanelProcess:
        self._authorize()
        return await self._shell.start(command)

    async def put_bytes(self, data: bytes, remote_path: str, mode: int) -> None:
        if self._intent.data["stage"] == "publishing":
            await self._intent.check_candidate(self._path)
        self._authorize()
        if self.retry_archive is not None and remote_path == panel_ops._STAGING_TARBALL:
            retry, self.retry_archive = self.retry_archive, None
            try:
                await self._shell.put_bytes(data, remote_path, mode)
            except (OSError, asyncssh.Error) as error:
                await retry(error, data)
        else:
            await self._shell.put_bytes(data, remote_path, mode)
        self._authorize()

    async def _check_upload_owner(self) -> None:
        self._authorize()

    async def put_dir(self, local_dir: str, remote_dir: str) -> None:
        self._authorize()
        await self._shell.put_dir(local_dir, remote_dir)
        self._authorize()

    async def put_file(self, local_path: str, remote_path: str, mode: int) -> None:
        self._authorize()
        await self._shell.put_file(local_path, remote_path, mode)
        self._authorize()
