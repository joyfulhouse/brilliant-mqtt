"""Write-ahead evidence for an explicitly requested panel update."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncssh
from homeassistant.core import HomeAssistant
from homeassistant.helpers import json as json_util

from . import panel_ops
from .provisioning_journal import (
    ProvisioningJournal,
    ProvisioningJournalError,
    ProvisioningOperation,
    ProvisioningPhase,
    ProvisioningRecord,
    RetainedRollback,
    _async_settle_storage,
)
from .release_identity import ReleaseIdentity
from .shell import PanelProcess, PanelShell, RunResult, _ShellOperations
from .soak_rollover import SoakRollover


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
        self.allow_rollover = False
        self.soak: RetainedRollback | None = None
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
        if self.data["stage"] != "queued" and previous != self.data:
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

    async def verify_checkpoint(self) -> None:
        try:
            stored = json.loads(await self.hass.async_add_executor_job(self.path.read_bytes))
        except (OSError, ValueError):
            raise panel_ops.PanelOpError("update_state_failed") from None
        if stored != self.data:
            raise panel_ops.PanelOpError("update_state_failed")
        self.authorize()


class AuthorizedShell:
    """Stop dispatching on unload, removal, or replacement of the pinned owner."""

    def __init__(self, shell: PanelShell, intent: UpdateIntent, path: str) -> None:
        self._shell = shell
        self._intent = intent
        self.rollover: SoakRollover | None = None
        self._revoked = False
        self._unknown_dispatch = False
        self._lost_transport = False
        self._path = path
        self._active: ProvisioningRecord | None = None
        self._replaying = False
        self._rollback_check: Callable[[], Awaitable[None]] | None = None
        self.retry_archive: Callable[[Exception, bytes], Awaitable[None]] | None = None
        self.retry_layout: Callable[[], Awaitable[RunResult]] | None = None
        if isinstance(shell, _ShellOperations):
            shell.guard_uploads(self._check_upload_owner)

    def authorize_owner(self) -> None:
        self._intent.authorize()

    def require_acknowledged(self) -> None:
        """Never let a best-effort relay retry or swallow a lost write reply."""
        if self._unknown_dispatch:
            raise panel_ops.PanelOpError("panel_writer_unsettled")

    def guard_uploads(self, check: Callable[[], Awaitable[None]]) -> None:
        self._rollback_check = check

    def _authorize(self) -> None:
        self.authorize_owner()
        if self._revoked:
            raise panel_ops.PanelOpError("panel_writer_unsettled")

    async def bind_update(self, active: ProvisioningRecord) -> None:
        """Keep the original evidence, not a replacement read after a disconnect."""
        if self._active is not None:
            raise panel_ops.PanelOpError("provisioning_recovery_required")
        self._active = active
        await self._check_records(active)

    async def _check_records(self, active: ProvisioningRecord) -> None:
        try:
            await ProvisioningJournal(self._intent.hass).async_assert_action(
                RetainedRollback(replace(active, phase=ProvisioningPhase.STAGED)),
                active,
                self._authorize,
            )
        except ProvisioningJournalError:
            raise panel_ops.PanelOpError("provisioning_recovery_required") from None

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

    async def prepare_rollback(self, pin: str) -> None:
        """Recover a dropped transport once, before dispatching any restore step."""
        self._authorize()
        reconnect = self._lost_transport or (
            isinstance(self._shell, _ShellOperations) and self._shell.transport_closed()
        )
        if not self._unknown_dispatch and not reconnect:
            return
        active = self._active
        check = self._rollback_check
        if (
            active is None
            or check is None
            or active.panel_request.public_key != pin
            or self.pinned_host_key() != pin
            or active.transaction_id.hex != self._intent.data.get("transaction")
        ):
            raise panel_ops.PanelOpError("provisioning_recovery_required")
        # Keep the same adapter. A new MutationFence could observe a different
        # writer's generation and authorize restoration over its changes.
        try:
            await check()
            if reconnect:
                await self._shell.close()
                await check()
                if self.pinned_host_key() != pin:
                    raise panel_ops.PanelOpError("update_owner_changed")
                await self._shell.connect()
                await check()
                if self.pinned_host_key() != pin:
                    raise panel_ops.PanelOpError("update_owner_changed")
            # Consume only the original writer's successor, under its lock.
            # Never retry the lost command, or a failed restore.
            if (await self.run("true")).exit_status != 0:
                raise panel_ops.PanelOpError("panel_writer_unsettled")
            await check()
        except BaseException:
            self._revoked = True
            raise

    async def _verify_transfer(self) -> None:
        """Require the live admission, its armed journal and the original writer chain."""
        from .panel_provisioner import panel_snapshot_from_stored

        intent = self._intent
        active = self._active
        admission = panel_ops._RELEASE_ADMISSION.get()
        if (
            active is None
            or active.operation is not ProvisioningOperation.UPDATE
            or active.transaction_id.hex != intent.data["transaction"]
            or active.phase is not ProvisioningPhase.ACTIVATION_PENDING
            or active.panel_request.slug != intent.data["panel"]
            or active.panel_request.public_key != self.pinned_host_key()
            or active.staged_version != intent.candidate["bridge"].version
            or active.prior_snapshot.baseline is None
            or intent.probe is None
            or admission is None
            or not admission.active
            or admission.shell is not self
            or admission.transaction != intent.data["audit"]
        ):
            raise panel_ops.PanelOpError("provisioning_recovery_required")
        await self._check_records(active)
        # The first command on the reconnected adapter consumes the interrupted
        # SFTP writer's successor. Never observe a fresh generation here.
        await self.verify_update()
        expected = intent.probe
        bridge = active.prior_snapshot.baseline.identities.get("bridge")
        if bridge is not None:
            expected = {
                name: replace(identity, deployment_id=bridge.deployment_id) if identity else None
                for name, identity in expected.items()
            }
        if any(expected.get(key) != value for key, value in admission.incumbent.items()):
            raise panel_ops.PanelOpError("release_identity_changed")
        if await panel_ops._read_release_identities(self, probe=True) != expected:
            raise panel_ops.PanelOpError("release_identity_changed")
        await panel_ops.verify_baseline(self, panel_snapshot_from_stored(active.prior_snapshot))
        await self._check_replay()

    async def before_audit(self) -> None:
        await self._intent.check_candidate(self._path)
        await self._intent.checkpoint("publishing")
        await self._intent.check_candidate(self._path)

    async def verify_update(self) -> None:
        # A fresh deployment acknowledgement alone cannot settle a late writer.
        await self._intent.check_candidate(self._path)
        if (await self.run("true")).exit_status != 0:
            raise panel_ops.PanelOpError("panel_writer_unsettled")
        await self._intent.verify_checkpoint()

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
        retry = None
        if command == panel_ops.SNAPSHOT_LAYOUT_COMMAND:
            retry, self.retry_layout = self.retry_layout, None
        try:
            result = await self._shell.run(command)
        except (OSError, asyncssh.Error) as error:
            self._lost_transport |= isinstance(error, (ConnectionError, asyncssh.ConnectionLost))
            self._unknown_dispatch = True
            raise
        if result.interrupted or result.exit_status < 0:
            self._unknown_dispatch = True
            self.require_acknowledged()
        self._authorize()
        if (
            retry is not None
            and result == RunResult(panel_ops.SNAPSHOT_TIMING_EXIT, "", "")
            and self._intent.data["stage"] == "baseline"
            and self._active is None
        ):
            try:
                return await retry()
            except panel_ops.PanelOpError as error:
                # Checkpoint, candidate and journal refusals keep their own code.
                error.authoritative = True
                raise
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
            try:
                await self._shell.put_bytes(data, remote_path, mode)
            except (OSError, asyncssh.Error) as error:
                self._lost_transport |= isinstance(
                    error, (ConnectionError, asyncssh.ConnectionLost)
                )
                self._unknown_dispatch = True
                raise
        self._authorize()

    async def commit_bridge_configs(self, unit: bytes, env: bytes) -> bool:
        if not isinstance(self._shell, _ShellOperations):
            return False
        self._authorize()
        await self._check_replay()
        try:
            await self._shell.commit_bridge_configs(unit, env)
        except BaseException as error:
            self._lost_transport |= isinstance(error, (ConnectionError, asyncssh.ConnectionLost))
            self._unknown_dispatch = True
            raise
        self._authorize()
        return True

    async def _check_upload_owner(self) -> None:
        self._authorize()
        if self._rollback_check is not None:
            await self._rollback_check()
        if self._replaying:
            await self._check_replay()

    async def _check_replay(self) -> None:
        if self._active is None:
            raise panel_ops.PanelOpError("provisioning_recovery_required")
        await self._intent.check_candidate(self._path)
        await self._intent.verify_checkpoint()
        await self._check_records(self._active)

    async def replay_archive(self, archive: bytes) -> Exception | None:
        self._replaying = True
        try:
            self._authorize()
            try:
                if isinstance(self._shell, _ShellOperations):
                    await self._check_replay()
                    # A dropped read-only probe may retry without declaring an
                    # unknown publication. The adapter still owns the same fence.
                    observed, offset = await panel_ops.archive_prefix(self._shell, archive)
                    await self._shell.put_archive(
                        archive, panel_ops._STAGING_TARBALL, observed, offset
                    )
                else:
                    await self._shell.put_bytes(archive, panel_ops._STAGING_TARBALL, 0o600)
            except (OSError, asyncssh.Error) as error:
                # Only the unselected staging archive is safe to retry.
                return error
            await self._check_replay()
            return None
        finally:
            self._replaying = False

    async def put_dir(self, local_dir: str, remote_dir: str) -> None:
        self._authorize()
        await self._shell.put_dir(local_dir, remote_dir)
        self._authorize()

    async def put_file(self, local_path: str, remote_path: str, mode: int) -> None:
        self._authorize()
        await self._shell.put_file(local_path, remote_path, mode)
        self._authorize()
