"""Write-ahead evidence for an explicitly requested panel update."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import uuid4

from homeassistant.core import HomeAssistant
from homeassistant.helpers import json as json_util

from . import panel_ops
from .provisioning_journal import _async_settle_storage
from .release_identity import ReleaseIdentity
from .shell import PanelProcess, PanelShell, RunResult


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
        self._authorize = intent.authorize
        self._path = path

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
        await self._shell.put_bytes(data, remote_path, mode)
        self._authorize()

    async def put_dir(self, local_dir: str, remote_dir: str) -> None:
        self._authorize()
        await self._shell.put_dir(local_dir, remote_dir)
        self._authorize()

    async def put_file(self, local_path: str, remote_path: str, mode: int) -> None:
        self._authorize()
        await self._shell.put_file(local_path, remote_path, mode)
        self._authorize()
