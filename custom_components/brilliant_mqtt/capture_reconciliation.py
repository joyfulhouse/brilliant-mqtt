"""Direct admin reconciliation for a reviewed, unused historical fixed capture."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import os
import re
import stat
import time
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import voluptuous as vol
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import (
    HomeAssistant,
    ServiceCall,
    ServiceResponse,
    SupportsResponse,
    callback,
)
from homeassistant.exceptions import HomeAssistantError, Unauthorized
from homeassistant.helpers import config_validation as cv
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.service import async_register_admin_service

from . import capture_proof, panel_ops
from .canary_actions import _candidates, _pin
from .const import (
    AVAILABILITY_ONLINE,
    CONF_HOST,
    CONF_IDENTITY_FINGERPRINT,
    CONF_MANAGEMENT_ID,
    CONF_PANEL,
    CONF_PROVISIONING_TRANSACTION_ID,
    CONF_SSH_HOST_KEY,
    DOMAIN,
)
from .entry_data import FleetPanelStore, PanelConfig
from .fleet_manager import FleetManager, _is_exact_fleet_entry, _shared_ssh_lock
from .manager import PanelManager, _payload_dir
from .panel_provisioner import _settle
from .provisioning_journal import JOURNAL_STORAGE_KEY, ProvisioningJournal, RetainedRollback
from .release_identity import ReleaseIdentity
from .shell import AsyncsshShell, HostIdentity, PanelShell, async_verify_host_identity

_ID = vol.All(str, vol.Match(r"^[0-9a-f]{32}\Z"))
_DIGEST = vol.All(str, vol.Match(r"^[0-9a-f]{64}\Z"))
_SCHEMA = vol.Schema(
    {
        vol.Required("mode"): vol.In(("preflight", "isolate", "verify_only")),
        vol.Required("update_entity"): vol.All(str, cv.entity_id),
        vol.Required("fingerprint"): vol.All(str, vol.Match(r"^SHA256:[A-Za-z0-9+/]{43}\Z")),
        vol.Required("capture_id"): _ID,
        vol.Required("deployment_id"): _ID,
        vol.Required("historical_deployment_id"): _ID,
        vol.Required("manifest_sha256"): _DIGEST,
        vol.Required("archive_sha256"): _DIGEST,
        vol.Required("historical_bridge_sha256"): _DIGEST,
        vol.Required("current_bridge_sha256"): _DIGEST,
        vol.Optional("intent_sha256"): _DIGEST,
        vol.Optional("confirm_unused_backup"): bool,
    },
    extra=vol.PREVENT_EXTRA,
)
_TIMEOUT = 300.0
_PRIOR_CANDIDATE = {
    "bridge": "11838c57d4eae8a7a6a72e4e47d1673e4d40230d2975cb7cc76a1f5b3a9fb940",
    "wifi_watchdog": "7146c9c81da9c75159be4b1d65edf65c493a2a0a0e5bb919631c04bd86b45e3a",
    "bus_watchdog": "11675050dbfe4beb2835f0a7d93e7557da40cdd245b7391d160636a662f9c73a",
}
_CANDIDATE_0180 = {
    "bridge": "2ff2bd22249b15def0012ed9982c6cb6b338c3bf2001feb82883acdccb897963",
    "wifi_watchdog": "7146c9c81da9c75159be4b1d65edf65c493a2a0a0e5bb919631c04bd86b45e3a",
    "bus_watchdog": "31cad07d8207c9daa7d43412ade6d42da06c4c4224233c34a05aea0a3e67e044",
}


class _Refusal(Exception):
    """Fixed reasons only. Transport and storage exceptions never cross the service boundary."""


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError
    return result


def _private_read(path: Path, limit: int) -> bytes | None:
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(descriptor, "rb") as stream:
        info = os.fstat(descriptor)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or stat.S_IMODE(info.st_mode) != 0o600
            or info.st_uid != os.geteuid()
            or not 0 < info.st_size <= limit
        ):
            raise ValueError
        raw = stream.read(limit + 1)
        current = path.lstat()
        if (
            len(raw) != info.st_size
            or not os.path.samestat(info, current)
            or info.st_ctime_ns != current.st_ctime_ns
        ):
            raise ValueError
        return raw


def _disk_rows(storage: Path) -> dict[str, RetainedRollback]:
    """Reject ambiguity before HA Store can treat corrupt or cached data as absent."""
    if not stat.S_ISDIR(storage.lstat().st_mode):
        raise ValueError
    if any(
        name == JOURNAL_STORAGE_KEY
        or name.startswith(
            (JOURNAL_STORAGE_KEY + ".corrupt.", JOURNAL_STORAGE_KEY + ".retained.corrupt.")
        )
        for name in os.listdir(storage)
    ):
        raise ValueError
    key = JOURNAL_STORAGE_KEY + ".retained"
    raw = _private_read(storage / key, 16 * 1024 * 1024)
    if raw is None:
        return {}
    envelope = json.loads(raw, object_pairs_hook=_unique)
    if (
        set(envelope) != {"version", "minor_version", "key", "data"}
        or envelope["key"] != key
        or type(envelope["version"]) is not int
        or envelope["version"] != 1
        or type(envelope["minor_version"]) is not int
        or envelope["minor_version"] != 1
        or set(envelope["data"]) != {"records"}
        or len(envelope["data"]["records"]) > 256
    ):
        raise ValueError
    return {
        key: RetainedRollback._from_storage(value)
        for key, value in envelope["data"]["records"].items()
    }


def _intent(
    storage: Path,
    owner: str,
    panel: str,
    components: tuple[str, ...],
    digest: str | None,
    bundled: Mapping[str, ReleaseIdentity],
) -> str:
    """Allow only an absent file or the exact expired, pre-publication request.

    A refused update rewrites the checkpoint before admission. Keep the
    exact released candidates across HA upgrades without accepting a mix
    of components from different releases.
    """
    path = storage / ("brilliant_mqtt.update." + hashlib.sha256(owner.encode()).hexdigest())
    raw = _private_read(path, 16384)
    if raw is None and digest is None:
        return ""
    if raw is None or hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError
    data = json.loads(raw, object_pairs_hook=_unique)
    if (
        set(data)
        != {
            "request",
            "owner",
            "panel",
            "components",
            "candidate",
            "audit",
            "attempt",
            "stage",
            "max_attempts",
            "deadline",
        }
        or data["owner"] != owner
        or data["panel"] != panel
        or data["components"] != list(components)
        or data["stage"] not in ("connect", "admission")
        or type(data["attempt"]) is not int
        or type(data["max_attempts"]) is not int
        or not 1 <= data["attempt"] <= data["max_attempts"] == 5
        or type(data["deadline"]) not in (int, float)
        or not math.isfinite(data["deadline"])
        or not 0 < data["deadline"] < time.time()
        or not re.fullmatch("[0-9a-f]{32}", data["request"])
        or not re.fullmatch("[0-9a-f]{32}", data["audit"])
        or not isinstance(data["candidate"], dict)
        or data["candidate"].keys() != _PRIOR_CANDIDATE.keys()
    ):
        raise ValueError
    candidate = {
        name: ReleaseIdentity.from_dict(value) for name, value in data["candidate"].items()
    }
    prior = {
        name: ReleaseIdentity("0.17.2", 14, expected, None, "candidate")
        for name, expected in _PRIOR_CANDIDATE.items()
    }
    previous = {
        name: ReleaseIdentity("0.18.0", 15, expected, None, "candidate")
        for name, expected in _CANDIDATE_0180.items()
    }
    if candidate not in (prior, previous, dict(bundled)):
        raise ValueError
    return str(data["audit"])


@dataclass(frozen=True, slots=True, repr=False)
class _Owner:
    hass: HomeAssistant
    user_id: str
    entity: er.RegistryEntry
    manager: PanelManager
    store: FleetPanelStore
    panel: PanelConfig
    identity: HostIdentity
    deployment: str

    @classmethod
    def resolve(cls, hass: HomeAssistant, user_id: str, data: Mapping[str, Any]) -> _Owner:
        entity = er.async_get(hass).async_get(data["update_entity"])
        if (
            entity is None
            or entity.domain != "update"
            or entity.platform != DOMAIN
            or entity.disabled
            or not entity.config_entry_id
            or not entity.config_subentry_id
            or (entry := hass.config_entries.async_get_entry(entity.config_entry_id)) is None
            or not _is_exact_fleet_entry(entry)
            or entry.state is not ConfigEntryState.LOADED
            or not isinstance(entry.runtime_data, FleetManager)
            or (manager := entry.runtime_data.panels.get(entity.config_subentry_id)) is None
            or entity.unique_id != f"{manager.management_id}_agent_update"
            or not isinstance(store := manager.store, FleetPanelStore)
            or store.entry is not entry
            or store.subentry_id != entity.config_subentry_id
        ):
            raise _Refusal("capture_owner_changed")
        panel = PanelConfig.from_subentry(store.subentry)
        identity = HostIdentity(panel.ssh_host_key, data["fingerprint"])
        return cls(hass, user_id, entity, manager, store, panel, identity, data["deployment_id"])

    def check(self) -> None:
        manager, panel, entry = self.manager, self.panel, self.store.entry
        if (
            self.hass.config_entries.async_get_entry(entry.entry_id) is not entry
            or not _is_exact_fleet_entry(entry)
            or entry.state is not ConfigEntryState.LOADED
            or entry.runtime_data.panels.get(self.store.panel_id) is not manager
            or entry.subentries.get(self.store.subentry_id) is not self.store.subentry
            or er.async_get(self.hass).async_get(self.entity.entity_id) is not self.entity
            or manager.store is not self.store
            or not manager._repairing
            or manager._ssh_lock is not _shared_ssh_lock(self.hass)
            or not manager._ssh_lock.locked()
            or PanelConfig.from_subentry(self.store.subentry) != panel
            or manager.panel != panel.panel
            or panel.ssh_username != "root"
            or panel.identity_fingerprint != self.identity.fingerprint
            or panel.provisioning_transaction_id is not None
            or manager._shutting_down
            or manager._recovery_cancel is not None
            or manager._recovery_deferred
            or manager._broker_available() is not True
            or manager.availability != AVAILABILITY_ONLINE
            or not manager.meta
            or manager.meta.get("agent_version") != "0.17.1"
            or manager.meta.get("deployment_id") != self.deployment
            or "degraded" in manager.meta
        ):
            raise _Refusal("capture_owner_changed")
        for candidate in self.hass.config_entries.async_entries(DOMAIN):
            others = [candidate.data] + [
                item.data
                for item in candidate.subentries.values()
                if item is not self.store.subentry
            ]
            for data in others:
                if (
                    data.get(CONF_HOST) == panel.host
                    or data.get(CONF_PANEL) == panel.panel
                    or data.get(CONF_SSH_HOST_KEY) == panel.ssh_host_key
                    or data.get(CONF_IDENTITY_FINGERPRINT) == panel.identity_fingerprint
                    or data.get(CONF_MANAGEMENT_ID)
                    in (panel.management_id, panel.identity_fingerprint)
                    or data.get(CONF_PROVISIONING_TRANSACTION_ID) is not None
                    or _pin(data, fingerprint=panel.identity_fingerprint) == self.identity
                ):
                    raise _Refusal("capture_owner_changed")
        for (domain, issue), repair in ir.async_get(self.hass).issues.items():
            if issue.startswith("storage_corruption_" + JOURNAL_STORAGE_KEY):
                raise _Refusal("capture_recovery_pending")
            if domain != DOMAIN:
                continue
            if issue.startswith(("canary_new_address_", "fleet_storage_")):
                raise _Refusal("capture_recovery_pending")
            # HA retains inactive metadata for nonpersistent repairs across
            # restarts. Dismissing a live repair leaves it active.
            if issue.startswith("provisioning_rollback_") and (
                repair.active
                or repair.is_persistent
                or not re.fullmatch(r"provisioning_rollback_[0-9a-f]{32}", issue)
            ):
                raise _Refusal("capture_recovery_pending")

    def check_soaks(self, rows: tuple[RetainedRollback, ...], data: Mapping[str, Any]) -> None:
        reserved = {data["capture_id"], self.deployment, data["historical_deployment_id"]}
        seen: set[str] = set()
        for manager in self.store.entry.runtime_data.panels.values():
            if (
                manager is not self.manager
                and manager.meta
                and manager.meta.get("deployment_id") in reserved
            ):
                raise _Refusal("capture_recovery_pending")
        for row in rows:
            request = row.record.panel_request
            baseline = row.record.prior_snapshot.baseline
            owners = _candidates(self.hass, row.record)
            if baseline is None:
                raise _Refusal("capture_recovery_pending")
            claims = {
                baseline.identifier,
                baseline.digest,
                request.fingerprint,
                request.slug,
                request.host,
            }
            if (
                row.state != "soak"
                or row.recovery_deployment_id is not None
                or row.finalization_origin is not None
                or row.record.transaction_id.hex in reserved
                or baseline.identifier in reserved
                or any(
                    identity.deployment_id in reserved for identity in baseline.identities.values()
                )
                or seen.intersection(claims)
                or baseline.digest in (data["manifest_sha256"], data["archive_sha256"])
                or request.fingerprint == self.identity.fingerprint
                or request.slug == self.panel.panel
                or request.host == self.panel.host
                or request.public_key == self.identity.public_key
                or len(owners) != 1
                or owners[0][0] is not self.store.entry
                or (other := owners[0][1]) is None
                or other.data.get(CONF_HOST) != request.host
                or other.data.get(CONF_PANEL) != request.slug
                or _pin(other.data) != HostIdentity(request.public_key, request.fingerprint)
            ):
                raise _Refusal("capture_recovery_pending")
            seen.update(claims)


async def _guard(
    owner: _Owner, journal: ProvisioningJournal, data: Mapping[str, Any]
) -> tuple[tuple[RetainedRollback, ...], str]:
    await owner.manager._async_require_plugin_handback()
    storage = Path(owner.hass.config.path(".storage"))
    try:
        if journal._coordinator.record is not None or journal._coordinator.last_storage_error:
            raise ValueError
        disk = await owner.hass.async_add_executor_job(_disk_rows, storage)
        await journal._async_reload()
        if journal._coordinator.record is not None or await journal._async_retained_load() != disk:
            raise ValueError
        rows = tuple(disk.values())
    except Exception:
        raise _Refusal("capture_recovery_pending") from None
    try:
        bundled = await panel_ops.candidate_identities(str(_payload_dir()))
        audit = await owner.hass.async_add_executor_job(
            _intent,
            storage,
            owner.panel.management_id,
            owner.panel.panel,
            owner.manager._identity_components(),
            data.get("intent_sha256"),
            bundled,
        )
    except Exception:
        raise _Refusal("capture_intent_conflict") from None
    user = await owner.hass.auth.async_get_user(owner.user_id)
    if user is None or not user.is_active or not user.is_admin or user.system_generated:
        raise _Refusal("capture_owner_changed")
    owner.check_soaks(rows, data)
    owner.check()
    return rows, audit


async def _inspect(shell: PanelShell, mode: str, script: str, expected: str) -> None:
    result = await shell.run(script)
    if result.exit_status == 0 and not result.interrupted and not result.stderr:
        if result.stdout == expected + "\n":
            return
        reason = result.stdout.removesuffix("\n")
        if result.stdout == reason + "\n" and reason in capture_proof.REFUSALS:
            raise _Refusal(reason)
    raise _Refusal("capture_move_uncertain" if mode == "isolate" else "capture_proof_failed")


async def _locked(
    owner: _Owner, shell: PanelShell, data: Mapping[str, Any], journal: ProvisioningJournal
) -> tuple[tuple[RetainedRollback, ...], str]:
    async with journal._coordinator.lock:
        original = await _guard(owner, journal, data)
    if await async_verify_host_identity(owner.panel.host, owner.identity) != owner.identity:
        raise _Refusal("capture_owner_changed")
    owner.check()
    await shell.connect()
    evidence = {
        key: data[key]
        for key in (
            "capture_id",
            "deployment_id",
            "historical_deployment_id",
            "manifest_sha256",
            "archive_sha256",
            "historical_bridge_sha256",
            "current_bridge_sha256",
        )
    }
    evidence.update(panel=owner.panel.panel, audit=original[1])
    stages = {
        "preflight": [("preflight", "eligible")],
        "verify_only": [("verify_only", "verified")],
        "isolate": [
            ("preflight", "eligible"),
            ("isolate", "isolated"),
            ("verify_only", "verified"),
        ],
    }
    dispatched = False
    try:
        for mode, expected in stages[data["mode"]]:
            script = await capture_proof.command(mode, evidence)
            await asyncio.sleep(0)
            async with journal._coordinator.lock:
                if (
                    await _guard(owner, journal, data) != original
                    or shell.pinned_host_key() != owner.identity.public_key
                ):
                    raise _Refusal("capture_owner_changed")
                if mode == "isolate":
                    if (task := asyncio.current_task()) and task.cancelling():
                        raise asyncio.CancelledError
                    dispatched = True
                await _inspect(shell, mode, script, expected)
                if await _guard(owner, journal, data) != original:
                    raise _Refusal("capture_owner_changed")
        return original
    except asyncio.CancelledError:
        raise
    except Exception as error:
        if dispatched and not (
            mode == "isolate"
            and isinstance(error, _Refusal)
            and str(error) == "capture_move_refused"
        ):
            raise _Refusal("capture_move_uncertain") from None
        raise


async def _handle(call: ServiceCall) -> ServiceResponse:
    if not call.context.user_id or call.context.parent_id is not None:
        raise Unauthorized(context=call.context)
    data = call.data
    if (
        data["historical_bridge_sha256"] != capture_proof.HISTORICAL
        or data["current_bridge_sha256"] != capture_proof.CURRENT
        or len({data["capture_id"], data["deployment_id"], data["historical_deployment_id"]}) != 3
        or (data["mode"] == "isolate") != data.get("confirm_unused_backup", False)
    ):
        raise HomeAssistantError("capture_evidence_required")
    try:
        owner = _Owner.resolve(call.hass, call.context.user_id, data)
        journal = ProvisioningJournal(call.hass)
        manager = owner.manager
        lock = _shared_ssh_lock(call.hass)
        if manager._ssh_lock is not lock or lock.locked() or manager._repairing:
            raise _Refusal("capture_busy")
        manager._repairing = True
        try:
            async with asyncio.timeout(_TIMEOUT), lock:
                owner.check()
                shell = manager._shell()
                if not isinstance(shell, AsyncsshShell):
                    raise _Refusal("capture_owner_changed")
                try:
                    original = await _locked(owner, shell, data, journal)
                finally:
                    closed = await _settle(manager._async_close_shell_or_raise(shell))
                    if closed.cancellation is not None:
                        raise closed.cancellation
                if closed.error is not None:
                    raise _Refusal("capture_session_uncertain")
                try:
                    async with journal._coordinator.lock:
                        if await _guard(owner, journal, data) != original:
                            raise _Refusal("capture_owner_changed")
                except Exception:
                    if data["mode"] == "isolate":
                        raise _Refusal("capture_move_uncertain") from None
                    raise
        finally:
            manager._repairing = False
    except _Refusal as error:
        raise HomeAssistantError(str(error)) from None
    except Exception:
        reason = "capture_move_uncertain" if data["mode"] == "isolate" else "capture_check_failed"
        raise HomeAssistantError(reason) from None
    status = {"preflight": "eligible", "isolate": "isolated", "verify_only": "verified"}[
        data["mode"]
    ]
    return {"status": status, "capture_id": data["capture_id"]}


@callback
def async_register_capture_reconciliation(hass: HomeAssistant) -> None:
    async_register_admin_service(
        hass,
        DOMAIN,
        "reconcile_capture",
        _handle,
        schema=_SCHEMA,
        supports_response=SupportsResponse.ONLY,
    )
