"""Opt-in kiosk adapter for the pinned, independently supervised recovery helper."""

from __future__ import annotations

import asyncio
import json
import re
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from .plugin_manifest import (
    digest,
    identifier,
    integer,
    object_fields,
    parse_document,
    text,
    version,
)
from .shell import PanelShell

_ROOT = "/var/lib/brilliant-plugin-recovery"
_HELPER = f"{_ROOT}/system/kiosk"
_STOCK = {"disable", "remove", "purge", "recover"}
_ACTIVATE = {"install", "update", "enable", "rollback"}
_IDENTITY = {"panel_id", "boot_id", "firmware_profile"}
_STATE = _IDENTITY | {"generation", "owner", "manifest_sha256"}
_PROBE = _STATE | {"architecture", "python", "eligible"}
_RESULT = _STATE | {"transaction_id", "healthy", "recovered", "cleanup_complete"}
_REQUEST = _IDENTITY | {
    "plugin_id",
    "transaction_id",
    "generation",
    "action",
    "manifest_sha256",
    "artifact_sha256",
    "version",
    "previous_manifest_sha256",
}


@dataclass(frozen=True)
class Review:
    """One panel's rollout grant; retain the helper pin for stock-only recovery."""

    helper_sha256: str
    firmware_profile: str
    architecture: str
    manifests: frozenset[str] = frozenset()
    fingerprint: str = ""


_REVIEWS: dict[str, Review] = {}


def reviewed_client(panel: str, fingerprint: str, pin: str, profiles: tuple[str, ...]) -> bool:
    """Offline qualification only. The helper must independently prove live recovery."""
    review = _REVIEWS.get(panel)
    return (
        review is not None
        and bool(fingerprint)
        and review.fingerprint == fingerprint
        and review.architecture == "armv7l"
        and review.firmware_profile in profiles
        and pin in review.manifests
        and re.fullmatch(r"[0-9a-f]{64}", review.helper_sha256) is not None
    )


class KioskAdapterError(RuntimeError):
    """Safe refusal; never include shell output, staged paths or submitted values."""


def _require(condition: bool) -> None:
    if condition is not True:
        raise KioskAdapterError("kiosk_contract_mismatch")


def _uuid(value: object) -> str:
    raw = text(value)
    _require(str(UUID(raw)) == raw)
    return raw


def _state(data: dict[str, object], panel_id: str) -> int:
    _require(data["panel_id"] == panel_id)
    _uuid(data["boot_id"])
    identifier(data["firmware_profile"])
    # repair_required: an interrupted or unverified handback; never reported as stock.
    if data["owner"] in ("stock", "repair_required"):
        _require(data["manifest_sha256"] == "")
    else:
        _require(data["owner"] == "brilliant-mqtt")
        digest(data["manifest_sha256"])
    return integer(data["generation"], 0, 2**63 - 1)


class KioskAdapter:
    """The caller owns HA consent, catalog validation, admission and the outer journal."""

    def __init__(self, shell: PanelShell) -> None:
        self.shell = shell

    def _review(self, panel_id: str) -> Review:
        if (
            not self.shell.pinned_host_key()
            or not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", panel_id)
            or panel_id not in _REVIEWS
        ):
            raise KioskAdapterError("kiosk_unqualified")
        return _REVIEWS[panel_id]

    async def _call(self, review: Review, args: str) -> dict[str, object]:
        pin = digest(review.helper_sha256)
        command = (
            f"printf '%s\\n' '{pin}  {_HELPER}' | sha256sum -c - >/dev/null && {_HELPER} {args}"
        )
        reply = await self.shell.run(command)
        _require(not reply.interrupted and reply.exit_status == 0 and len(reply.stdout) <= 4096)
        return parse_document(reply.stdout.encode())

    async def probe(self, panel_id: str) -> dict[str, object]:
        review = self._review(panel_id)
        try:
            data = object_fields(await self._call(review, "probe"), _PROBE)
            _state(data, panel_id)
            _require(type(data["eligible"]) is bool)
            data["eligible"] = (
                bool(review.manifests)
                and data["eligible"] is True
                and text(data["architecture"]) == review.architecture
                and text(data["python"]) == "3.10"
                and data["firmware_profile"] == review.firmware_profile
            )
            return data
        except Exception:
            raise KioskAdapterError("kiosk_probe_unverified") from None

    async def apply(self, request: dict[str, object], tree: Path | None) -> dict[str, object]:
        try:
            async with asyncio.timeout(400):
                return await self._apply(object_fields(request, _REQUEST), tree)
        except Exception:
            raise KioskAdapterError("kiosk_result_unverified") from None

    async def _apply(self, request: dict[str, object], tree: Path | None) -> dict[str, object]:
        panel_id = text(request["panel_id"])
        review = self._review(panel_id)
        transaction = _uuid(request["transaction_id"])
        action = text(request["action"])
        _require(request["plugin_id"] == "ha_kiosk" and action in _STOCK | _ACTIVATE)
        prior = integer(request["generation"], 0, 2**63 - 2)
        probe = await self.probe(panel_id)
        _require(all(request[key] == probe[key] for key in _IDENTITY | {"generation"}))
        _require(request["previous_manifest_sha256"] == probe["manifest_sha256"])
        if action in _ACTIVATE:
            _require(tree is not None and probe["eligible"] is True)
            _require(digest(request["manifest_sha256"]) in review.manifests)
            digest(request["artifact_sha256"])
            version(request["version"])
        else:
            _require(
                tree is None
                and all(
                    request[key] == "" for key in ("manifest_sha256", "artifact_sha256", "version")
                )
            )
        prepared = await self._call(review, f"prepare {transaction}")
        _require(prepared == {"prepared": transaction})
        job = f"{_ROOT}/jobs/{transaction}"
        if tree is not None:
            await self.shell.put_dir(str(tree), f"{job}/tree")
        await self.shell.put_bytes(json.dumps(request).encode(), f"{job}/request", 0o600)
        submitted = await self._call(review, f"submit {transaction}")
        _require(submitted == {"submitted": transaction})
        while True:
            response = await self._call(review, f"result {transaction}")
            if response != {"pending": transaction}:
                break
            await asyncio.sleep(2)
        result = object_fields(response, _RESULT)
        _require(_state(result, panel_id) > prior and result["owner"] != "repair_required")
        _require(all(result[key] == request[key] for key in _IDENTITY | {"transaction_id"}))
        _require(type(result["cleanup_complete"]) is bool and result["healthy"] is True)
        _require(type(result["recovered"]) is bool)
        if result["recovered"]:
            _require(action in _ACTIVATE and result["owner"] == "stock")
        else:
            _require(result["manifest_sha256"] == request["manifest_sha256"])
        return result
