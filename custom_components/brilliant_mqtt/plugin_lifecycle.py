"""One explicit, panel-bound transaction at a time, under fleet SSH admission."""

from __future__ import annotations

import asyncio
import hashlib
import tempfile
from collections.abc import Awaitable, Callable
from contextlib import ExitStack
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Protocol
from uuid import UUID, uuid4

from homeassistant.core import HomeAssistant

from .const import DOMAIN
from .plugin_catalog import PluginCatalog
from .plugin_manifest import (
    PluginManifest,
    digest,
    identifier,
    integer,
    object_fields,
    parse_document,
    strings,
    text,
    version,
)
from .plugin_staging import ReviewedFile, stage_plugin
from .provisioning_journal import Store
from .room_relay import RoomBinding, RoomProviders, RoomRelay


class PluginError(RuntimeError):
    """Only fixed, non-sensitive codes may cross the flow boundary."""


class PluginAdapter(Protocol):
    """Pinned transport to an independent, locally recovering supervisor."""

    async def probe(self, panel_id: str) -> dict[str, object]: ...

    async def apply(self, request: dict[str, object], tree: Path | None) -> dict[str, object]: ...


@dataclass(frozen=True)
class PluginState:
    panel_id: str
    fingerprint: str = ""
    plugin_id: str = ""
    adapter: str = ""
    publisher: str = ""
    current: str = ""
    current_version: str = ""
    previous: str = ""
    previous_version: str = ""
    active: bool = False
    recovered: bool = False
    removed: bool = False
    cleanup_pending: bool = False
    revision: int = 0
    boot_id: str = ""
    firmware_profile: str = ""
    generation: int = 0
    transaction_id: str = ""
    pending: str = ""
    target: str = ""

    @property
    def blocks_core(self) -> bool:
        return bool(self.pending or (self.plugin_id and not self.removed))

    def bound_to(self, fingerprint: str) -> bool:
        """Plugin code stays pinned; verified removal lets an explicit rebind take over."""
        return not self.blocks_core or not self.fingerprint or self.fingerprint == fingerprint


def _require(condition: bool) -> None:
    if not condition:
        raise PluginError("plugin_evidence_mismatch")


class PluginJournal:
    """Survive config-entry removal; never silently reset unreadable recovery state."""

    def __init__(self, hass: HomeAssistant, panel_id: str) -> None:
        self.panel_id = panel_id
        key = hashlib.sha256(panel_id.encode()).hexdigest()
        self.store = Store(hass, 1, f"{DOMAIN}.plugins.{key}", atomic_writes=True, private=True)

    async def load(self) -> PluginState:
        try:
            raw = await self.store.async_load()
            empty = PluginState(self.panel_id)
            if raw is None:
                return empty
            expected = asdict(empty)
            _require(raw.keys() == expected.keys())
            _require(all(type(raw[key]) is type(value) for key, value in expected.items()))
            state = PluginState(**raw)
            _require(state.panel_id == self.panel_id)
            if state == empty:
                return state
            identifier(state.plugin_id)
            identifier(state.publisher)
            identifier(state.adapter)
            text(state.fingerprint)
            text(state.boot_id)
            text(state.firmware_profile)
            integer(state.generation, 0, 2**63 - 1)
            integer(state.revision, 1, 2**31 - 1)
            _require(str(UUID(state.transaction_id)) == state.transaction_id)
            _require(
                state.pending
                in (
                    "",
                    "install",
                    "update",
                    "enable",
                    "rollback",
                    "recover",
                    "disable",
                    "remove",
                    "purge",
                )
            )
            _require(not state.active or bool(state.current))
            _require(not state.removed or not (state.current or state.previous or state.active))
            _require(not state.removed or not state.cleanup_pending)
            if state.pending != "recover":
                _require(
                    bool(state.target)
                    == (state.pending in {"install", "enable", "update", "rollback"})
                )
            if state.target:
                digest(state.target)
            for pin, label in (
                (state.current, state.current_version),
                (state.previous, state.previous_version),
            ):
                _require(bool(pin) == bool(label))
                if pin:
                    digest(pin)
                    version(label)
            return state
        except Exception:
            raise PluginError("plugin_journal_unavailable") from None

    async def save(self, state: PluginState) -> None:
        await self.store.async_save(asdict(state))
        _require(await self.load() == state)


@dataclass(frozen=True)
class PluginOperation:
    before: PluginState
    action: str
    target: str = ""


def _adapter_name(release: PluginManifest) -> str:
    return identifier(object_fields(parse_document(release.raw)["runtime"], None)["adapter"])


def choices(catalog: PluginCatalog | None, state: PluginState) -> list[PluginOperation]:
    """Offer only exact reviewed pins. Revocation never takes away stock handback."""
    if state.pending:
        return [PluginOperation(state, "recover")]
    if state.cleanup_pending:
        return [PluginOperation(state, action) for action in ("remove", "purge")]
    result: list[PluginOperation] = []
    if state.blocks_core:
        if state.active:
            result.append(PluginOperation(state, "disable"))
        result.append(PluginOperation(state, "recover"))
        result.extend(PluginOperation(state, action) for action in ("remove", "purge"))
    elif state.removed:
        result.append(PluginOperation(state, "purge"))
    if not catalog or catalog.revision < state.revision:
        return result
    for release in catalog.manifests:
        pin = release.manifest_sha256
        if not state.blocks_core:
            result.append(PluginOperation(state, "install", pin))
            continue
        if (release.id, release.publisher, _adapter_name(release)) != (
            state.plugin_id,
            state.publisher,
            state.adapter,
        ):
            continue
        if pin == state.current and not state.active:
            result.append(PluginOperation(state, "enable", pin))
        elif state.active and pin == state.previous:
            result.append(PluginOperation(state, "rollback", pin))
        elif state.active and tuple(map(int, release.version.split("."))) > tuple(
            map(int, state.current_version.split("."))
        ):
            result.append(PluginOperation(state, "update", pin))
    return result


def release_for(catalog: PluginCatalog | None, pin: str) -> PluginManifest | None:
    if not pin or not catalog:
        return None
    return next((item for item in catalog.manifests if item.manifest_sha256 == pin), None)


def _preflight(
    operation: PluginOperation, release: PluginManifest | None, live: dict[str, object]
) -> None:
    before = operation.before
    _require(live["panel_id"] == before.panel_id)
    generation = integer(live["generation"], 0, 2**63 - 1)
    text(live["boot_id"])
    text(live["firmware_profile"])
    active = live["manifest_sha256"]
    if live["owner"] == "repair_required":
        _require(operation.action == "recover" and release is None and active == "")
        return
    _require(live["owner"] == ("brilliant-mqtt" if active else "stock"))
    _require(isinstance(active, str) and active in {"", before.current, before.target})
    if release:
        _require(live["eligible"] is True)
        compatibility = object_fields(parse_document(release.raw)["compatibility"], None)
        _require(live["architecture"] in strings(compatibility["architectures"]))
        _require(live["python"] == compatibility["python"])
        _require(live["firmware_profile"] in release.firmware_profiles)
        _require(active == (before.current if before.active else ""))
        if before.blocks_core:
            _require(generation == before.generation)
            _require(live["boot_id"] == before.boot_id)
            _require(live["firmware_profile"] == before.firmware_profile)


def _settle(
    intent: PluginState, release: PluginManifest | None, reply: dict[str, object]
) -> PluginState:
    for key in ("panel_id", "transaction_id", "boot_id", "firmware_profile"):
        _require(reply[key] == getattr(intent, key))
    generation = integer(reply["generation"], intent.generation + 1, 2**63 - 1)
    _require(reply["healthy"] is True and type(reply["recovered"]) is bool)
    recovered = reply["recovered"] is True
    active = bool(release and not recovered)
    _require(reply["owner"] == ("brilliant-mqtt" if active else "stock"))
    _require(reply["manifest_sha256"] == (intent.target if active else ""))
    result = replace(
        intent,
        pending="",
        target="",
        generation=generation,
        active=active,
        recovered=recovered or intent.pending == "recover",
    )
    if intent.pending in {"remove", "purge"}:
        _require(reply["cleanup_complete"] is True and not recovered)
        if intent.pending == "purge":
            return PluginState(intent.panel_id)
        return replace(
            result,
            removed=True,
            cleanup_pending=False,
            current="",
            current_version="",
            previous="",
            previous_version="",
        )
    if release and active and intent.target != intent.current:
        return replace(
            result,
            current=intent.target,
            current_version=release.version,
            previous=intent.current,
            previous_version=intent.current_version,
        )
    return result


class RoomHandoff:
    """Prepare the host before intent; the panel provider must await local ownership."""

    def __init__(
        self,
        path: str,
        providers: RoomProviders,
        authorized: Callable[[], bool],
        retire: Callable[[], None] | None = None,
    ) -> None:
        self.path = path
        self.providers = providers
        self.authorized = authorized
        self.retire = retire
        self.relay: RoomRelay | None = None

    async def prepare(self, intent: PluginState) -> None:
        binding = RoomBinding(
            intent.panel_id,
            intent.fingerprint,
            self.path,
            intent.target,
            intent.generation + 1,
            intent.transaction_id,
            intent.boot_id,
        )
        self.relay = RoomRelay(binding, self.authorized)
        await self.relay.prepare(self.providers[0])

    async def activate(
        self, adapter: PluginAdapter, request: dict[str, object], tree: Path | None
    ) -> dict[str, object]:
        relay = self.relay
        if relay is None or not relay.valid():
            raise PluginError("room_unavailable")
        if self.retire:
            self.retire()
        pairing = asyncio.create_task(relay.connect(self.providers[1]))
        try:
            reply = await adapter.apply(request, tree)
            if reply.get("recovered") is True:
                relay.close()
            else:
                _require(reply.get("generation") == relay.binding.generation)
                await pairing
                await relay.wait_ready()
            return reply
        finally:
            pairing.cancel()
            await asyncio.gather(pairing, return_exceptions=True)


async def async_rollout(
    journal: PluginJournal,
    adapter: PluginAdapter,
    operation: PluginOperation,
    catalog: PluginCatalog | None,
    inventory: tuple[ReviewedFile, ...],
    fetch: Callable[[PluginManifest], Awaitable[bytes]],
    authorized: Callable[[], bool],
    *,
    fingerprint: str,
    handoff: RoomHandoff | None = None,
) -> PluginState:
    """Caller owns admission through shell close. Never replay an uncertain mutation."""
    before = operation.before
    stack = ExitStack()
    try:
        _require(authorized() and before == await journal.load())
        text(fingerprint)
        _require(before.bound_to(fingerprint))
        _require(operation in choices(catalog, before))
        release = release_for(catalog, operation.target)
        _require((handoff is not None) == (release is not None and release.id == "ha_kiosk"))
        tree = None
        if release:
            bundle = await fetch(release)
            parent = await asyncio.to_thread(tempfile.gettempdir)
            staging = stage_plugin(release, release.raw, bundle, inventory, parent=Path(parent))
            tree = await asyncio.to_thread(stack.enter_context, staging)
        _require(authorized())
        live = await adapter.probe(before.panel_id)
        _preflight(operation, release, live)
        intent = replace(
            before,
            fingerprint=fingerprint,
            plugin_id=release.id if release else before.plugin_id,
            adapter=_adapter_name(release) if release else before.adapter,
            publisher=release.publisher if release else before.publisher,
            revision=catalog.revision if catalog and release else before.revision,
            removed=False,
            cleanup_pending=before.cleanup_pending or operation.action in {"remove", "purge"},
            transaction_id=str(uuid4()),
            pending=operation.action,
            target=before.target if operation.action == "recover" else operation.target,
            boot_id=text(live["boot_id"]),
            firmware_profile=text(live["firmware_profile"]),
            generation=integer(live["generation"], 0, 2**63 - 1),
        )
        request: dict[str, object] = {
            "panel_id": before.panel_id,
            "plugin_id": intent.plugin_id,
            "transaction_id": intent.transaction_id,
            "action": operation.action,
            "boot_id": intent.boot_id,
            "firmware_profile": intent.firmware_profile,
            "generation": intent.generation,
            "manifest_sha256": operation.target,
            "artifact_sha256": release.artifact.sha256 if release else "",
            "version": release.version if release else "",
            "previous_manifest_sha256": live["manifest_sha256"],
        }
        if handoff is not None:
            await handoff.prepare(intent)
        _require(authorized() and before == await journal.load())
        await journal.save(intent)
        _require(authorized())
        reply = (
            await handoff.activate(adapter, request, tree)
            if handoff is not None
            else await adapter.apply(request, tree)
        )
        settled = _settle(intent, release, reply)
        observed = await adapter.probe(before.panel_id)
        for key in ("panel_id", "boot_id", "firmware_profile", "owner", "manifest_sha256"):
            _require(observed[key] == reply[key])
        _require(integer(observed["generation"], 0, 2**63 - 1) == reply["generation"])
        if settled.active:
            _require(authorized() and observed["eligible"] is True)
            if handoff is not None:
                _require(handoff.relay is not None and handoff.relay.valid())
        _require(await journal.load() == intent)
        await journal.save(settled)
        return settled
    except asyncio.CancelledError:
        if handoff and handoff.relay:
            handoff.relay.close()
        raise
    except Exception:
        if handoff and handoff.relay:
            handoff.relay.close()
        raise PluginError("plugin_operation_unverified") from None
    finally:
        await asyncio.to_thread(stack.close)
