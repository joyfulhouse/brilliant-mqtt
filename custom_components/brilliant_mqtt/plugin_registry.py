"""Reviewed integration bindings, sticky catalog trust and bounded transport."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Callable, Mapping
from functools import partial

import aiohttp
from homeassistant.core import HomeAssistant
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.aiohttp_client import async_get_clientsession

from . import plugin_bundled
from .const import DOMAIN
from .entry_data import PanelConfig
from .kiosk_adapter import KioskAdapter, reviewed_client
from .plugin_catalog import PluginCatalog
from .plugin_lifecycle import (
    PluginAdapter,
    PluginError,
    PluginJournal,
    PluginOperation,
    PluginState,
    RoomHandoff,
    _adapter_name,
    async_rollout,
    release_for,
)
from .plugin_manifest import (
    PluginManifest,
    PluginValidationError,
    digest,
    identifier,
    integer,
    object_fields,
    parse_document,
    sequence,
    strings,
    version,
)
from .plugin_staging import ReviewedFile
from .provisioning_journal import Store
from .shell import PanelShell

INVENTORIES: Mapping[str, tuple[ReviewedFile, ...]] = {}


def kiosk_clients(catalog: PluginCatalog | None, panel: PanelConfig) -> dict[str, str]:
    """List only fully pinned, ARMv7-qualified releases for this physical panel."""
    clients: dict[str, str] = {}
    if not catalog:
        return clients
    for release in catalog.manifests:
        pin = release.manifest_sha256
        if release.id != "ha_kiosk" or not reviewed_client(
            panel.panel, panel.identity_fingerprint, pin, release.firmware_profiles
        ):
            continue
        try:
            plugin_bundled.kiosk_inventory(release)
        except PluginValidationError:
            continue
        clients[pin] = f"{release.publisher} / {release.version} ({pin[:12]})"
    return clients


def _check(valid: bool) -> None:
    if not valid:
        raise PluginError("plugin_trust_rejected")


def _order(label: str) -> tuple[int, ...]:
    return tuple(map(int, version(label).split(".")))


async def accept_catalog(hass: HomeAssistant, catalog: PluginCatalog) -> None:
    """Under fleet admission, persist high-water marks independently of installs/purge."""
    _check(plugin_bundled.load_catalog() == catalog)
    source = plugin_bundled.BUNDLED_CATALOG
    document = parse_document(source)
    revision = integer(document["revision"], 1, 2**31 - 1)
    checksum = hashlib.sha256(source).hexdigest()
    _check(catalog.revision == revision)
    store = Store(hass, 1, f"{DOMAIN}.plugins.trust", atomic_writes=True, private=True)
    old = await store.async_load()
    names = ("revoked_manifest_sha256", "revoked_artifact_sha256", "revoked_publisher_keys")
    publishers: dict[str, object] = {}
    minima: dict[str, object] = {}
    revoked = {name: set(strings(document[name])) for name in names}
    if old is not None:
        _check(old.keys() == {"revision", "checksum", "publishers", "minima", *names})
        highest = integer(old["revision"], 1, revision)
        _check(highest < revision or digest(old["checksum"]) == checksum)
        publishers = object_fields(old["publishers"], None)
        minima = object_fields(old["minima"], set(publishers))
        for name in names:
            _check(set(strings(old[name])) <= revoked[name])
    entries = sequence(document["entries"])
    _check(len(entries) == len(catalog.manifests))
    for item, release in zip(entries, catalog.manifests, strict=True):
        record = object_fields(item, None)
        publisher_key = identifier(record["publisher_key_id"])
        binding = [release.publisher, publisher_key]
        minimum = version(record["minimum_safe_version"])
        _check(publishers.setdefault(release.id, binding) == binding)
        prior = version(minima.get(release.id, minimum))
        _check(_order(prior) <= _order(minimum) <= _order(release.version))
        minima[release.id] = minimum
        _check(record["id"] == release.id and record["publisher"] == release.publisher)
        _check(record["version"] == release.version)
        _check(record["manifest_sha256"] == release.manifest_sha256)
        _check(record["artifact_sha256"] == release.artifact.sha256)
        _check(record["artifact_size_bytes"] == release.artifact.size_bytes)
        _check(release.manifest_sha256 not in revoked["revoked_manifest_sha256"])
        _check(release.artifact.sha256 not in revoked["revoked_artifact_sha256"])
        _check(publisher_key not in revoked["revoked_publisher_keys"])
    updated = {
        "revision": revision,
        "checksum": checksum,
        "publishers": publishers,
        "minima": minima,
        **{name: sorted(values) for name, values in revoked.items()},
    }
    if updated != old:
        await store.async_save(updated)
        _check(await store.async_load() == updated)


async def record_bundled_trust(hass: HomeAssistant, admission: asyncio.Lock) -> bool:
    """Advance sticky trust on every setup, opted in or not; False refuses the catalog.

    Recording is local and contacts no panel. Skipping it while opted out would let a
    later integration rollback re-offer a release that an interim catalog revoked.
    """
    try:
        catalog = plugin_bundled.load_catalog()
        if catalog.manifests or catalog.revision > 1:
            async with admission:
                await accept_catalog(hass, catalog)
    except Exception:
        return False
    return True


async def fetch_artifact(hass: HomeAssistant, release: PluginManifest) -> bytes:
    """Read only the catalog URL and never follow redirects or expand HTTP codings."""
    artifact = release.artifact
    session = async_get_clientsession(hass)
    async with session.get(
        artifact.url,
        allow_redirects=False,
        auto_decompress=False,
        headers={"Accept-Encoding": "identity"},
        timeout=aiohttp.ClientTimeout(total=90),
    ) as response:
        _check(response.status == 200 and response.content_length in (None, artifact.size_bytes))
        _check(response.headers.get("Content-Encoding", "identity") == "identity")
        result = bytearray()
        async for chunk in response.content.iter_chunked(65536):
            _check(len(result) + len(chunk) <= artifact.size_bytes)
            result.extend(chunk)
        _check(len(result) == artifact.size_bytes)
        return bytes(result)


def adapter_for(name: str, plugin_id: str, shell: PanelShell) -> PluginAdapter:
    """Never use a manifest string as a module, class, shell command or path."""
    if (name, plugin_id) != ("ha_kiosk", "ha_kiosk"):
        raise PluginError("plugin_adapter_unavailable")
    return KioskAdapter(shell)


async def apply_plugin(
    hass: HomeAssistant,
    shell: PanelShell,
    fingerprint: str,
    operation: PluginOperation,
    catalog: PluginCatalog | None,
    authorized: Callable[[], bool],
    handoff: RoomHandoff | None = None,
) -> PluginState:
    before = operation.before
    release = release_for(catalog, operation.target)
    inventory: tuple[ReviewedFile, ...] = ()
    if operation.target:
        if not catalog or not release:
            raise PluginError("plugin_not_reviewed")
        if release.id == "ha_kiosk" and handoff is None:
            raise PluginError("room_unavailable")
        await accept_catalog(hass, catalog)
        inventory = (
            plugin_bundled.kiosk_inventory(release)
            if release.id == "ha_kiosk"
            else INVENTORIES[operation.target]
        )
    adapter = await hass.async_add_executor_job(
        adapter_for,
        _adapter_name(release) if release else before.adapter,
        release.id if release else before.plugin_id,
        shell,
    )
    async with asyncio.timeout(360):
        return await async_rollout(
            PluginJournal(hass, before.panel_id),
            adapter,
            operation,
            catalog,
            inventory,
            partial(fetch_artifact, hass),
            authorized,
            fingerprint=fingerprint,
            handoff=handoff,
        )


def recovery_issue(hass: HomeAssistant, panel: str, needed: bool) -> None:
    issue_id = f"plugin_recovery_{panel}"
    if not needed:
        ir.async_delete_issue(hass, DOMAIN, issue_id)
        return
    ir.async_create_issue(
        hass,
        DOMAIN,
        issue_id,
        is_fixable=False,
        is_persistent=True,
        severity=ir.IssueSeverity.ERROR,
        translation_key="plugin_recovery",
        translation_placeholders={"panel": panel},
    )


async def flag_unsettled_recovery(hass: HomeAssistant, panel: str) -> None:
    """After a failure, require review only for journaled or unreadable evidence.

    A refusal before intent (stale selection, offline panel) mutated nothing, and an
    issue on a clean journal could only be cleared by a later successful start.
    """
    try:
        state = await PluginJournal(hass, panel).load()
    except PluginError:
        state = None
    if state is None or state.pending or state.recovered:
        recovery_issue(hass, panel, True)


async def preserve_recovery_issue(hass: HomeAssistant, panel: str) -> None:
    """Entry removal cannot delete or orphan the independent rescue obligation."""
    try:
        if not (await PluginJournal(hass, panel).load()).blocks_core:
            return
    except PluginError:
        pass
    recovery_issue(hass, panel, True)
