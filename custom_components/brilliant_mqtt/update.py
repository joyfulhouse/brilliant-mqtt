"""Agent update entity — installed from the bridge meta topic, latest from the payload."""

from __future__ import annotations

import asyncio
import logging
import math
import re
from typing import Any

from homeassistant.components.update import UpdateEntity, UpdateEntityFeature
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback
from homeassistant.helpers.restore_state import RestoreEntity

from . import BrilliantMqttConfigEntry, manager
from .const import DOMAIN
from .entity import BrilliantPanelEntity
from .entry_data import FleetPanelStore, LegacyPanelStore
from .manager import PanelManager

# Admit all entity calls immediately so HA can display each waiting position.
PARALLEL_UPDATES = 0
_QUEUE = f"{DOMAIN}_update_queue"
_LOGGER = logging.getLogger(__name__)
_SAMPLE_SECONDS = 0.5
_ELAPSED_INTERVAL = 15
_STAGES = {
    "queued": "Waiting for panel access",
    "connect": "Connecting to the panel",
    "identity_probe": "Checking installed versions",
    "admission": "Checking update eligibility",
    "baseline": "Preparing rollback protection",
    "transfer": "Transferring the update",
    "activation": "Applying the update",
    "health": "Checking panel health",
    "complete": "Finishing the update",
    "noop": "Already up to date",
}
_ACTIONS = {
    "baseline_offline": "Check panel connectivity and MQTT. Retry once the panel is online.",
    "baseline_health_unconfirmed": (
        "Check panel health and wait for fresh matching version and deployment reports."
    ),
    "staging_archive_invalid": (
        "The staged bridge archive could not be verified or unpacked. "
        "Check panel storage and recovery status."
    ),
    "baseline_retained_finalize_first": "Review the retained rollback before another update.",
    "baseline_admission_occupied": "Preserve the existing backup and review rollback recovery.",
    "baseline_inventory_ambiguous": "Preserve all backups and review rollback recovery.",
    "provisioning_recovery_required": "Resolve pending recovery in Repairs before updating.",
    "panel_writer_unsettled": "Check for an unfinished panel operation before retrying.",
    "rollback_failed": "Check Repairs and recover the panel before updating again.",
    "health_failed": "Check panel health and the rollback outcome in Repairs.",
    "host_key_changed": "Verify the panel identity before reconnecting.",
    "authentication_failed": "Check the panel credentials before trying again.",
    "update_owner_changed": "Check the panel configuration and start a new update.",
    "unloading": "Wait for the integration to reload and check the installed version.",
    "service_crash_looping": "Check panel services and broker connectivity.",
    "snapshot_probe_failed": "Check connectivity and wait for panel services to settle.",
}
_ERRNO_NAME = re.compile(r"E[A-Z0-9_]{1,31}|unknown")
_CONNECTION_ERRORS = {
    "connect_failed",
    "host_unreachable",
    "network_unreachable",
    "connection_refused",
    "connection_reset",
    "connection_lost",
    "timeout",
    "deadline_exceeded",
    "dns_temporary_failure",
}


async def async_setup_entry(
    hass: HomeAssistant,
    entry: BrilliantMqttConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    # Late binding: resolve manager._payload_dir at call time so a test (or a future
    # caller) that patches it on the manager module is honored — a module-level
    # `from .manager import _payload_dir` would freeze the original in this namespace.
    def _read_latest() -> str | None:
        # agent_payload/ is built into release zips only (see release.yml) — a raw
        # git-clone install has no payload. Skip the update entity rather than crash
        # platform setup; every other platform still loads.
        try:
            return (manager._payload_dir() / "VERSION").read_text().strip()
        except OSError:
            return None

    latest = await hass.async_add_executor_job(_read_latest)
    if latest is None:
        return
    for panel_manager in entry.runtime_data.panels.values():
        entities = [AgentUpdate(panel_manager, latest)]
        if (subentry_id := panel_manager.store.subentry_id) is None:
            async_add_entities(entities)
        else:
            async_add_entities(entities, config_subentry_id=subentry_id)


class AgentUpdate(BrilliantPanelEntity, UpdateEntity, RestoreEntity):
    _attr_supported_features = UpdateEntityFeature.INSTALL | UpdateEntityFeature.PROGRESS
    _attr_translation_key = "bridge"
    _attr_title = "brilliant-mqtt agent"

    def __init__(self, manager: PanelManager, latest: str) -> None:
        super().__init__(manager)
        self._attr_unique_id = f"{manager.store.management_id}_agent_update"
        self._attr_latest_version = latest
        self._attr_extra_state_attributes = {}
        self._turn: asyncio.Event | None = None
        self._removed = False
        self._timer: asyncio.TimerHandle | None = None
        self._retry: tuple[str, int, float] | None = None
        self._retry_at = 0.0
        self._stage: str | None = None
        self._stage_started = 0.0

    @property
    def installed_version(self) -> str | None:
        meta = self._manager.meta
        return meta.get("agent_version") if meta else None

    @property
    def in_progress(self) -> bool:
        # HA clears _attr_in_progress even when a duplicate install raises.
        return self._turn is not None

    async def async_added_to_hass(self) -> None:
        """Say so if a restart or reload dropped an update; never continue it (#219)."""
        await super().async_added_to_hass()
        last = await self.async_get_last_state()
        if last is None:
            return
        outcome = last.attributes.get("update_outcome")
        if outcome not in {"waiting", "running", "dropped", "interrupted"}:
            return
        if outcome in {"waiting", "dropped"}:
            outcome = "dropped"
            message = (
                "This update was waiting when Home Assistant restarted or reloaded the "
                "integration. It did not start. Request it again if you still want it."
            )
        else:
            outcome = "interrupted"
            message = (
                "Home Assistant restarted or reloaded the integration during this update. "
                "Check the installed version and Repairs before you update again."
            )
        # The entity's first state is written right after this method.
        self._attr_release_summary = message
        self._attr_extra_state_attributes = {"update_outcome": outcome}

    async def async_will_remove_from_hass(self) -> None:
        self._removed = True
        if self._timer:
            self._timer.cancel()
        if self._turn:
            self._turn.set()  # Wake a queued request so it can retire without starting.
        await super().async_will_remove_from_hass()

    def _current(self) -> bool:
        panel = self._manager
        if self._removed or panel._shutting_down or panel.hass.is_stopping:
            return False
        store = panel.store
        if not isinstance(store, (FleetPanelStore, LegacyPanelStore)):
            return False
        entry = store.entry
        return (
            panel.hass.config_entries.async_get_entry(entry.entry_id) is entry
            and (
                not isinstance(store, FleetPanelStore)
                or entry.subentries.get(store.subentry_id) is store.subentry
            )
            and entry.state is ConfigEntryState.LOADED
            and entry.runtime_data.panels.get(store.panel_id) is panel
        )

    def _display(self, message: str, pct: int | None, **details: object) -> None:
        if self._removed or (
            self._attr_release_summary == message
            and self._attr_update_percentage == pct
            and self._attr_extra_state_attributes == details
        ):
            return
        self._attr_release_summary = message
        self._attr_update_percentage = pct
        self._attr_extra_state_attributes = details
        try:
            self.async_write_ha_state()
        except Exception:
            # A display failure must never interrupt an upload or queue handoff.
            _LOGGER.warning("Could not publish Bridge update progress")

    def _show_queue(self, position: int) -> None:
        self._display(
            f"Queued #{position}. Waiting for the current Bridge update to finish.",
            None,
            update_stage="queued",
            queue_position=position,
            update_outcome="waiting",
        )

    def _sample(self, pct: int, outcome: str = "running") -> None:
        status = self._manager.update_status
        stage = status.get("stage", "queued")
        if stage not in _STAGES:
            stage = "queued"
        label = _STAGES[stage]
        details: dict[str, object] = {"update_stage": stage, "update_outcome": outcome}
        if outcome != "running":
            if outcome == "failed":
                error = status.get("error", "")
                if error in _CONNECTION_ERRORS:
                    action = "Check panel connectivity and availability before retrying."
                else:
                    action = _ACTIONS.get(error, "Check Repairs and panel health before retrying.")
                details["failure_reason"] = (
                    error if error in _CONNECTION_ERRORS or error in _ACTIONS else "update_failed"
                )
                message = f"Update stopped. {label}. {action}"
                errno_name = status.get("errno_name")
                if isinstance(errno_name, str) and _ERRNO_NAME.fullmatch(errno_name):
                    # #219: the errno name only; the OS message can carry the address.
                    details["failure_errno"] = errno_name
                    message += f" Last error: {errno_name}."
            elif outcome == "cancelled":
                message = "Update cancelled. Check the installed version and Repairs."
            elif stage == "noop":
                message = "Already up to date."
            else:
                message = "Update finished. Check the installed version reported by the panel."
            self._display(message, None, **details)
            return

        now = self._manager.hass.loop.time()
        if self._stage != stage:
            self._stage = stage
            self._stage_started = now
        elapsed = int(now - self._stage_started)
        # Keep long, quiet stages visible without writing a new state on each tick.
        if elapsed >= _ELAPSED_INTERVAL:
            elapsed -= elapsed % _ELAPSED_INTERVAL
            details["stage_elapsed_seconds"] = elapsed
            label += f" ({elapsed} s elapsed)"
        attempt = status.get("attempt", 0)
        if type(attempt) is int and 1 <= attempt <= manager._CONNECT_RETRY_MAX_ATTEMPTS:
            details["attempt"] = attempt
            label += f" (attempt {attempt})"
        sent, total = status.get("bytes_sent"), status.get("bytes_total")
        if (
            stage == "transfer"
            and type(sent) is int
            and type(total) is int
            and 0 <= sent <= total
            and total > 0
        ):
            details.update(bytes_sent=sent, bytes_total=total)
            label += f". {sent:,} of {total:,} bytes confirmed"
        delay = status.get("retry_in_seconds")
        next_attempt = status.get("next_attempt")
        if type(next_attempt) is int and isinstance(delay, (float, int)) and math.isfinite(delay):
            key = (stage, next_attempt, delay)
            if self._retry != key:
                self._retry = key
                self._retry_at = self._manager.hass.loop.time() + delay
            wait = max(0, math.ceil(self._retry_at - self._manager.hass.loop.time()))
            details.update(next_attempt=next_attempt, retry_in_seconds=wait)
            timing = f"in about {wait} s" if wait else "pending"
            label += f". Attempt {next_attempt} {timing}"
        else:
            self._retry = None
        self._display(f"{pct}% - {label}", pct, **details)

    async def async_install(self, version: str | None, backup: bool, **kwargs: Any) -> None:
        panel = self._manager
        if self.in_progress or panel._repairing:
            raise HomeAssistantError(
                translation_domain=DOMAIN, translation_key="already_in_progress"
            )
        store = panel.store
        owner = store.data
        queue: list[AgentUpdate] = panel.hass.data.setdefault(_QUEUE, [])
        self._turn = asyncio.Event()
        self._retry = None
        self._stage = None
        queue.append(self)
        pct = 0
        started = False
        outcome = "failed"

        @callback
        def progress(value: int) -> None:
            nonlocal pct
            pct = value
            self._sample(pct)

        @callback
        def tick() -> None:
            if self.in_progress and not self._removed:
                self._sample(pct)
                self._timer = panel.hass.loop.call_later(_SAMPLE_SECONDS, tick)

        try:
            if len(queue) > 1:
                self._show_queue(len(queue) - 1)
                await self._turn.wait()
            if not self._current() or panel.store is not store or store.data is not owner:
                raise HomeAssistantError("Panel changed while waiting. Start a new update.")
            if panel._repairing:
                raise HomeAssistantError(
                    translation_domain=DOMAIN, translation_key="already_in_progress"
                )
            started = True
            self._timer = panel.hass.loop.call_later(_SAMPLE_SECONDS, tick)
            await panel.async_update_agent(
                progress=progress, requested_version=version or self._attr_latest_version
            )
            outcome = "finished"
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        finally:
            if self._timer:
                self._timer.cancel()
                self._timer = None
            self._turn = None
            queue.remove(self)
            if queue:
                assert queue[0]._turn is not None
                queue[0]._turn.set()
                for position, waiting in enumerate(queue[1:], 1):
                    waiting._show_queue(position)
            if started:
                self._sample(pct, outcome)
            else:
                message = (
                    "Queued update cancelled."
                    if outcome == "cancelled"
                    else "Update did not start. Check the panel and request it again."
                )
                self._display(message, None, update_stage="queued", update_outcome=outcome)
