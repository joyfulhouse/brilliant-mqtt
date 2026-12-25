"""OTA state machine: grace → repair → recover/escalate, cooldown, firmware events."""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import timedelta
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock, patch

import asyncssh
import pytest
from homeassistant.components.mqtt.models import ReceiveMessage
from homeassistant.config_entries import ConfigSubentry
from homeassistant.core import Event, HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.event import async_call_later
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.common import (
    MockConfigEntry,
    async_capture_events,
    async_fire_mqtt_message,
    async_fire_time_changed,
)
from pytest_homeassistant_custom_component.typing import MqttMockHAClient

from custom_components.brilliant_mqtt import panel_ops
from custom_components.brilliant_mqtt.const import (
    COMPONENT_BRIDGE,
    COMPONENT_BUS_WATCHDOG,
    COMPONENT_HA_MIRROR,
    COMPONENT_HUE_CA,
    COMPONENT_VOICE,
    COMPONENT_WIFI_WATCHDOG,
    CONF_COMPONENTS,
    CONF_FEATURE_OVERRIDES,
    CONF_HA_CONTROL_ENABLED,
    CONF_HA_MIRROR_LABEL,
    CONF_HA_MIRROR_LEADER_PRIORITY,
    CONF_HA_MIRROR_TOKEN,
    CONF_HA_MIRROR_WS_URL,
    CONF_HOST,
    CONF_HOT_POLL_SECONDS,
    CONF_HUE_CA_CERT,
    CONF_MQTT_TLS_CA,
    CONF_MQTT_TLS_ENABLED,
    CONF_PANEL,
    CONF_RESYNC_SECONDS,
    CONF_VOICE_ENABLED,
    CONF_VOICE_HA_HOST,
    CONF_VOICE_WAKE_WORD,
    DATA_HA_MIRROR_RETIRE_VERIFIED,
    DATA_LAST_FIRMWARE,
    DATA_SSH_HOST_KEY,
    DOMAIN,
    EVENT_TYPE,
    OPT_AUTO_REPAIR,
    OPT_OFFLINE_GRACE_MINUTES,
    OPT_REPAIR_COOLDOWN_MINUTES,
    OPT_TRUST_HOST_KEY_CHANGES,
    PANEL_BUS_WATCHDOG_UNIT_FILE,
    PANEL_HA_MIRROR_ENV_FILE,
    PANEL_HA_MIRROR_UNIT_FILE,
    PANEL_HUE_CA_CERT_FILE,
    PANEL_WIFI_WATCHDOG_UNIT_FILE,
)
from custom_components.brilliant_mqtt.entry_data import (
    FleetConfig,
    FleetPanelStore,
    LegacyPanelStore,
)
from custom_components.brilliant_mqtt.fleet_manager import (
    FleetManager,
    legacy_fleet_config,
)
from custom_components.brilliant_mqtt.manager import (
    _UNREACHABLE_RECHECK_SECONDS,
    PanelManager,
)
from custom_components.brilliant_mqtt.shell import (
    AsyncsshShell,
    PanelIdentityError,
    RunResult,
    _LegacyAsyncsshShell,
)
from tests.cert_fixtures import ca_pem
from tests.conftest import REPIN_NEW_KEY, RepinShells
from tests.fakes import FakeShell
from tests.test_init import ENTRY_DATA


@pytest.fixture(autouse=True)
def _no_watchdog_relay_retry_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    """Relay tests must not wait the production 15 s retry delay."""
    from custom_components.brilliant_mqtt import manager as manager_module

    monkeypatch.setattr(manager_module, "_WATCHDOG_RELAY_RETRY_DELAY_S", 0)


_SECRET_FAILURE_CANARY = "MQTT_PASSWORD=manager-outward-secret"


async def _setup(hass: HomeAssistant) -> MockConfigEntry:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    return entry


def _legacy_manager(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    lock: asyncio.Lock | None = None,
) -> PanelManager:
    """Build the compatibility runtime through the same production adapters."""
    return PanelManager(
        hass,
        LegacyPanelStore(hass, entry),
        legacy_fleet_config(entry),
        lock or asyncio.Lock(),
    )


def _entry_manager(entry: MockConfigEntry) -> PanelManager:
    """Return one legacy panel below either old direct or new fleet runtime data."""
    runtime = entry.runtime_data
    if isinstance(runtime, FleetManager):
        return runtime.panels[entry.entry_id]
    assert isinstance(runtime, PanelManager)
    return runtime


def _fleet_panel_manager(
    hass: HomeAssistant,
    *,
    feature_overrides: dict[str, Any] | None = None,
    fleet_options: dict[str, Any] | None = None,
    fleet_overrides: dict[str, Any] | None = None,
    panel_overrides: dict[str, Any] | None = None,
) -> tuple[MockConfigEntry, PanelManager]:
    """Build one new-fleet panel without copying fleet globals into its subentry."""
    from tests.test_fleet_manager import _fleet_data, _panel

    source = _panel("office", "SHA256:office", subentry_id="panel-office")
    source = ConfigSubentry(
        data=MappingProxyType(
            {
                **source.data,
                CONF_COMPONENTS: {COMPONENT_BRIDGE: True},
                CONF_FEATURE_OVERRIDES: feature_overrides or {},
                **(panel_overrides or {}),
            }
        ),
        subentry_id=source.subentry_id,
        subentry_type=source.subentry_type,
        title=source.title,
        unique_id=source.unique_id,
    )
    fleet_data = _fleet_data()
    fleet_data.update(fleet_overrides or {})
    entry = MockConfigEntry(
        domain=DOMAIN,
        version=4,
        data=fleet_data,
        options=fleet_options or {},
        subentries_data=[source.as_dict()],
    )
    entry.add_to_hass(hass)
    store = FleetPanelStore(hass, entry, entry.subentries[source.subentry_id])
    return (
        entry,
        PanelManager(hass, store, FleetConfig.from_entry(entry), asyncio.Lock()),
    )


def _capture_events(hass: HomeAssistant) -> list[Event]:
    """Capture events inline with the harness's @callback to avoid executor races.

    The harness listener is decorated @callback, so HassJob types it Callback and
    async_fire_internal runs it inline; an undecorated target (a bare events.append)
    would type as Executor and be dispatched to a thread-pool worker, racing callers here that read
    `events` without awaiting async_block_till_done — a race lost most often under CPU load (#43).
    The cast is load-bearing, not a suppression: the harness ships no py.typed and this
    project's mypy config gives it ignore_missing_imports, so the call is Any and
    --strict's warn_return_any rejects returning it directly (see _timer_cancelled).
    """
    return cast(list[Event], async_capture_events(hass, EVENT_TYPE))


def _types(events: list[Event]) -> list[str]:
    return [e.data["type"] for e in events]


def _assert_payload_archive_uploaded(shell: FakeShell) -> None:
    assert any(
        path == "/var/brilliant-mqtt.staging.tar.gz" and mode == 0o600
        for path, _, mode in shell.uploads
    )


def _timer_cancelled(cancel: object) -> bool:
    """Whether the asyncio.TimerHandle behind an async_call_later() cancel is cancelled.

    async_call_later returns `loop.call_at(...).cancel` — a bound method whose
    __self__ is the TimerHandle. We reach it through an Any cast so the manager's
    _recovery_cancel can keep its narrow CALLBACK_TYPE annotation (it really is a bound
    method at runtime) without a type: ignore.
    """
    handle: asyncio.TimerHandle = cast(Any, cancel).__self__
    return handle.cancelled()


def _availability_message(payload: str | bytes) -> ReceiveMessage:
    return ReceiveMessage(
        topic="brilliant/office/availability",
        payload=payload,
        qos=0,
        retain=False,
        subscribed_topic="brilliant/office/availability",
        timestamp=dt_util.utcnow().timestamp(),
    )


async def test_bytes_online_clears_problem_and_cancels_offline_grace(
    hass: HomeAssistant,
) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)

    await manager._on_availability(_availability_message("offline"))
    pending_grace = manager._grace_cancel
    assert pending_grace is not None
    manager._recovery_cancel = async_call_later(hass, 60, manager._recovery_timeout)
    pending_recovery = manager._recovery_cancel
    manager.problem = True
    manager.problem_reason = "bridge recovery timed out"

    await manager._on_availability(_availability_message(b"online"))
    availability = manager.availability
    problem = manager.problem
    grace_cancel = manager._grace_cancel
    recovery_cancel = manager._recovery_cancel
    pending_grace_cancelled = _timer_cancelled(pending_grace)
    pending_recovery_cancelled = _timer_cancelled(pending_recovery)
    await manager.async_shutdown()

    assert availability == "online"
    assert problem is False
    assert grace_cancel is None
    assert recovery_cancel is None
    assert pending_grace_cancelled is True
    assert pending_recovery_cancelled is True
    assert _types(events) == ["repair_succeeded"]


async def test_invalid_bytes_mark_availability_unknown_and_preserve_grace(
    hass: HomeAssistant,
    caplog: pytest.LogCaptureFixture,
) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    await manager._on_availability(_availability_message("offline"))
    pending_grace = manager._grace_cancel
    assert pending_grace is not None
    caplog.set_level(logging.WARNING, logger="custom_components.brilliant_mqtt.manager")

    try:
        with patch.object(manager, "_notify") as notify:
            await manager._on_availability(_availability_message(b"\xff"))
            availability = manager.availability
            grace_cancel = manager._grace_cancel
            pending_grace_cancelled = _timer_cancelled(pending_grace)
            notify_count = notify.call_count
    finally:
        await manager.async_shutdown()

    assert availability is None
    assert grace_cancel is pending_grace
    assert pending_grace_cancelled is False
    assert notify_count == 1
    assert "discarded invalid bridge availability payload" in caplog.text


async def test_invalid_bytes_preserve_offline_grace_escalation(hass: HomeAssistant) -> None:
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data=ENTRY_DATA,
        options={
            OPT_AUTO_REPAIR: False,
            OPT_OFFLINE_GRACE_MINUTES: 1,
        },
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)

    await manager._on_availability(_availability_message("offline"))
    assert manager._grace_cancel is not None
    await manager._on_availability(_availability_message(b"\xff"))
    assert manager.availability is None

    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=2))
    await hass.async_block_till_done()

    assert manager._grace_cancel is None
    assert manager.problem is True
    assert manager.problem_reason == "bridge offline past grace period (auto-repair is off)"
    assert _types(events) == ["needs_attention"]


async def test_on_meta_accepts_bytes_json_payload(hass: HomeAssistant) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    message = ReceiveMessage(
        topic="brilliant/office/bridge",
        payload=b'{"agent_version":"0.9.0"}',
        qos=0,
        retain=False,
        subscribed_topic="brilliant/office/bridge",
        timestamp=dt_util.utcnow().timestamp(),
    )

    await manager._on_meta(message)

    assert manager.meta == {"agent_version": "0.9.0"}


async def test_invalid_bytes_after_update_cannot_preserve_stale_online(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "online"
    shell = FakeShell()

    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        await manager.async_update_agent()
        assert manager._recovery_cancel is not None

        await manager._on_availability(_availability_message(b"\xff\xfe"))
        availability = manager.availability

        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))
        await hass.async_block_till_done()

    assert availability is None
    assert manager._recovery_cancel is None
    assert manager.problem is True


_NEUTRAL_RECOVERY_REASON = "bridge did not come back within 60 s after the update"
_EXTENDED_RECOVERY_REASON = "bridge did not come back within 150 s after the update"


async def _update_and_arm_recovery(manager: PanelManager, shell: FakeShell) -> None:
    """Run update.install so the production arm site starts the recovery timer."""
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        await manager.async_update_agent()
    assert manager._recovery_cancel is not None


async def _repair_and_arm_recovery(manager: PanelManager, shell: FakeShell) -> None:
    """Run a successful repair so the production arm site starts the recovery timer."""
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        await manager.async_repair(trigger="button")
    assert manager._recovery_cancel is not None


async def test_recovery_timeout_without_activity_escalates_neutral_reason(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """(a) #77: still offline at 60 s with a silent broker → escalate, no API-drift claim."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    await _update_and_arm_recovery(manager, shell)

    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))
        await hass.async_block_till_done()
    recovery_cancel = manager._recovery_cancel
    await manager.async_shutdown()

    assert recovery_cancel is None
    assert manager.problem is True
    assert manager.problem_reason == _NEUTRAL_RECOVERY_REASON
    assert "API drift" not in manager.problem_reason
    assert _types(events)[-2:] == ["repair_failed", "needs_attention"]


async def test_recovery_extends_once_on_activity_then_online_succeeds(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """(b) #77: an offline LWT inside the window buys one extension; online at 90 s wins."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    await _update_and_arm_recovery(manager, shell)

    await manager._on_availability(_availability_message("offline"))
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))
        await hass.async_block_till_done()
    extended = manager._recovery_cancel
    problem_after_first_window = manager.problem

    await manager._on_availability(_availability_message("online"))
    await manager.async_shutdown()

    assert extended is not None
    assert problem_after_first_window is False
    assert manager._recovery_cancel is None
    assert _timer_cancelled(extended) is True
    assert "needs_attention" not in _types(events)
    assert _types(events)[-1] == "repair_succeeded"


async def test_recovery_extension_is_bounded_then_escalates_with_full_window(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """(c) #77: a meta publish extends once; further activity cannot extend again."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    await _update_and_arm_recovery(manager, shell)

    await manager._on_meta(
        ReceiveMessage(
            topic="brilliant/office/bridge",
            payload='{"agent_version":"0.9.1"}',
            qos=0,
            retain=False,
            subscribed_topic="brilliant/office/bridge",
            timestamp=dt_util.utcnow().timestamp(),
        )
    )
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))
        await hass.async_block_till_done()
        extended = manager._recovery_cancel
        # Activity during the extension must not buy a second one.
        await manager._on_availability(_availability_message("offline"))
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61 + 91))
        await hass.async_block_till_done()
    recovery_cancel = manager._recovery_cancel
    await manager.async_shutdown()

    assert extended is not None
    assert recovery_cancel is None
    assert manager.problem is True
    assert manager.problem_reason == _EXTENDED_RECOVERY_REASON
    assert _types(events).count("needs_attention") == 1
    assert _types(events)[-2:] == ["repair_failed", "needs_attention"]


async def test_repair_recovery_timeout_escalates_repair_accurate_reason(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#77 honesty: a repair with NO preceding update must escalate 'after the repair'.

    The recovery timer is shared with the update path, whose neutral reason says
    'after the update'. A repair-armed timeout must not claim a phantom update.
    """
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    await _repair_and_arm_recovery(manager, shell)

    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))
        await hass.async_block_till_done()
    await manager.async_shutdown()

    assert manager.problem is True
    assert manager.problem_reason == "bridge did not come back within 60 s after the repair"
    assert "after the update" not in manager.problem_reason
    assert _types(events)[-2:] == ["repair_failed", "needs_attention"]


async def test_recovery_timeout_defers_to_window_rearmed_during_journal_await(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#77 race: a fresh window armed during the SSH/journal await must not be escalated over.

    The repair's 60 s timeout fires and enters the SSH/journal block. While it awaits,
    an update lands and calls _arm_recovery('update'), opening a NEW window. The stale
    repair timeout must (a) not escalate — a fresh window is now live — and (b) not build
    its reason from the new arm's origin/window (which would falsely say 'after the update'
    for the repair's expiry). We assert no escalation fired and the fresh window's
    origin/window are uncorrupted.
    """
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    # A repair's window is expiring (origin=repair); drive _recovery_timeout directly so
    # the only real timer in flight is the fresh one _arm_recovery opens mid-await.
    manager._recovery_origin = "repair"

    def _rearm_update_window(*_args: object, **_kwargs: object) -> str:
        # An update lands mid-await and opens a fresh recovery window (origin=update).
        manager._arm_recovery("update")
        return "Traceback (most recent call last):\n  ...\nTimeoutError: bus stream\n"

    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(panel_ops, "collect_journal", side_effect=_rearm_update_window),
    ):
        await manager._recovery_timeout(dt_util.utcnow())

    fresh_window = manager._recovery_cancel
    await manager.async_shutdown()

    # The stale repair timeout deferred to the fresh update window — no escalation.
    assert manager.problem is False
    assert manager.problem_reason is None
    assert "needs_attention" not in _types(events)
    assert "repair_failed" not in _types(events)
    # The re-armed window's own state is intact (not consumed by the stale timeout).
    assert fresh_window is not None
    # cast defeats mypy's literal-narrowing from the direct assignment above; the value
    # is genuinely re-set by _arm_recovery('update') inside the patched journal await.
    assert cast(str, manager._recovery_origin) == "update"
    assert manager._recovery_window == 60.0


async def test_recovery_timeout_defers_when_fresh_timer_fired_during_await(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#77 race (codex): a fresh timer that FIRES mid-await must not double-escalate.

    The `_recovery_cancel is not None` deferral is insufficient: a FRESH
    `_recovery_timeout` nulls `_recovery_cancel` at its own entry (manager.py:1664)
    BEFORE it takes the ssh lock. So the sequence is:
      (1) the stale timeout fires and enters the SSH/journal await;
      (2) an update/repair arms a fresh window (`_arm_recovery` sets `_recovery_cancel`);
      (3) the fresh 60 s timer fires DURING the stale await -> its `_recovery_timeout`
          clears `_recovery_cancel = None` at entry;
      (4) the stale timeout finishes, sees `_recovery_cancel is None`, and escalates —
          then the fresh window ALSO escalates on its own expiry -> TWO escalations.
    A monotonic generation counter (not the nullable handle) must gate the defer, so
    the stale window steps aside and EXACTLY ONE escalation (the fresh window's) fires.
    """
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    # A repair's window is expiring (origin=repair); drive _recovery_timeout directly.
    manager._recovery_origin = "repair"

    def _fresh_window_arms_and_its_timer_fires(*_args: object, **_kwargs: object) -> str:
        # (2) a fresh window arms during the stale await, then (3) its own timer fires:
        # the fresh _recovery_timeout nulls _recovery_cancel at entry BEFORE taking the
        # ssh lock. The stale timeout still holds the lock, so we cannot reentrantly run
        # the fresh body here; we replicate the exact state its entry leaves behind — a
        # fresh generation armed AND _recovery_cancel nulled — which is all the stale
        # guard observes. The fresh window's real timer (armed below) still fires later.
        manager._arm_recovery("update")
        manager._recovery_cancel = None
        return "boot: system starting normally\n"

    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(
            panel_ops, "collect_journal", side_effect=_fresh_window_arms_and_its_timer_fires
        ),
    ):
        await manager._recovery_timeout(dt_util.utcnow())  # the STALE timeout

    # (4) the stale timeout must DEFER to the fresh generation, not escalate on the
    # nulled handle. Under the old `is not None` guard it escalated here (RED).
    assert "repair_failed" not in _types(events)
    assert "needs_attention" not in _types(events)
    assert manager.problem is False
    assert manager.problem_reason is None

    # The fresh window remains live and escalates EXACTLY once on its own expiry.
    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(panel_ops, "collect_journal", return_value="boot: system starting normally\n"),
    ):
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))
        await hass.async_block_till_done()
    await manager.async_shutdown()

    assert _types(events).count("repair_failed") == 1
    assert _types(events).count("needs_attention") == 1
    assert manager.problem is True
    assert manager.problem_reason == "bridge did not come back within 60 s after the update"


async def test_recovery_timeout_drift_suffix_names_repair_origin_not_firmware(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#77 honesty: a repair-origin drift escalation must NOT claim a firmware update.

    The bus-lib drift suffix previously hardcoded 'after the firmware update' regardless
    of origin, so a repair that hits the drift signature would falsely blame firmware —
    the same dishonesty #77 removes. The suffix must be origin-aware.
    """
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    shell = FakeShell()
    manager._recovery_origin = "repair"
    drift = (
        "Traceback (most recent call last):\n  ...\n"
        "ModuleNotFoundError: No module named 'lib.message_bus_api'\n"
    )

    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(panel_ops, "collect_journal", return_value=drift),
    ):
        await manager._recovery_timeout(dt_util.utcnow())

    assert manager.problem is True
    assert manager.problem_reason is not None
    assert manager.problem_reason.startswith(
        "bridge did not come back within 60 s after the repair"
    )
    assert "API drift" in manager.problem_reason
    assert "firmware update" not in manager.problem_reason


@pytest.mark.parametrize(
    "journal",
    [
        "ImportError: cannot import name 'RPCObserver' "
        "from 'lib.message_bus_api.observer_interface'",
        "ModuleNotFoundError: No module named 'lib.message_bus_api'",
        "AttributeError: 'RPCObserver' object has no attribute 'get_all_peripherals'",
    ],
)
async def test_recovery_timeout_names_api_drift_only_with_journal_signature(
    hass: HomeAssistant,
    journal: str,
) -> None:
    """(d) #77: API drift is claimed only when the journal shows the bus-lib failure."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    shell = FakeShell()

    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(
            panel_ops,
            "collect_journal",
            return_value=f"Traceback (most recent call last):\n  ...\n{journal}\n",
        ),
    ):
        await manager._recovery_timeout(dt_util.utcnow())

    assert manager.problem is True
    assert manager.problem_reason is not None
    assert manager.problem_reason.startswith(_NEUTRAL_RECOVERY_REASON)
    assert "API drift" in manager.problem_reason
    assert journal not in manager.problem_reason


@pytest.mark.parametrize(
    "journal",
    [
        # An import failure, but from an unrelated library — not the bus lib.
        "ImportError: cannot import name 'foo' from 'unrelated_lib'",
        # A generic timeout traceback with none of the bus-lib signature tokens.
        "TimeoutError: bus notification stream read timed out",
        # ModuleNotFoundError for something other than message_bus_api.
        "ModuleNotFoundError: No module named 'json'",
    ],
)
async def test_recovery_timeout_omits_api_drift_for_non_signature_journal(
    hass: HomeAssistant,
    journal: str,
) -> None:
    """(d) negative: a non-bus-lib traceback must NOT claim API drift.

    Guards the drift signature against a regex-broadening mutant (e.g. dropping the
    `(?:message_bus_api|RPCObserver)` group): such a mutant would match these generic
    tracebacks and wrongly append the drift suffix, so this test kills it.
    """
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    shell = FakeShell()

    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(
            panel_ops,
            "collect_journal",
            return_value=f"Traceback (most recent call last):\n  ...\n{journal}\n",
        ),
    ):
        await manager._recovery_timeout(dt_util.utcnow())

    assert manager.problem is True
    assert manager.problem_reason is not None
    assert manager.problem_reason.startswith(_NEUTRAL_RECOVERY_REASON)
    assert "API drift" not in manager.problem_reason


@pytest.mark.parametrize(
    ("availability", "problem", "reason", "notifications"),
    (
        ("online", False, None, 0),
        ("offline", False, None, 1),
        ("offline", True, "panel repair failed", 1),
    ),
    ids=("online-noop", "offline-to-online", "problem-cleared-with-online"),
)
async def test_availability_update_notifies_once_per_effective_state_change(
    hass: HomeAssistant,
    availability: str,
    problem: bool,
    reason: str | None,
    notifications: int,
) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = availability
    manager.problem = problem
    manager.problem_reason = reason

    with patch.object(manager, "_notify") as notify:
        await manager._on_availability(_availability_message("online"))

    assert notify.call_count == notifications
    assert manager.availability == "online"
    assert manager.problem is False
    assert manager.problem_reason is None


async def test_shutdown_drains_every_subscription_when_one_callback_raises(
    hass: HomeAssistant,
) -> None:
    """One broken MQTT unsubscribe cannot retain the manager's later owners."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    manager = _legacy_manager(hass, entry)
    first = Mock(side_effect=RuntimeError("unsubscribe failed"))
    second = Mock()
    manager._unsubs.extend((first, second))

    with pytest.raises(RuntimeError, match="unsubscribe failed"):
        await manager.async_shutdown()

    first.assert_called_once_with()
    second.assert_called_once_with()
    assert manager._unsubs == []


@pytest.mark.parametrize(("enabled", "line"), [(False, "0"), (True, "1")])
async def test_manager_renders_scene_bridge_toggle_from_entry_data(
    hass: HomeAssistant, payload_dir: Path, enabled: bool, line: str
) -> None:
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={**ENTRY_DATA, CONF_HA_CONTROL_ENABLED: enabled},
        version=3,
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    env = manager._broker_release_settings().environment
    assert f"SCENE_BRIDGE_ENABLED={line}" in env.splitlines()


def test_manager_renders_durable_panel_agent_cadences(hass: HomeAssistant) -> None:
    _entry, manager = _fleet_panel_manager(
        hass,
        panel_overrides={
            CONF_HOT_POLL_SECONDS: 5,
            CONF_RESYNC_SECONDS: 900,
        },
    )

    env = manager._broker_release_settings().environment
    assert "HOT_POLL_SECONDS=5" in env.splitlines()
    assert "RESYNC_SECONDS=900" in env.splitlines()


async def test_retained_ledger_availability_notifies_only_on_real_change(
    hass: HomeAssistant,
) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    degraded = ReceiveMessage(
        topic="brilliant/office/bridge",
        payload='{"agent_version":"0.7.0","degraded":"retained_ledger"}',
        qos=1,
        retain=True,
        subscribed_topic="brilliant/office/bridge",
        timestamp=dt_util.utcnow().timestamp(),
    )
    online = ReceiveMessage(
        topic="brilliant/office/availability",
        payload="online",
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/availability",
        timestamp=dt_util.utcnow().timestamp(),
    )
    offline = ReceiveMessage(
        topic="brilliant/office/availability",
        payload="offline",
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/availability",
        timestamp=dt_util.utcnow().timestamp(),
    )

    await manager._on_meta(degraded)
    manager.availability = "online"
    with patch.object(manager, "_notify") as notify:
        await manager._on_availability(online)
        await manager._on_availability(online)
        notify.assert_not_called()

        await manager._on_availability(offline)
        notify.assert_called_once_with()


def test_manager_uses_strict_fleet_shell_and_private_legacy_adapter(
    hass: HomeAssistant,
) -> None:
    """Fleet pins are validated at construction; only compatibility may use TOFU."""
    _entry, fleet_manager = _fleet_panel_manager(hass)
    legacy_entry = MockConfigEntry(domain=DOMAIN, unique_id="legacy", data=ENTRY_DATA)
    legacy_manager = _legacy_manager(hass, legacy_entry)

    assert isinstance(fleet_manager._shell(), AsyncsshShell)
    assert isinstance(legacy_manager._shell(), _LegacyAsyncsshShell)
    with pytest.raises(RuntimeError, match="fleet_unpinned_shell_forbidden"):
        fleet_manager._shell_unpinned()

    _entry, malformed = _fleet_panel_manager(
        hass,
        panel_overrides={DATA_SSH_HOST_KEY: "ssh-ed25519 not-canonical"},
    )
    connect = AsyncMock()
    with (
        patch(
            "custom_components.brilliant_mqtt.shell.asyncssh.connect",
            connect,
        ),
        pytest.raises(PanelIdentityError),
    ):
        malformed._shell()
    connect.assert_not_awaited()


@pytest.mark.parametrize("operation", ["repair", "component"])
async def test_fleet_custom_ca_is_staged_and_exact_returned_path_is_rendered(
    hass: HomeAssistant,
    payload_dir: Path,
    operation: str,
) -> None:
    """Fleet repair/install never exports broker secrets or guesses the CA path."""
    broker_ca = ca_pem("fleet-broker-ca")
    entry, manager = _fleet_panel_manager(
        hass,
        fleet_overrides={
            CONF_MQTT_TLS_ENABLED: True,
            CONF_MQTT_TLS_CA: broker_ca,
        },
    )
    shell = FakeShell()
    staged_path = "/var/brilliant-mqtt/tls/mqtt-ca-0123456789abcdef.pem"
    stage = AsyncMock(return_value=staged_path)
    render = Mock(wraps=manager._broker_release_settings)

    with (
        patch("custom_components.brilliant_mqtt.manager.AsyncsshShell", return_value=shell),
        patch.object(manager, "_broker_release_settings", render),
        patch(
            "custom_components.brilliant_mqtt.manager.panel_ops.stage_mqtt_ca",
            stage,
        ),
        patch(
            "custom_components.brilliant_mqtt.manager.panel_ops.inspect_panel",
            new=AsyncMock(return_value=SimpleNamespace(payload_present=True, active=False)),
        ),
        patch.object(
            manager,
            "_async_retire_legacy_ha_mirror_on_shell",
            new=AsyncMock(return_value=None),
        ),
    ):
        if operation == "repair":
            await manager.async_repair(trigger="test")
        else:
            await manager.async_install_component(COMPONENT_BRIDGE)

    stage.assert_awaited_once_with(shell, broker_ca.encode())
    assert render.call_count == 1
    environments = [
        content.decode()
        for path, content, _mode in shell.uploads
        if path.endswith("brilliant-mqtt.env")
    ]
    assert environments
    assert all(staged_path in environment for environment in environments)
    assert all("mqtt-ca-0000000000000000.pem" not in environment for environment in environments)
    assert CONF_MQTT_TLS_CA not in entry.subentries["panel-office"].data
    assert "mqtt_password" not in entry.subentries["panel-office"].data
    await manager.async_shutdown()


async def test_recovered_auto_repair_stages_no_ca_before_the_skip(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 finding 1: the pre-mutation recheck must precede _async_stage_broker_ca (which
    stages the CA file on the panel — a remote write). A panel that recovers during connect
    must have NO CA staged and NO unit enabled: the skip lands before the first remote write."""
    broker_ca = ca_pem("fleet-broker-ca")
    _entry, manager = _fleet_panel_manager(
        hass,
        fleet_overrides={CONF_MQTT_TLS_ENABLED: True, CONF_MQTT_TLS_CA: broker_ca},
    )
    manager.availability = "offline"
    installed = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    gate = asyncio.Event()
    shell = FakeShell(responses={panel_ops.INSPECT_COMMAND: installed}, connect_gate=gate)
    stage = AsyncMock(return_value="/var/brilliant-mqtt/tls/mqtt-ca-0123456789abcdef.pem")

    with (
        patch("custom_components.brilliant_mqtt.manager.AsyncsshShell", return_value=shell),
        patch("custom_components.brilliant_mqtt.manager.panel_ops.stage_mqtt_ca", stage),
    ):
        repair = asyncio.create_task(manager.async_repair(trigger="auto"))
        await (
            shell.connect_entered.wait()
        )  # inside connect(), still offline at the pre-connect recheck
        manager.availability = "online"  # recovers DURING the connect await
        gate.set()
        await repair
        await hass.async_block_till_done()

    stage.assert_not_awaited()  # CA never staged: skip precedes the first remote write
    assert "systemctl enable --now brilliant-mqtt" not in shell.commands
    await manager.async_shutdown()


async def test_fleet_overrides_cannot_shadow_panel_identity_and_wake_word_stays_owned(
    hass: HomeAssistant,
) -> None:
    """Only allowlisted overrides reach component installers or panel storage."""
    entry, manager = _fleet_panel_manager(
        hass,
        feature_overrides={
            CONF_PANEL: "attacker-controlled-shadow",
            CONF_COMPONENTS: {COMPONENT_VOICE: True},
            CONF_VOICE_HA_HOST: "ha.example.com",
            CONF_VOICE_WAKE_WORD: "hey_jarvis",
        },
    )

    install_data = manager._component_install_data(COMPONENT_VOICE)
    assert install_data == {
        CONF_PANEL: "office",
        CONF_VOICE_HA_HOST: "ha.example.com",
        CONF_VOICE_WAKE_WORD: "hey_jarvis",
    }
    assert manager.store.data[CONF_PANEL] == "office"
    assert manager.store.data[CONF_COMPONENTS] == {COMPONENT_BRIDGE: True}

    await manager.async_set_voice_wake_word("okay_nabu")
    stored = entry.subentries["panel-office"].data
    assert CONF_VOICE_WAKE_WORD not in stored
    assert stored[CONF_FEATURE_OVERRIDES][CONF_VOICE_WAKE_WORD] == "okay_nabu"
    assert stored[CONF_FEATURE_OVERRIDES][CONF_PANEL] == "attacker-controlled-shadow"


async def test_fleet_firmware_health_remains_runtime_only(hass: HomeAssistant) -> None:
    """A fleet metadata update never writes legacy runtime keys into panel data."""
    entry, manager = _fleet_panel_manager(hass)

    await manager._on_meta(
        cast(
            Any,
            SimpleNamespace(payload='{"agent_version": "0.2.0", "panel_firmware": "v26.07.28.1"}'),
        )
    )

    assert manager._last_firmware == "v26.07.28.1"
    assert DATA_LAST_FIRMWARE not in entry.subentries["panel-office"].data


def test_fleet_resilience_options_resolve_panel_then_parent(
    hass: HomeAssistant,
) -> None:
    """Each explicit panel value wins; otherwise the exact fleet default is used."""
    parent = {
        OPT_AUTO_REPAIR: False,
        OPT_OFFLINE_GRACE_MINUTES: 17,
        OPT_REPAIR_COOLDOWN_MINUTES: 93,
    }
    _entry, inherited = _fleet_panel_manager(hass, fleet_options=parent)
    _entry, overridden = _fleet_panel_manager(
        hass,
        fleet_options=parent,
        feature_overrides={
            OPT_AUTO_REPAIR: True,
            OPT_OFFLINE_GRACE_MINUTES: 4,
            OPT_REPAIR_COOLDOWN_MINUTES: 120,
        },
    )

    assert (
        inherited._opt(OPT_AUTO_REPAIR, True),
        inherited._opt(OPT_OFFLINE_GRACE_MINUTES, 1),
        inherited._opt(OPT_REPAIR_COOLDOWN_MINUTES, 1),
    ) == (False, 17, 93)
    assert (
        overridden._opt(OPT_AUTO_REPAIR, False),
        overridden._opt(OPT_OFFLINE_GRACE_MINUTES, 1),
        overridden._opt(OPT_REPAIR_COOLDOWN_MINUTES, 1),
    ) == (True, 4, 120)


def test_legacy_resilience_options_remain_entry_local(hass: HomeAssistant) -> None:
    """Legacy panels keep their established per-entry option behavior."""
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="legacy-resilience",
        data=ENTRY_DATA,
        options={
            OPT_AUTO_REPAIR: False,
            OPT_OFFLINE_GRACE_MINUTES: 23,
            OPT_REPAIR_COOLDOWN_MINUTES: 77,
        },
    )
    manager = _legacy_manager(hass, entry)

    assert (
        manager._opt(OPT_AUTO_REPAIR, True),
        manager._opt(OPT_OFFLINE_GRACE_MINUTES, 1),
        manager._opt(OPT_REPAIR_COOLDOWN_MINUTES, 1),
    ) == (False, 23, 77)


@pytest.mark.parametrize("source", ["fleet", "panel"])
async def test_fleet_override_can_never_enable_legacy_unpinned_repin(
    hass: HomeAssistant,
    source: str,
) -> None:
    """A malicious/new-fleet override cannot offer credentials before key trust."""
    _entry, manager = _fleet_panel_manager(
        hass,
        feature_overrides=({OPT_TRUST_HOST_KEY_CHANGES: True} if source == "panel" else None),
        fleet_options=({OPT_TRUST_HOST_KEY_CHANGES: True} if source == "fleet" else None),
    )
    pinned = FakeShell(connect_error=asyncssh.HostKeyNotVerifiable("changed"))

    with (
        patch("custom_components.brilliant_mqtt.manager.AsyncsshShell", return_value=pinned),
        patch.object(manager, "_shell_unpinned") as unpinned,
    ):
        await manager.async_repair(trigger="test")

    unpinned.assert_not_called()
    assert manager.problem is True
    assert manager.problem_reason is not None
    assert "host key changed" in manager.problem_reason
    assert "rebind" in manager.problem_reason.lower()
    assert "Trust host-key changes" not in manager.problem_reason


@pytest.mark.allow_lingering_timers
async def test_offline_grace_triggers_auto_repair_then_recovery(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    entry = await _setup(hass)
    events = _capture_events(hass)

    async_fire_mqtt_message(hass, "brilliant/office/availability", "offline")
    await hass.async_block_till_done()
    assert not fake_shell.commands  # grace period: no SSH yet

    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=11))
    await hass.async_block_till_done()

    # Repair ran: inspect → configs to /etc + staged → daemon-reload → enable --now.
    assert any(c.startswith("test -f /etc/systemd") for c in fake_shell.commands)
    assert "systemctl enable --now brilliant-mqtt" in fake_shell.commands
    # The panel's agent code is present (fake_shell inspect → payload=1), so a repair
    # rewrites config + enables WITHOUT re-uploading the payload tree.
    assert not fake_shell.dir_uploads
    etc_uploads = [p for (p, _d, _m) in fake_shell.uploads]
    assert "/etc/systemd/system/brilliant-mqtt.service" in etc_uploads
    assert "/etc/brilliant-mqtt.env" in etc_uploads
    assert "/var/brilliant-mqtt/system/brilliant-mqtt.env" in etc_uploads
    assert _types(events) == ["repair_started"]

    # Bridge comes back inside the recovery window → success, problem cleared.
    async_fire_mqtt_message(hass, "brilliant/office/availability", "online")
    await hass.async_block_till_done()
    assert _types(events) == ["repair_started", "repair_succeeded"]
    assert _entry_manager(entry).problem is False

    assert await hass.config_entries.async_unload(entry.entry_id)


def _broker_gated_manager(
    hass: HomeAssistant,
    entry: MockConfigEntry,
    broker: SimpleNamespace,
    lock: asyncio.Lock | None = None,
) -> PanelManager:
    """A legacy PanelManager whose broker-health reader tracks *broker.available* (#95)."""
    return PanelManager(
        hass,
        LegacyPanelStore(hass, entry),
        legacy_fleet_config(entry),
        lock or asyncio.Lock(),
        lambda: broker.available,
    )


async def test_grace_expiry_defers_auto_repair_while_broker_down(
    hass: HomeAssistant,
) -> None:
    """#95: a grace timer firing while HA's broker link is down must not even reach
    auto-repair — 'offline' is untrustworthy when it is HA itself that cannot hear it."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=False)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    events = _capture_events(hass)

    with patch.object(manager, "async_repair", AsyncMock()) as repair:
        await manager._grace_expired(dt_util.utcnow())
        await hass.async_block_till_done()

    repair.assert_not_called()  # auto-repair deferred at the grace level (broker down)
    assert manager.problem is False  # and no misleading per-panel escalation
    assert "needs_attention" not in _types(events)
    await manager.async_shutdown()


async def test_grace_expiry_defers_escalation_while_broker_down(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 criterion 1: per-panel escalation is suspended while the broker is down —
    even with auto-repair OFF, a broker outage must not raise a needs_attention issue."""
    entry = MockConfigEntry(
        domain=DOMAIN, unique_id="office", data=ENTRY_DATA, options={OPT_AUTO_REPAIR: False}
    )
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=False)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    events = _capture_events(hass)

    await manager._grace_expired(dt_util.utcnow())
    await hass.async_block_till_done()

    assert manager.problem is False
    assert "needs_attention" not in _types(events)
    await manager.async_shutdown()


async def test_broker_reconnect_rearms_grace_then_repairs(
    hass: HomeAssistant,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    """#95 criterion 1: a repair deferred during a broker outage is reassessed once the
    broker returns — a fresh grace window is armed and, if still offline, repair runs."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=False)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"

    await manager._grace_expired(dt_util.utcnow())  # broker down → deferred
    assert not fake_shell.commands
    assert manager._grace_cancel is None  # nothing left armed

    broker.available = True
    manager.async_broker_reconnected()  # broker back → reassess
    assert manager._grace_cancel is not None  # a fresh grace window

    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=11))
    await hass.async_block_till_done()

    assert "systemctl enable --now brilliant-mqtt" in fake_shell.commands
    await manager.async_shutdown()


async def test_queued_auto_repair_skips_when_panel_recovers_behind_lock(
    hass: HomeAssistant,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    """#95 criterion 2: an auto-repair queued behind the fleet SSH lock rechecks state
    after acquiring it — a panel that recovered while waiting gets no obsolete repair."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    lock = asyncio.Lock()
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker, lock)
    manager.availability = "offline"
    events = _capture_events(hass)

    await lock.acquire()  # another panel holds the fleet-wide SSH lock
    repair = asyncio.create_task(manager.async_repair(trigger="auto"))
    await asyncio.sleep(0)  # let the repair reach the SSH-lock await
    manager.availability = "online"  # panel recovers while queued
    lock.release()
    await repair
    await hass.async_block_till_done()

    assert not fake_shell.commands  # obsolete repair skipped: no connect, no config write
    assert manager._recovery_cancel is None  # and no recovery timer for a skipped repair
    # The panel recovered on its own → close the started→succeeded contract (#95, finding 3).
    assert _types(events) == ["repair_started", "repair_succeeded"]
    assert manager.problem is False
    await manager.async_shutdown()


async def test_manual_repair_runs_despite_broker_down(
    hass: HomeAssistant,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    """#95 criterion 3: an operator's explicit repair (trigger='manual') is NEVER gated
    by broker health or apparent recovery — it runs even if the panel looks online."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=False)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "online"  # would trip the auto gate; must NOT trip manual

    await manager.async_repair(trigger="manual")
    await hass.async_block_till_done()

    assert "systemctl enable --now brilliant-mqtt" in fake_shell.commands
    await manager.async_shutdown()


async def test_recovery_timeout_defers_while_broker_down(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95: a recovery window elapsing during a broker outage must not escalate — HA
    cannot observe the LWT, so 'did not come back' is unknowable, not a failure."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    await _repair_and_arm_recovery(manager, shell)  # broker up: arms the recovery timer

    broker.available = False  # broker drops before the window elapses
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))
        await hass.async_block_till_done()
    await manager.async_shutdown()

    assert manager.problem is False  # no false "did not come back" escalation
    assert "needs_attention" not in _types(events)


async def test_recovery_timeout_defers_broker_loss_behind_ssh_lock(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#132: broker loss while queued for fleet SSH must skip SSH and defer."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    lock = asyncio.Lock()
    manager = _broker_gated_manager(hass, entry, broker, lock)
    manager.availability = "offline"
    manager._recovery_origin = "repair"
    events = _capture_events(hass)
    shell = FakeShell()

    await lock.acquire()
    with patch.object(manager, "_shell", return_value=shell):
        timeout = hass.async_create_task(manager._recovery_timeout(dt_util.utcnow()))
        await asyncio.sleep(0)
        broker.available = False
        lock.release()
        await timeout
    await hass.async_block_till_done()

    assert (
        shell.connect_count,
        _types(events),
        manager._recovery_deferred,
        manager.problem,
    ) == (0, [], True, False)
    await manager.async_shutdown()


async def test_obsolete_recovery_timeout_does_not_defer_broker_loss_behind_ssh_lock(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#132: a stale queued timeout must not defer a fresh recovery window."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    lock = asyncio.Lock()
    manager = _broker_gated_manager(hass, entry, broker, lock)
    manager.availability = "offline"
    manager._recovery_origin = "repair"
    events = _capture_events(hass)
    shell = FakeShell()

    await lock.acquire()
    with patch.object(manager, "_shell", return_value=shell):
        timeout = hass.async_create_task(manager._recovery_timeout(dt_util.utcnow()))
        await asyncio.sleep(0)
        manager._arm_recovery("update")
        broker.available = False
        lock.release()
        await timeout

    try:
        assert shell.connect_count == 0
        assert manager._recovery_deferred is False
        assert manager._recovery_cancel is not None
        assert cast(str, manager._recovery_origin) == "update"
        assert _types(events) == []
    finally:
        await manager.async_shutdown()


async def test_recovery_timeout_defers_broker_loss_during_journal_collection(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#132: broker loss during journal I/O makes the recovery verdict unknowable."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    manager._recovery_origin = "repair"
    events = _capture_events(hass)
    shell = FakeShell()
    journal_started = asyncio.Event()
    release_journal = asyncio.Event()

    async def blocked_collect_journal(_shell: FakeShell, _lines: int) -> str:
        journal_started.set()
        await release_journal.wait()
        return "bridge remains offline"

    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(panel_ops, "collect_journal", side_effect=blocked_collect_journal),
    ):
        timeout = hass.async_create_task(manager._recovery_timeout(dt_util.utcnow()))
        await journal_started.wait()
        broker.available = False
        release_journal.set()
        await timeout
    await hass.async_block_till_done()

    assert (
        shell.connect_count,
        _types(events),
        manager._recovery_deferred,
        manager.problem,
    ) == (1, [], True, False)
    await manager.async_shutdown()


async def test_recovery_timeout_verdicts_after_broker_recovers_during_journal(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """A transient outage must not stick or leave grace beside the recovery verdict."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    manager._recovery_origin = "repair"
    events = _capture_events(hass)
    shell = FakeShell()
    journal_started = asyncio.Event()
    release_journal = asyncio.Event()

    async def blocked_collect_journal(_shell: FakeShell, _lines: int) -> str:
        journal_started.set()
        await release_journal.wait()
        return "bridge remains offline"

    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(panel_ops, "collect_journal", side_effect=blocked_collect_journal),
    ):
        timeout = hass.async_create_task(manager._recovery_timeout(dt_util.utcnow()))
        await journal_started.wait()
        broker.available = False
        await asyncio.sleep(0)
        broker.available = True
        manager.async_broker_reconnected()
        release_journal.set()
        await timeout
    await hass.async_block_till_done()

    try:
        assert shell.connect_count == 1
        assert manager._recovery_deferred is False
        assert manager.problem_reason == "bridge did not come back within 60 s after the repair"
        assert _types(events) == ["repair_failed", "needs_attention"]
        assert manager._grace_cancel is None
        assert manager._recovery_cancel is None
    finally:
        await manager.async_shutdown()


async def test_recovery_timeout_post_journal_defer_cancels_reconnect_grace(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """A second broker loss defers recovery without retaining reconnect grace."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    manager._recovery_origin = "repair"
    generation = manager._recovery_generation
    events = _capture_events(hass)
    shell = FakeShell()
    journal_started = asyncio.Event()
    release_journal = asyncio.Event()

    async def blocked_collect_journal(_shell: FakeShell, _lines: int) -> str:
        journal_started.set()
        await release_journal.wait()
        return "bridge remains offline"

    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(panel_ops, "collect_journal", side_effect=blocked_collect_journal),
    ):
        timeout = hass.async_create_task(manager._recovery_timeout(dt_util.utcnow()))
        await journal_started.wait()
        broker.available = False
        await asyncio.sleep(0)
        broker.available = True
        manager.async_broker_reconnected()
        grace_was_armed = manager._grace_cancel is not None
        broker.available = False
        release_journal.set()
        await timeout
    await hass.async_block_till_done()

    try:
        assert grace_was_armed is True
        assert _types(events) == []
        assert manager._recovery_deferred is True
        assert manager._recovery_generation == generation
        assert cast(str, manager._recovery_origin) == "repair"
        assert manager._grace_cancel is None
        assert manager._recovery_cancel is None

        broker.available = True
        manager.async_broker_reconnected()
        assert manager._recovery_deferred is False
        assert manager._recovery_generation == generation + 1
        assert cast(str, manager._recovery_origin) == "repair"
        assert manager._recovery_cancel is not None
        assert manager._grace_cancel is None
    finally:
        await manager.async_shutdown()


async def test_deferred_recovery_reconnect_then_online_reports_success(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 finding 1: a recovery verdict deferred during a broker outage is PRESERVED as a
    recovery window — after the broker returns and an 'online' LWT arrives, repair_succeeded
    still fires (the started→succeeded contract is not lost to a stale grace timer)."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    await _repair_and_arm_recovery(manager, shell)  # broker up: arms the recovery timer

    broker.available = False  # broker drops before the window elapses
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))
        await hass.async_block_till_done()
    assert manager._recovery_deferred is True  # verdict suspended, not discarded

    broker.available = True
    manager.async_broker_reconnected()  # re-arms the RECOVERY window (not grace)
    assert manager._recovery_cancel is not None
    assert manager._grace_cancel is None

    await manager._on_availability(_availability_message("online"))
    await manager.async_shutdown()

    assert "repair_succeeded" in _types(events)
    assert manager._recovery_deferred is False
    assert manager.problem is False


async def test_deferred_recovery_reconnect_still_offline_reports_did_not_come_back(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 finding 1: a deferred recovery verdict, once the broker returns and the panel is
    STILL offline, escalates the correct 'did not come back' repair_failed with the repair
    origin — NOT a stale 'offline again within the repair cooldown' grace escalation."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    await _repair_and_arm_recovery(manager, shell)  # arms recovery, origin=repair

    broker.available = False
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))  # defer
        await hass.async_block_till_done()

        broker.available = True
        manager.async_broker_reconnected()  # re-arm RECOVERY (60 s), not grace
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=11))  # window elapses
        await hass.async_block_till_done()
    await manager.async_shutdown()

    assert manager.problem_reason is not None
    assert manager.problem_reason.startswith("bridge did not come back")
    assert "within the repair cooldown" not in manager.problem_reason
    assert "repair_failed" in _types(events)


async def test_auto_repair_skips_when_panel_recovers_during_connect(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 finding 2: the post-lock revalidation must run again immediately BEFORE the first
    mutation — a panel that comes back online DURING the connect/inspect/stage awaits must
    not be mutated. The panel recovered, so the started→succeeded contract is closed."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    events = _capture_events(hass)
    installed = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    gate = asyncio.Event()
    shell = FakeShell(responses={panel_ops.INSPECT_COMMAND: installed}, connect_gate=gate)

    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        repair = asyncio.create_task(manager.async_repair(trigger="auto"))
        await shell.connect_entered.wait()  # still offline at the pre-connect recheck
        manager.availability = "online"  # recovers DURING the connect await
        gate.set()
        await repair
        await hass.async_block_till_done()

    assert "systemctl enable --now brilliant-mqtt" not in shell.commands  # not mutated
    assert manager._recovery_cancel is None  # clean no-op: no recovery timer
    assert _types(events) == ["repair_started", "repair_succeeded"]  # recovered → contract closed
    await manager.async_shutdown()


async def test_grace_expiry_none_broker_down_rechecks_without_repair_started(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 round-3: a grace expiry with UNKNOWN availability (None) while the broker is down
    arms an unreachable-style recheck DIRECTLY and returns — it must NOT loop through
    async_repair, which would emit an EVENT_REPAIR_STARTED (with no terminal, breaking the
    started→succeeded|failed contract) and re-fetch the payload every recheck for the whole
    outage. It stays re-drivable (a recheck is always armed); the re-drive once the broker
    returns is covered by test_none_availability_broker_down_auto_repair_arms_recheck."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=False)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = None  # unknown (e.g. an undecodable LWT), broker down
    events = _capture_events(hass)

    base = dt_util.utcnow()
    await manager._grace_expired(base)  # cycle 1 (direct): arm the recheck, no async_repair
    assert manager._grace_cancel is not None

    # cycle 2: the armed recheck fires while the broker is still down → it re-arms, no repair.
    async_fire_time_changed(hass, base + timedelta(seconds=_UNREACHABLE_RECHECK_SECONDS + 1))
    await hass.async_block_till_done()

    assert manager._grace_cancel is not None  # re-armed for the next cycle (not stranded)
    assert "repair_started" not in _types(events)  # no async_repair front-half / payload fetch
    await manager.async_shutdown()


async def test_none_availability_broker_down_auto_repair_arms_recheck(
    hass: HomeAssistant,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    """#95 finding 3: the genuine queued-then-broker-dropped case — a real auto-repair was
    dispatched (broker up at grace) and the broker dropped while it queued behind the fleet SSH
    lock, so async_repair is entered with availability None + broker down. It skips WITHOUT
    mutating but arms an unreachable-style recheck (async_broker_reconnected cannot re-arm grace
    for a non-OFFLINE panel), and once the broker returns the recheck re-drives a real repair."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=False)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = None  # unknown (e.g. an undecodable LWT)

    await manager.async_repair(trigger="auto")  # broker down → skips at the pre-connect recheck
    assert not fake_shell.commands  # no mutation
    assert manager._grace_cancel is not None  # armed a recheck — not stranded

    broker.available = True  # broker returns
    async_fire_time_changed(
        hass, dt_util.utcnow() + timedelta(seconds=_UNREACHABLE_RECHECK_SECONDS + 1)
    )
    await hass.async_block_till_done()

    assert "systemctl enable --now brilliant-mqtt" in fake_shell.commands  # re-driven
    await manager.async_shutdown()


async def test_offline_lwt_during_deferred_recovery_arms_no_grace(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 finding 2: while a recovery verdict is broker-outage-suspended, an offline LWT must
    NOT arm a grace timer alongside it — async_broker_reconnected re-arms RECOVERY, and a
    competing grace timer could fire first into a within-cooldown escalation."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    shell = FakeShell()
    await _repair_and_arm_recovery(manager, shell)  # arms the recovery timer

    broker.available = False
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=61))  # suspend recovery
        await hass.async_block_till_done()
    assert manager._recovery_deferred is True
    assert manager._grace_cancel is None

    await manager._on_availability(_availability_message("offline"))  # an offline LWT lands

    assert (
        manager._grace_cancel is None
    )  # guard held: no grace armed alongside the suspended verdict
    await manager.async_shutdown()


async def test_queued_auto_repairs_skip_only_recovered_panels(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 criterion 4: several auto-repairs queued behind the ONE shared fleet SSH lock
    each re-decide at their own acquisition time, and recovery is honoured whenever it lands:
    'kitchen' recovers while queued (caught by the pre-connect recheck — never connects),
    'office' recovers MID-CHAIN from inside its own connect() (caught by the pre-mutation
    recheck — connects but never enables), and still-offline 'bedroom' repairs exactly once."""
    lock = asyncio.Lock()
    broker = SimpleNamespace(available=True)
    installed = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    office_gate = asyncio.Event()
    hosts = {"office": "192.168.1.10", "kitchen": "192.168.1.11", "bedroom": "192.168.1.12"}
    shells = {
        host: FakeShell(
            responses={panel_ops.INSPECT_COMMAND: installed},
            connect_gate=office_gate if slug == "office" else None,
        )
        for slug, host in hosts.items()
    }
    managers: dict[str, PanelManager] = {}
    for slug, host in hosts.items():
        entry = MockConfigEntry(
            domain=DOMAIN, unique_id=slug, data={**ENTRY_DATA, CONF_PANEL: slug, CONF_HOST: host}
        )
        entry.add_to_hass(hass)
        manager = _broker_gated_manager(hass, entry, broker, lock)
        manager.availability = "offline"
        managers[slug] = manager

    with patch(
        "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell",
        side_effect=lambda host, *args, **kwargs: shells[host],
    ):
        await lock.acquire()  # a fleet SSH op is in flight; every repair queues on this lock
        tasks = [
            asyncio.create_task(manager.async_repair(trigger="auto"))
            for manager in managers.values()
        ]
        await asyncio.sleep(0)  # every queued repair reaches the shared-lock await

        managers["kitchen"].availability = "online"  # recovered while queued (pre-connect)
        lock.release()

        # 'office' (FIFO head) acquires the lock and is now blocked INSIDE connect(); flip it
        # online mid-chain so only the pre-mutation recheck can catch it, then let it proceed.
        await shells[hosts["office"]].connect_entered.wait()
        managers["office"].availability = "online"
        office_gate.set()

        await asyncio.gather(*tasks)
        await hass.async_block_till_done()

    enable = "systemctl enable --now brilliant-mqtt"
    # 'office' connected (mid-chain recovery) but the pre-mutation recheck skipped the enable.
    assert shells[hosts["office"]].connect_count == 1
    assert enable not in shells[hosts["office"]].commands
    assert managers["office"]._recovery_cancel is None
    # 'kitchen' recovered before its turn: the pre-connect recheck skipped it — never connected.
    assert shells[hosts["kitchen"]].connect_count == 0
    assert not shells[hosts["kitchen"]].commands
    assert managers["kitchen"]._recovery_cancel is None
    # still-offline 'bedroom' repaired exactly once — no duplicate work.
    assert shells[hosts["bedroom"]].commands.count(enable) == 1
    assert managers["bedroom"]._recovery_cancel is not None

    for manager in managers.values():
        await manager.async_shutdown()


async def test_broker_reconnect_does_not_duplicate_a_pending_grace_timer(
    hass: HomeAssistant,
) -> None:
    """#95 criterion 4: a stale timer must not create duplicate work. With a grace timer
    already pending, async_broker_reconnected must not stack a second one — exercise (do
    not patch) _arm_offline_grace's guard against re-arming an already-armed panel."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"

    manager._arm_offline_grace()  # a real grace timer is armed and pending
    pending = manager._grace_cancel
    assert pending is not None

    manager.async_broker_reconnected()  # broker reconnect while a grace timer is pending

    assert manager._grace_cancel is pending  # SAME handle: no second timer stacked
    await manager.async_shutdown()


async def test_broker_reconnect_does_not_arm_grace_while_recovery_pending(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 criterion 4: with a recovery timer already pending, async_broker_reconnected must
    not also arm a grace timer — _arm_offline_grace's guard covers the recovery-pending case,
    so a reconnect during the post-repair window creates no duplicate/competing timer."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    shell = FakeShell()
    await _repair_and_arm_recovery(manager, shell)  # arms a real recovery timer
    assert manager._recovery_cancel is not None
    assert manager._grace_cancel is None

    manager.async_broker_reconnected()  # broker reconnect while the recovery timer is pending

    assert manager._grace_cancel is None  # guard held: no grace timer stacked onto recovery
    await manager.async_shutdown()


async def test_armed_grace_timer_firing_during_broker_outage_defers_escalation(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """#95 criterion 4: a REAL armed grace timer that FIRES while the broker is down must
    not raise a false per-panel repair issue. Timer-driven counterpart to the direct-call
    tests: arm the grace timer, drop the broker, let the timer fire (auto-repair OFF so the
    only possible outcome is the offline escalation, which the broker gate must suppress)."""
    entry = MockConfigEntry(
        domain=DOMAIN, unique_id="office", data=ENTRY_DATA, options={OPT_AUTO_REPAIR: False}
    )
    entry.add_to_hass(hass)
    broker = SimpleNamespace(available=True)
    manager = _broker_gated_manager(hass, entry, broker)
    manager.availability = "offline"
    events = _capture_events(hass)

    manager._arm_offline_grace()  # arm a real grace timer while the broker is up
    assert manager._grace_cancel is not None

    broker.available = False  # broker drops before the grace window elapses
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=11))
    await hass.async_block_till_done()

    assert manager.problem is False  # stale timer fired during outage → no false escalation
    assert "needs_attention" not in _types(events)
    assert manager._grace_cancel is None  # the fired timer cleared itself; nothing re-armed
    await manager.async_shutdown()


@pytest.mark.allow_lingering_timers
async def test_repair_deploys_payload_when_code_absent(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """Repair on a code-less panel (no app/+vendor/) uploads the payload BEFORE
    enabling the unit — so the Repair button bootstraps a never-installed panel
    instead of enabling a unit whose ExecStart points at code that isn't there."""
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    code_absent = RunResult(
        0, "unit=0\nenv=0\nenabled=0\nactive=0\nsunit=0\nsenv=0\npayload=0\n", ""
    )
    shell = FakeShell(responses={panel_ops.INSPECT_COMMAND: code_absent})
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = await _setup(hass)
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    _assert_payload_archive_uploaded(shell)
    assert len(shell.bridge_publications) == 1
    # The code is laid down (staging cleared first) before the unit is enabled.
    assert shell.commands.index(
        "rm -rf /var/brilliant-mqtt.staging /var/brilliant-mqtt.staging.tar.gz"
    ) < shell.commands.index("systemctl enable --now brilliant-mqtt")

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize("path", ["repair", "update"])
async def test_tls_refusal_precedes_management_payload_deployment(
    hass: HomeAssistant,
    payload_dir: Path,
    path: str,
) -> None:
    """Update and code-less repair must reject TLS downgrade before payload writes."""
    del payload_dir
    code_absent = RunResult(
        0,
        "unit=0\nenv=0\nenabled=0\nactive=0\nsunit=0\nsenv=0\npayload=0\n",
        "",
    )
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: code_absent,
            panel_ops.MQTT_TLS_GUARD_COMMAND: RunResult(
                0,
                "MQTT_TLS_ENABLED='true'\n",
                "",
            ),
        }
    )
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        if path == "repair":
            await manager.async_repair(trigger="button")
        else:
            with pytest.raises(HomeAssistantError) as err:
                await manager.async_update_agent()
            assert err.value.translation_key == "update_failed"

    assert manager.problem_reason is not None
    assert "mqtt_tls_downgrade_refused" in manager.problem_reason
    assert shell.dir_uploads == []
    assert shell.uploads == []
    await manager.async_shutdown()


@pytest.mark.allow_lingering_timers
async def test_repair_timeout_escalates_and_cooldown_blocks_retry(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    entry = await _setup(hass)
    events = _capture_events(hass)

    async_fire_mqtt_message(hass, "brilliant/office/availability", "offline")
    await hass.async_block_till_done()
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=11))
    await hass.async_block_till_done()

    # No "online" arrives → recovery deadline passes → escalation. The recovery
    # timeout fires repair_failed (the mechanical "deadline passed" signal) AND
    # escalates with needs_attention (the human-facing alert + repair issue).
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=13))
    await hass.async_block_till_done()
    assert _types(events) == ["repair_started", "repair_failed", "needs_attention"]
    assert _entry_manager(entry).problem is True
    assert any("journalctl -u brilliant-mqtt" in c for c in fake_shell.commands)

    # A second offline→grace within the cooldown must NOT repair again.
    n_commands = len(fake_shell.commands)
    async_fire_mqtt_message(hass, "brilliant/office/availability", "offline")
    await hass.async_block_till_done()
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=25))
    await hass.async_block_till_done()
    assert len(fake_shell.commands) == n_commands
    assert _types(events)[-1] == "needs_attention"

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_auto_repair_off_notifies_only(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    entry = await _setup(hass)
    hass.config_entries.async_update_entry(entry, options={"auto_repair": False})
    await hass.async_block_till_done()
    events = _capture_events(hass)

    async_fire_mqtt_message(hass, "brilliant/office/availability", "offline")
    await hass.async_block_till_done()
    async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=11))
    await hass.async_block_till_done()

    assert not fake_shell.commands
    assert _types(events) == ["needs_attention"]
    assert _entry_manager(entry).problem is True

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_firmware_change_fires_event_and_refreshes_staged_copies(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    entry = await _setup(hass)
    events = _capture_events(hass)

    async_fire_mqtt_message(
        hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v1"}'
    )
    await hass.async_block_till_done()
    # First sighting: just recorded, no event (nothing to compare against).
    assert _types(events) == []
    assert entry.data["last_firmware"] == "v1"

    async_fire_mqtt_message(
        hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v2"}'
    )
    # I3: _refresh_staged_copies runs via entry.async_create_background_task; the plain
    # async_block_till_done() does NOT await background tasks, so fake_shell.uploads was
    # racily empty (~1-in-4). wait_background_tasks=True makes the SSH assertion stable.
    await hass.async_block_till_done(wait_background_tasks=True)
    assert _types(events) == ["panel_updated"]
    assert events[0].data["old_firmware"] == "v1"
    assert events[0].data["new_firmware"] == "v2"
    assert entry.data["last_firmware"] == "v2"
    # Staged copies refreshed over SSH (idempotent ensure_configs ran).
    assert "/var/brilliant-mqtt/system/brilliant-mqtt.service" in [
        p for (p, _d, _m) in fake_shell.uploads
    ]

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_unreachable_panel_reports_and_schedules_recheck(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    shell = FakeShell(connect_error=OSError("unreachable"))
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = await _setup(hass)
        events = _capture_events(hass)
        async_fire_mqtt_message(hass, "brilliant/office/availability", "offline")
        await hass.async_block_till_done()
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=11))
        await hass.async_block_till_done()

        assert _types(events) == ["repair_started", "repair_failed"]
        assert events[-1].data["reason"] == "unreachable"
        assert _entry_manager(entry).problem is True
        assert shell.connect_count == 1  # one real SSH attempt so far

        # I1: the connect-fail path recorded the cooldown. When the 5-min recheck
        # fires _grace_expired, the panel is still offline but within the cooldown,
        # so it must ESCALATE (needs_attention) — NOT open a second SSH connection
        # (which would re-offer the root password to a flapping host → lockout).
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=301))
        await hass.async_block_till_done()
        assert shell.connect_count == 1  # bounded: no SSH storm on the recheck cadence
        assert _types(events)[-1] == "needs_attention"

    # The recheck timer was consumed by the escalate path; nothing scheduled a new
    # one (cooldown holds), so unloading the entry leaves no manager timer.
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_manual_unreachable_recheck_without_availability_is_noop(
    hass: HomeAssistant,
) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)
    shell = FakeShell(connect_error=OSError("unreachable"))

    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        await manager.async_repair(trigger="manual")
        unreachable_reason = manager.problem_reason
        assert unreachable_reason == "panel unreachable during repair"
        assert manager.availability is None
        assert shell.connect_count == 1

        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(seconds=301))
        await hass.async_block_till_done()

    assert manager._grace_cancel is None
    assert manager.problem is True
    assert manager.problem_reason == unreachable_reason
    assert shell.connect_count == 1
    assert _types(events) == ["repair_started", "repair_failed"]


async def test_unload_cancels_pending_timers(hass: HomeAssistant) -> None:
    """Going offline schedules a grace timer; async_shutdown() must cancel it.

    NOT marked allow_lingering_timers on purpose: it runs under the strict guard,
    proving the manager's own timers are gone after shutdown — a leaked grace timer
    would fail the guard here. Built without mqtt_mock so the only timer in flight is
    the manager's (mqtt_mock would start its own recurring timer that the guard would
    flag, masking what we are testing); the availability handler is exercised directly.
    """

    from homeassistant.components.mqtt.models import ReceiveMessage

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    msg = ReceiveMessage(
        topic="brilliant/office/availability",
        payload="offline",
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/availability",
        timestamp=dt_util.utcnow().timestamp(),
    )
    await manager._on_availability(msg)
    assert manager._grace_cancel is not None  # grace timer scheduled, not yet fired

    await manager.async_shutdown()
    assert manager._grace_cancel is None  # cancelled on shutdown — nothing lingers


@pytest.mark.allow_lingering_timers
async def test_repair_step_failure_escalates_and_sets_problem(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """C2: a checked SSH step failing mid-repair must escalate, not fail silently.

    Connect succeeds, then `systemctl enable --now` exits non-zero → panel_ops
    raises PanelOpError out of enable_now. The repair must fire repair_failed +
    needs_attention and set problem=True — never fall through to repair_succeeded
    (the panel is half-broken; showing it green would be the real hazard).
    """
    from custom_components.brilliant_mqtt.shell import RunResult

    shell = FakeShell(responses={"systemctl enable --now brilliant-mqtt": RunResult(1, "", "boom")})
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = await _setup(hass)
        events = _capture_events(hass)

        async_fire_mqtt_message(hass, "brilliant/office/availability", "offline")
        await hass.async_block_till_done()
        async_fire_time_changed(hass, dt_util.utcnow() + timedelta(minutes=11))
        await hass.async_block_till_done()

    assert "repair_started" in _types(events)
    assert "repair_failed" in _types(events)
    assert "needs_attention" in _types(events)
    assert "repair_succeeded" not in _types(events)
    failed = next(e for e in events if e.data["type"] == "repair_failed")
    assert failed.data["reason"] == "repair_step_failed"
    assert _entry_manager(entry).problem is True

    # No recovery timer was scheduled (we returned before the success path), and the
    # cooldown was recorded so a retry within it would be gated — unloading is clean.
    assert _entry_manager(entry)._recovery_cancel is None
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_repair_step_failure_redacts_every_outward_surface(
    hass: HomeAssistant,
    payload_dir: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Remote stderr must not reach state, issues, events, or manager logs."""
    from homeassistant.helpers import issue_registry as ir

    shell = FakeShell(
        responses={
            "systemctl enable --now brilliant-mqtt": RunResult(
                1,
                "",
                _SECRET_FAILURE_CANARY,
            )
        }
    )
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)
    caplog.set_level(logging.DEBUG, logger="custom_components.brilliant_mqtt.manager")

    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        await manager.async_repair(trigger="button")
        await hass.async_block_till_done()

    issue = ir.async_get(hass).async_get_issue(DOMAIN, manager._issue_id)
    assert issue is not None
    outward = repr(
        (
            manager.problem_reason,
            [event.data for event in events],
            issue.translation_placeholders,
            caplog.messages,
        )
    )
    assert _SECRET_FAILURE_CANARY not in outward
    assert manager.problem_reason == "panel repair step failed"
    failed = next(event for event in events if event.data["type"] == "repair_failed")
    assert failed.data == {
        "type": "repair_failed",
        "panel": "office",
        "entry_id": entry.entry_id,
        "reason": "repair_step_failed",
    }


async def test_shutdown_during_inflight_repair_leaks_no_timer(
    hass: HomeAssistant, payload_dir: Path
) -> None:
    """C1 (success site): shutdown mid-repair must not arm the recovery timer.

    NOT marked allow_lingering_timers: runs under the strict guard. Without the
    _shutting_down flag, the repair resumes after async_shutdown's single up-front
    cancel and schedules a recovery timer (manager.py success site, ~267) that fires
    on a torn-down entry and SSHes a removed panel. Built without mqtt_mock so the only
    timer that could linger is the manager's. The repair is wedged by gating
    FakeShell.connect on an event.

    `payload_dir` is REQUIRED: it makes _unit_contents() succeed so the gated repair
    traverses the SUCCESS path to the recovery-timer schedule site. Without it,
    _unit_contents() raises FileNotFoundError, the C2 step handler returns first, and
    the success-site guard is never reached (the bug the re-review caught).

    Uses a MANUAL trigger ("button"): an auto trigger now short-circuits at the
    pre-mutation recheck (#95 finding 2) and never reaches the success site, whereas
    a manual repair has no such recheck, so the success-site guard is its ONLY
    shutdown protection — exactly what this test exercises.
    """
    import asyncio

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)

    gate = asyncio.Event()
    shell = FakeShell(connect_gate=gate)
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)

        repair = hass.async_create_task(manager.async_repair(trigger="button"))
        # Deterministically wait until the repair is wedged inside connect() (gated)
        # — at which point _repairing is already True and it holds the ssh_lock.
        await shell.connect_entered.wait()
        assert manager._repairing is True

        # Entry torn down mid-repair.
        await manager.async_shutdown()
        assert manager._shutting_down is True

        # Let the wedged repair resume and run to completion down the SUCCESS path.
        gate.set()
        await repair

    # Prove the repair genuinely reached the success path (so the success-site guard,
    # not the C2 handler, is what suppressed the schedule) ...
    assert shell.uploads  # ensure_configs wrote unit/env → success path was traversed
    assert "systemctl enable --now brilliant-mqtt" in shell.commands
    # ... and that it did NOT arm a recovery timer on the dead entry.
    assert manager._recovery_cancel is None
    assert manager._grace_cancel is None


@pytest.mark.allow_lingering_timers
async def test_agent_update_step_failure_escalates_and_raises(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """I4: async_update_agent runs from the update.install service, so a failed step
    must escalate AND raise so HA surfaces "install failed" (not a false success).

    `systemctl restart` exits non-zero → panel_ops raises PanelOpError out of
    restart(). The update must escalate (needs_attention + problem) and re-raise as
    HomeAssistantError, and must NOT arm a recovery timer (we returned before the
    success path) — so unloading is clean. (async_repair, called from timers/button,
    stays swallow+escalate; only the service-call entry point raises.)
    """
    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt.shell import RunResult

    shell = FakeShell(responses={"systemctl restart brilliant-mqtt": RunResult(1, "", "boom")})
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = await _setup(hass)
        events = _capture_events(hass)
        with pytest.raises(HomeAssistantError) as err:
            await _entry_manager(entry).async_update_agent()
        await hass.async_block_till_done()
    assert err.value.translation_key == "update_failed"

    assert "agent_updated" not in _types(events)
    assert _types(events)[-1] == "needs_attention"
    assert _entry_manager(entry).problem is True
    problem_reason = _entry_manager(entry).problem_reason
    assert problem_reason is not None
    assert "agent update failed" in problem_reason
    _assert_payload_archive_uploaded(shell)
    assert _entry_manager(entry)._recovery_cancel is None  # no timer armed on the failure path
    assert _entry_manager(entry)._repairing is False  # mutex released even though we raised

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize(
    ("connect_error", "expected_diagnostic", "reason"),
    [
        (
            # asyncio's real message: the address must never reach the log.
            OSError(113, "Connect call failed ('192.168.1.10', 22)"),
            "OSError 113 EHOSTUNREACH",
            "agent update could not connect to the panel after 5 attempts (errno 113 EHOSTUNREACH)",
        ),
        (
            asyncssh.KeyExchangeFailed("key exchange failed"),
            "KeyExchangeFailed key exchange failed",
            "agent update could not connect to the panel",
        ),
    ],
)
async def test_agent_update_connect_failure_logs_diagnostics_without_changing_repair(
    hass: HomeAssistant,
    payload_dir: Path,
    caplog: pytest.LogCaptureFixture,
    connect_error: OSError | asyncssh.Error,
    expected_diagnostic: str,
    reason: str,
) -> None:
    """Connect failures retain the fixed Repair while logging their safe type details."""
    from homeassistant.helpers import issue_registry as ir

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    caplog.set_level(logging.WARNING, logger="custom_components.brilliant_mqtt.manager")

    with (
        patch.object(manager, "_connect_for_repair", side_effect=connect_error),
        pytest.raises(HomeAssistantError) as raised,
    ):
        await manager.async_update_agent()

    issue = ir.async_get(hass).async_get_issue(DOMAIN, manager._issue_id)
    assert issue is not None
    assert manager.problem_reason == reason
    assert issue.translation_placeholders == {"panel": "office", "reason": reason}
    assert raised.value.translation_placeholders == {"error": reason}
    expected_message = f"office: panel connect failed: {expected_diagnostic}"
    assert any(
        record.levelno == logging.WARNING and record.getMessage() == expected_message
        for record in caplog.records
    )
    assert "192.168.1.10" not in repr(caplog.messages)


async def test_agent_update_failure_redacts_every_outward_surface(
    hass: HomeAssistant,
    payload_dir: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Update errors retain their stage without exporting remote stderr."""
    from homeassistant.helpers import issue_registry as ir

    shell = FakeShell(
        responses={
            "systemctl restart brilliant-mqtt": RunResult(
                1,
                "",
                _SECRET_FAILURE_CANARY,
            )
        }
    )
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)
    caplog.set_level(logging.DEBUG, logger="custom_components.brilliant_mqtt.manager")

    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        pytest.raises(HomeAssistantError) as raised,
    ):
        await manager.async_update_agent()
    await hass.async_block_till_done()

    issue = ir.async_get(hass).async_get_issue(DOMAIN, manager._issue_id)
    assert issue is not None
    outward = repr(
        (
            manager.problem_reason,
            [event.data for event in events],
            issue.translation_placeholders,
            raised.value.translation_placeholders,
            caplog.messages,
        )
    )
    assert _SECRET_FAILURE_CANARY not in outward
    assert raised.value.translation_key == "update_failed"
    assert raised.value.translation_placeholders == {
        "error": "agent update failed during deployment"
    }
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ is True


async def test_agent_uninstall_failure_redacts_every_outward_surface(
    hass: HomeAssistant,
    payload_dir: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Connection failures use a fixed uninstall-stage summary everywhere."""
    from homeassistant.helpers import issue_registry as ir

    shell = FakeShell(connect_error=OSError(_SECRET_FAILURE_CANARY))
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)
    caplog.set_level(logging.DEBUG, logger="custom_components.brilliant_mqtt.manager")

    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        pytest.raises(HomeAssistantError) as raised,
    ):
        await manager.async_uninstall()
    await hass.async_block_till_done()

    issue = ir.async_get(hass).async_get_issue(DOMAIN, manager._issue_id)
    assert issue is not None
    outward = repr(
        (
            manager.problem_reason,
            [event.data for event in events],
            issue.translation_placeholders,
            raised.value.translation_placeholders,
            caplog.messages,
        )
    )
    assert _SECRET_FAILURE_CANARY not in outward
    assert raised.value.translation_key == "uninstall_failed"
    assert raised.value.translation_placeholders == {
        "error": "agent uninstall could not connect to the panel"
    }
    assert raised.value.__cause__ is None
    assert raised.value.__suppress_context__ is True


async def test_shutdown_during_inflight_agent_update_leaks_no_timer(
    hass: HomeAssistant, payload_dir: Path
) -> None:
    """An unload while connecting must stop before admission and arm no timer."""
    import asyncio

    from homeassistant.exceptions import HomeAssistantError

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)

    gate = asyncio.Event()
    shell = FakeShell(connect_gate=gate)
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)

        update = hass.async_create_task(manager.async_update_agent())
        await shell.connect_entered.wait()  # wedged inside connect(), holding the ssh_lock

        await manager.async_shutdown()
        assert manager._shutting_down is True

        gate.set()
        with pytest.raises(HomeAssistantError):
            await update

    assert not shell.uploads and not shell.commands and not shell.identity_commands
    assert not shell.connected
    assert manager._recovery_cancel is None
    assert manager._grace_cancel is None


async def test_update_during_repair_recovery_window_leaks_no_timer(
    hass: HomeAssistant, payload_dir: Path
) -> None:
    """C1: an update during a repair's recovery window must not orphan a timer.

    NOT marked allow_lingering_timers: runs under the strict guard. Two facets of the
    same bug, both closed by giving async_update_agent the _repairing mutex + a
    _recovery_cancel cancel before re-arming:

    (a) ORPHAN: a repair arms _recovery_cancel; an update soon after re-arms it. Without
        cancelling the prior handle first, the original TimerHandle is overwritten and
        survives async_shutdown (which only cancels the *current* handle), firing
        _recovery_timeout on a torn-down entry → SSH to a removed panel. We assert the
        prior handle is cancelled, exactly one live recovery timer remains, and shutdown
        leaves nothing (the strict guard fails if the orphan lives).
    (b) CONCURRENT GRACE: during the update's restart the agent goes offline; without the
        mutex held, _on_availability arms a grace timer (grace + recovery for one panel).
        We fire an offline LWT while the update is wedged in its SSH section and assert
        _grace_cancel stays None.
    """
    import asyncio

    from homeassistant.components.mqtt.models import ReceiveMessage

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    # First a clean repair so we are genuinely inside its recovery window.
    repair_shell = FakeShell()
    with patch(
        "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=repair_shell
    ):
        await manager.async_repair(trigger="manual")
    assert manager._recovery_cancel is not None  # recovery timer armed by the repair
    prior_recovery = manager._recovery_cancel
    assert _timer_cancelled(prior_recovery) is False  # the repair's timer is live

    # Now an update lands inside that window. Gate its connect so we can prove facet (b)
    # (an offline LWT mid-update arms NO grace timer) before letting it finish.
    gate = asyncio.Event()
    update_shell = FakeShell(connect_gate=gate)
    with patch(
        "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=update_shell
    ):
        update = hass.async_create_task(manager.async_update_agent())
        await update_shell.connect_entered.wait()  # wedged: _repairing True, holds ssh_lock
        assert manager._repairing is True

        # Facet (b): the restart-induced offline arrives mid-update → must NOT arm grace.
        offline = ReceiveMessage(
            topic="brilliant/office/availability",
            payload="offline",
            qos=0,
            retain=True,
            subscribed_topic="brilliant/office/availability",
            timestamp=dt_util.utcnow().timestamp(),
        )
        await manager._on_availability(offline)
        assert manager._grace_cancel is None  # mutex held → no concurrent grace timer

        gate.set()
        await update

    # Facet (a): the repair's recovery handle was cancelled before the update re-armed,
    # so exactly ONE live recovery timer remains (the update's, a NEW handle).
    assert _timer_cancelled(prior_recovery) is True  # old timer killed, not orphaned
    assert manager._recovery_cancel is not None
    assert manager._recovery_cancel is not prior_recovery  # a fresh handle
    assert _timer_cancelled(manager._recovery_cancel) is False  # the update's timer is live
    assert manager._grace_cancel is None

    # Shutdown cancels the one live timer; the strict guard proves nothing lingers.
    await manager.async_shutdown()
    assert manager._recovery_cancel is None


async def test_repair_during_update_recovery_window_leaks_no_timer(
    hass: HomeAssistant, payload_dir: Path
) -> None:
    """C1 (reversed): a repair inside an update's recovery window must not orphan a timer.

    The mirror of test_update_during_repair_recovery_window_leaks_no_timer. An update
    completes with its recovery timer pending; a Repair then lands inside that window and
    re-arms _recovery_cancel. Unless the re-arm cancels the prior handle FIRST, the
    update's live TimerHandle is overwritten and survives async_shutdown (which cancels
    only the current handle), firing _recovery_timeout on a torn-down entry. Moving the
    cancel into _arm_recovery itself closes both directions; here we prove the update's
    handle is cancelled and exactly one live recovery timer (the repair's) remains.
    """
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    # First a clean update so we are genuinely inside its recovery window.
    update_shell = FakeShell()
    await _update_and_arm_recovery(manager, update_shell)
    prior_recovery = manager._recovery_cancel
    assert prior_recovery is not None  # recovery timer armed by the update
    assert _timer_cancelled(prior_recovery) is False  # the update's timer is live

    # Now a repair lands inside that window and re-arms recovery.
    repair_shell = FakeShell()
    with patch(
        "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=repair_shell
    ):
        await manager.async_repair(trigger="button")

    # The update's recovery handle was cancelled before the repair re-armed, so exactly
    # ONE live recovery timer remains (the repair's, a NEW handle) — no orphan.
    assert _timer_cancelled(prior_recovery) is True  # old timer killed, not orphaned
    assert manager._recovery_cancel is not None
    assert manager._recovery_cancel is not prior_recovery  # a fresh handle
    assert _timer_cancelled(manager._recovery_cancel) is False  # the repair's timer is live

    # Shutdown cancels the one live timer; the strict guard proves nothing lingers.
    await manager.async_shutdown()
    assert manager._recovery_cancel is None


async def test_repair_cancels_pending_grace_timer(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """A button/service repair while a grace timer is pending must cancel that timer.

    Otherwise the grace timer later fires _grace_expired → within-cooldown (the repair
    set _last_repair_mono) → a SPURIOUS needs_attention during the very recovery window
    the repair opened. We assert the grace TimerHandle is genuinely cancelled (not just
    overtaken) so it cannot fire, distinct from the repair's own recovery timer.

    Built directly (no mqtt_mock) so the offline LWT goes straight to _on_availability
    and the only timers in flight are the manager's; NOT allow_lingering_timers — the
    strict guard proves we leak nothing once the recovery timer is cancelled at shutdown.
    """

    from homeassistant.components.mqtt.models import ReceiveMessage

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)

    with patch(
        "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=FakeShell()
    ):
        manager = _legacy_manager(hass, entry)

        offline = ReceiveMessage(
            topic="brilliant/office/availability",
            payload="offline",
            qos=0,
            retain=True,
            subscribed_topic="brilliant/office/availability",
            timestamp=dt_util.utcnow().timestamp(),
        )
        await manager._on_availability(offline)
        assert manager._grace_cancel is not None  # grace armed by the offline LWT
        pending_grace = manager._grace_cancel
        assert _timer_cancelled(pending_grace) is False

        # A manual repair starts: it must cancel the pending grace timer so it can never
        # fire the within-cooldown spurious escalation.
        await manager.async_repair(trigger="button")
        assert manager._grace_cancel is None
        assert _timer_cancelled(pending_grace) is True  # killed, not orphaned/overtaken
        # The repair armed its own recovery timer (success path) — a different timer.
        assert manager._recovery_cancel is not None

    await manager.async_shutdown()
    assert manager._recovery_cancel is None  # strict guard: nothing lingers


async def test_on_availability_ignored_after_shutdown(hass: HomeAssistant) -> None:
    """Defense-in-depth: an offline LWT arriving after async_shutdown arms no grace timer.

    Constructed directly like the other shutdown-race tests; under the strict timer
    guard a leaked grace timer would fail the test. No mqtt_mock so the only possible
    timer is the manager's.
    """

    from homeassistant.components.mqtt.models import ReceiveMessage

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    await manager.async_shutdown()
    assert manager._shutting_down is True

    offline = ReceiveMessage(
        topic="brilliant/office/availability",
        payload="offline",
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/availability",
        timestamp=dt_util.utcnow().timestamp(),
    )
    await manager._on_availability(offline)
    assert manager._grace_cancel is None  # no timer armed post-shutdown


async def test_on_meta_ignored_after_shutdown(hass: HomeAssistant) -> None:
    """Defense-in-depth parity with _on_availability: a bridge-meta message arriving
    after async_shutdown must be ignored — the guard returns before storing meta (so it
    also can't spawn a staged-copy task on a torn-down entry).

    Constructed directly like the other shutdown tests; no mqtt_mock.
    """

    from homeassistant.components.mqtt.models import ReceiveMessage

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    await manager.async_shutdown()
    assert manager._shutting_down is True

    meta = ReceiveMessage(
        topic="brilliant/office/bridge",
        payload='{"agent_version": "0.2.0", "panel_firmware": "v1"}',
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/bridge",
        timestamp=dt_util.utcnow().timestamp(),
    )
    await manager._on_meta(meta)
    assert manager.meta is None  # guard returned before storing


async def test_retained_ledger_degraded_meta_is_actionable_idempotent_and_self_clearing(
    hass: HomeAssistant,
) -> None:
    """A fixed agent diagnostic becomes one durable issue until normal meta replaces it."""
    from homeassistant.components.mqtt.models import ReceiveMessage
    from homeassistant.helpers import issue_registry as ir

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)

    offline = ReceiveMessage(
        topic="brilliant/office/availability",
        payload="offline",
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/availability",
        timestamp=dt_util.utcnow().timestamp(),
    )
    await manager._on_availability(offline)
    assert manager._grace_cancel is not None

    degraded = ReceiveMessage(
        topic="brilliant/office/bridge",
        payload='{"agent_version":"0.6.0","degraded":"retained_ledger"}',
        qos=1,
        retain=True,
        subscribed_topic="brilliant/office/bridge",
        timestamp=dt_util.utcnow().timestamp(),
    )
    await manager._on_meta(degraded)
    await manager._on_meta(degraded)

    assert manager.problem is True
    assert manager.problem_reason == (
        "agent retained-topic ownership ledger is unreadable or unwritable; "
        "check /var/brilliant-mqtt/state/owned-topics.json and panel storage"
    )
    assert _types(events) == ["needs_attention"]
    assert ir.async_get(hass).async_get_issue(DOMAIN, manager._issue_id) is not None
    assert manager._grace_cancel is None

    # This fault needs storage/operator action, not repeated SSH repair loops.
    await manager._on_availability(offline)
    assert manager._grace_cancel is None
    with patch.object(manager, "_shell", side_effect=AssertionError("must not repair")):
        await manager._recovery_timeout(dt_util.utcnow())
    assert _types(events) == ["needs_attention"]

    # A stale retained online marker must not hide the more specific diagnostic.
    online = ReceiveMessage(
        topic="brilliant/office/availability",
        payload="online",
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/availability",
        timestamp=dt_util.utcnow().timestamp(),
    )
    await manager._on_availability(online)
    assert manager.problem is True

    # A healthy agent replaces the retained diagnostic with ordinary bridge meta.
    healthy = ReceiveMessage(
        topic="brilliant/office/bridge",
        payload='{"agent_version":"0.6.0"}',
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/bridge",
        timestamp=dt_util.utcnow().timestamp(),
    )
    await manager._on_meta(healthy)
    assert manager.problem is False
    assert manager.problem_reason is None
    assert ir.async_get(hass).async_get_issue(DOMAIN, manager._issue_id) is None


async def test_retained_ledger_recovery_rearms_offline_grace_once(
    hass: HomeAssistant,
) -> None:
    """Healthy metadata cannot strand an offline panel without a recovery timer."""
    from homeassistant.components.mqtt.models import ReceiveMessage

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    offline = ReceiveMessage(
        topic="brilliant/office/availability",
        payload="offline",
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/availability",
        timestamp=dt_util.utcnow().timestamp(),
    )
    degraded = ReceiveMessage(
        topic="brilliant/office/bridge",
        payload='{"agent_version":"0.6.0","degraded":"retained_ledger"}',
        qos=1,
        retain=True,
        subscribed_topic="brilliant/office/bridge",
        timestamp=dt_util.utcnow().timestamp(),
    )
    healthy = ReceiveMessage(
        topic="brilliant/office/bridge",
        payload='{"agent_version":"0.6.0"}',
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/bridge",
        timestamp=dt_util.utcnow().timestamp(),
    )

    await manager._on_availability(offline)
    assert manager._grace_cancel is not None
    await manager._on_meta(degraded)
    assert manager._grace_cancel is None

    await manager._on_meta(healthy)
    rearmed = manager._grace_cancel
    assert rearmed is not None
    await manager._on_meta(healthy)
    assert manager._grace_cancel is rearmed
    await manager.async_shutdown()


async def test_inflight_recovery_timeout_cannot_overwrite_retained_ledger_diagnostic(
    hass: HomeAssistant,
) -> None:
    """A diagnostic arriving during journal I/O wins over the stale generic timeout."""
    from homeassistant.components.mqtt.models import ReceiveMessage

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()
    journal_started = asyncio.Event()
    release_journal = asyncio.Event()

    async def blocked_collect_journal(_shell: FakeShell, _lines: int) -> str:
        journal_started.set()
        await release_journal.wait()
        return "stale generic recovery evidence"

    degraded = ReceiveMessage(
        topic="brilliant/office/bridge",
        payload='{"agent_version":"0.6.0","degraded":"retained_ledger"}',
        qos=1,
        retain=True,
        subscribed_topic="brilliant/office/bridge",
        timestamp=dt_util.utcnow().timestamp(),
    )
    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(panel_ops, "collect_journal", side_effect=blocked_collect_journal),
    ):
        timeout = hass.async_create_task(manager._recovery_timeout(dt_util.utcnow()))
        await journal_started.wait()
        await manager._on_meta(degraded)
        release_journal.set()
        await timeout

    assert manager.problem is True
    assert manager.problem_reason == (
        "agent retained-topic ownership ledger is unreadable or unwritable; "
        "check /var/brilliant-mqtt/state/owned-topics.json and panel storage"
    )
    assert _types(events) == ["needs_attention"]


async def test_recovery_timeout_never_exports_collected_journal(
    hass: HomeAssistant,
) -> None:
    """Raw panel journal content is never copied onto the HA event bus."""
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    manager.availability = "offline"
    events = _capture_events(hass)
    shell = FakeShell()

    with (
        patch.object(manager, "_shell", return_value=shell),
        patch.object(panel_ops, "collect_journal", return_value=_SECRET_FAILURE_CANARY),
    ):
        await manager._recovery_timeout(dt_util.utcnow())
    await hass.async_block_till_done()

    failed = next(event for event in events if event.data["type"] == "repair_failed")
    assert failed.data == {
        "type": "repair_failed",
        "panel": "office",
        "entry_id": entry.entry_id,
        "reason": "still_offline",
    }
    assert _SECRET_FAILURE_CANARY not in repr([event.data for event in events])


@pytest.mark.parametrize(
    "payload",
    [
        f'{{"agent_version":"0.7.0","detail":"{_SECRET_FAILURE_CANARY}"',
        f'["{_SECRET_FAILURE_CANARY}"]',
    ],
)
async def test_malformed_meta_logging_never_echoes_payload(
    hass: HomeAssistant,
    caplog: pytest.LogCaptureFixture,
    payload: str,
) -> None:
    """Malformed or wrong-shape MQTT data is categorized without payload text."""
    from homeassistant.components.mqtt.models import ReceiveMessage

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    caplog.set_level(logging.DEBUG, logger="custom_components.brilliant_mqtt.manager")
    message = ReceiveMessage(
        topic="brilliant/office/bridge",
        payload=payload,
        qos=0,
        retain=True,
        subscribed_topic="brilliant/office/bridge",
        timestamp=dt_util.utcnow().timestamp(),
    )

    await manager._on_meta(message)

    assert _SECRET_FAILURE_CANARY not in caplog.text
    assert "discarded invalid bridge meta payload" in caplog.text


async def test_shutdown_during_inflight_repair_connect_fail_leaks_no_timer(
    hass: HomeAssistant,
) -> None:
    """C1 (connect-fail site): shutdown mid-repair must not arm the recheck timer.

    NOT marked allow_lingering_timers: runs under the strict guard. The gated connect
    RAISES once released, so the repair takes the connect-fail branch (manager.py ~241)
    whose recheck schedule into _grace_cancel must be suppressed by the success-of-the-
    other-kind _shutting_down guard. No mqtt_mock → the only timer that could linger is
    the manager's. No payload_dir needed: this path never renders config.
    """
    import asyncio

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)

    gate = asyncio.Event()
    # Wedge inside connect() (connect_entered fires before the gate), then fail once
    # released — so _shutting_down is already True when the connect-fail branch runs.
    shell = FakeShell(connect_gate=gate, connect_error=OSError("unreachable"))
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)

        repair = hass.async_create_task(manager.async_repair(trigger="auto"))
        await shell.connect_entered.wait()
        assert manager._repairing is True

        await manager.async_shutdown()
        assert manager._shutting_down is True

        gate.set()
        await repair

    # The connect-fail branch must NOT have armed the unreachable-recheck timer.
    assert manager._grace_cancel is None
    assert manager._recovery_cancel is None


async def test_repair_host_key_changed_without_optin_escalates_and_never_repins(
    hass: HomeAssistant,
    payload_dir: Path,
    repin_shells: RepinShells,
) -> None:
    """SECURITY: auto-re-pin OFF (default). A rotated host key (pinned connect raises
    HostKeyNotVerifiable) must escalate as repair_failed:host_key_changed WITHOUT ever
    constructing an unpinned shell — the root password is NEVER offered to the new-key
    host — and must NOT silently re-pin or arm a recheck (a rotated key won't un-rotate).

    Built directly (no mqtt_mock) under the strict timer guard so a leaked recheck timer
    would fail loudly. async_repair swallows (button/timer context), so no raise here.
    """

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)

    await manager.async_repair(trigger="button")

    assert _types(events) == ["repair_started", "repair_failed", "needs_attention"]
    failed = next(e for e in events if e.data["type"] == "repair_failed")
    assert failed.data["reason"] == "host_key_changed"
    assert manager.problem is True
    # The pin is UNCHANGED — no silent re-pin (the TOFU bypass).
    assert entry.data[DATA_SSH_HOST_KEY] == "ssh-ed25519 PINNED"
    # SECURITY INVARIANT: an unpinned shell was NEVER constructed (the factory only ever
    # saw the stored pin, never None), so the password was never offered to a new-key host.
    assert repin_shells.unpinned_shell is None
    assert None not in repin_shells.pins_seen
    # A rotated key needs operator action; no recheck timer was armed.
    assert manager._grace_cancel is None
    assert manager._recovery_cancel is None


async def test_repair_host_key_changed_with_optin_repins_and_proceeds(
    hass: HomeAssistant,
    payload_dir: Path,
    repin_shells: RepinShells,
) -> None:
    """Opt-in ON: a rotated key is auto-trusted. The pinned connect raises
    HostKeyNotVerifiable, one UNPINNED connect captures the new key, the entry pin is
    updated, host_key_repinned fires (with new_host_key), the repair PROCEEDS on the
    re-pinned shell (ensure_configs/enable run), and a recovery timer is armed.

    Built directly under the strict guard; shutdown at the end cancels the recovery timer
    so nothing lingers.
    """

    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data=ENTRY_DATA,
        options={OPT_TRUST_HOST_KEY_CHANGES: True},
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)

    await manager.async_repair(trigger="button")

    # Re-pinned: the entry now stores the NEW key, and an auditable event fired.
    assert entry.data[DATA_SSH_HOST_KEY] == REPIN_NEW_KEY
    repinned = next(e for e in events if e.data["type"] == "host_key_repinned")
    assert repinned.data["new_host_key"] == REPIN_NEW_KEY
    # The repair PROCEEDED on the re-pinned (unpinned) shell.
    assert repin_shells.unpinned_shell is not None
    assert "systemctl enable --now brilliant-mqtt" in repin_shells.unpinned_shell.commands
    assert "repair_failed" not in _types(events)
    # Success path armed a recovery timer.
    assert manager._recovery_cancel is not None

    await manager.async_shutdown()
    assert manager._recovery_cancel is None


async def test_repin_aborts_before_unpinned_connect_when_pinned_close_is_uncertain(
    hass: HomeAssistant,
) -> None:
    import asyncssh

    pinned = _CancellationSuppressingCloseShell([])
    pinned.connect_error = asyncssh.HostKeyNotVerifiable("changed")
    unpinned = FakeShell(pinned=REPIN_NEW_KEY)
    unpinned_created = False

    def shell_factory(_host: str, _password: str, pinned_host_key: str | None) -> FakeShell:
        nonlocal unpinned_created
        if pinned_host_key is not None:
            return pinned
        unpinned_created = True
        return unpinned

    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data=ENTRY_DATA,
        options={OPT_TRUST_HOST_KEY_CHANGES: True},
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    with (
        patch(
            "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell",
            side_effect=shell_factory,
        ),
        patch(
            "custom_components.brilliant_mqtt.manager._SHELL_CLOSE_TIMEOUT_SECONDS",
            0.01,
        ),
        pytest.raises(OSError, match="session could not be closed"),
    ):
        try:
            await manager._connect_for_repair()
        finally:
            pinned.close_release.set()
            await asyncio.wait_for(pinned.close_finished.wait(), timeout=0.5)

    assert unpinned_created is False
    assert unpinned.connect_count == 0
    assert entry.data[DATA_SSH_HOST_KEY] == "ssh-ed25519 PINNED"


async def test_repair_repin_connect_failure_is_unreachable(
    hass: HomeAssistant,
    payload_dir: Path,
    repin_shells: RepinShells,
) -> None:
    """Opt-in ON but the unpinned re-pin connect itself fails (panel genuinely down on
    the second attempt) → the OSError propagates to the unreachable handler:
    repair_failed:unreachable, and the entry pin is left UNCHANGED (nothing to pin).

    Built directly under the strict guard; the unreachable branch arms a recheck timer,
    so shutdown at the end cancels it.
    """

    repin_shells.unpinned_connect_error = OSError("unreachable on re-pin")

    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data=ENTRY_DATA,
        options={OPT_TRUST_HOST_KEY_CHANGES: True},
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)

    await manager.async_repair(trigger="button")

    failed = next(e for e in events if e.data["type"] == "repair_failed")
    assert failed.data["reason"] == "unreachable"
    assert "host_key_repinned" not in _types(events)
    # The re-pin attempt failed before any key could be persisted → pin UNCHANGED.
    assert entry.data[DATA_SSH_HOST_KEY] == "ssh-ed25519 PINNED"

    await manager.async_shutdown()
    assert manager._grace_cancel is None


async def test_update_host_key_changed_without_optin_raises(
    hass: HomeAssistant,
    payload_dir: Path,
    repin_shells: RepinShells,
) -> None:
    """SECURITY: async_update_agent with auto-re-pin OFF. A rotated host key must raise
    HomeAssistantError carrying the reconfigure guidance AND escalate, WITHOUT ever
    offering the password to the new-key host (no unpinned shell constructed) and without
    touching the stored pin.
    """

    from homeassistant.exceptions import HomeAssistantError

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    events = _capture_events(hass)

    with pytest.raises(HomeAssistantError) as err:
        await manager.async_update_agent()
    assert err.value.translation_key == "host_key_changed"

    assert _types(events)[-1] == "needs_attention"
    assert manager.problem is True
    assert "agent_updated" not in _types(events)
    # SECURITY INVARIANT: no unpinned shell → password never offered to a new-key host.
    assert repin_shells.unpinned_shell is None
    assert None not in repin_shells.pins_seen
    assert entry.data[DATA_SSH_HOST_KEY] == "ssh-ed25519 PINNED"
    assert manager._recovery_cancel is None
    assert manager._repairing is False


@pytest.mark.allow_lingering_timers
async def test_agent_update_reports_progress(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    """async_update_agent drives the optional progress callback monotonically to 100,
    so the update entity can show a real progress bar through the deploy stages."""
    entry = await _setup(hass)
    pcts: list[int] = []
    await _entry_manager(entry).async_update_agent(progress=pcts.append)
    await hass.async_block_till_done()
    assert pcts, "no progress reported"
    assert pcts == sorted(pcts), f"progress must be monotonic: {pcts}"
    assert pcts[-1] == 100
    assert 0 <= min(pcts) and max(pcts) <= 100
    _assert_payload_archive_uploaded(fake_shell)
    assert await hass.config_entries.async_unload(entry.entry_id)


class _OrderedPayloadShell(FakeShell):
    def __init__(
        self,
        label: str,
        timeline: list[str],
        *,
        connect_gate: asyncio.Event | None = None,
    ) -> None:
        super().__init__(connect_gate=connect_gate)
        self._label = label
        self._timeline = timeline

    async def connect(self) -> None:
        self._timeline.append(f"{self._label}:connect-enter")
        await super().connect()

    async def put_dir(self, local_dir: str, remote_dir: str) -> None:
        del local_dir, remote_dir
        raise AssertionError("deploy_payload reached recursive SFTP upload")

    async def run(self, command: str) -> RunResult:
        result = await super().run(command)
        if "BRILLIANT_BRIDGE_PUBLISH" in command:
            self._timeline.append(f"{self._label}:deploy-complete")
        return result


async def test_concurrent_agent_updates_serialize_on_existing_fleet_lock(
    hass: HomeAssistant, payload_dir: Path
) -> None:
    del payload_dir
    first_gate = asyncio.Event()
    timeline: list[str] = []
    shells = [
        _OrderedPayloadShell("first", timeline, connect_gate=first_gate),
        _OrderedPayloadShell("second", timeline),
    ]
    entries = [
        MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA),
        MockConfigEntry(
            domain=DOMAIN,
            unique_id="kitchen",
            data={**ENTRY_DATA, CONF_PANEL: "kitchen"},
        ),
    ]
    for entry in entries:
        entry.add_to_hass(hass)
    fleet_lock = asyncio.Lock()
    managers = [_legacy_manager(hass, entry, fleet_lock) for entry in entries]

    with patch(
        "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell",
        side_effect=shells,
    ):
        first_update = asyncio.create_task(managers[0].async_update_agent())
        await shells[0].connect_entered.wait()
        second_update = asyncio.create_task(managers[1].async_update_agent())

        first_gate.set()
        await asyncio.gather(first_update, second_update)

    await asyncio.gather(*(manager.async_shutdown() for manager in managers))
    assert all(shell.connect_count == 1 for shell in shells)
    assert timeline.index("first:deploy-complete") < timeline.index("second:connect-enter")


# ---------------------------------------------------------------------------
# Panel reboot + pre-reboot diagnostics
# ---------------------------------------------------------------------------


def _reboot_entry(hass: HomeAssistant) -> MockConfigEntry:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    return entry


# The diagnostics helpers below are deliberately SYNC (blocking file I/O), kept out of
# the async tests so ruff's ASYNC240 (no pathlib in async funcs) stays satisfied.
def _diag_dir(hass: HomeAssistant, panel: str = "office") -> Path:
    return Path(hass.config.path("brilliant_mqtt", "diagnostics", panel))


def _diag_dir_exists(hass: HomeAssistant, panel: str = "office") -> bool:
    return _diag_dir(hass, panel).exists()


def _diag_log_names(hass: HomeAssistant, panel: str = "office") -> list[str]:
    directory = _diag_dir(hass, panel)
    return sorted(p.name for p in directory.glob("*.log")) if directory.exists() else []


def _read_sole_diag(hass: HomeAssistant, panel: str = "office") -> str:
    logs = list(_diag_dir(hass, panel).glob("*.log"))
    assert len(logs) == 1
    return logs[0].read_text(encoding="utf-8")


def _seed_diag(hass: HomeAssistant, names: list[str], panel: str = "office") -> None:
    directory = _diag_dir(hass, panel)
    directory.mkdir(parents=True)
    for name in names:
        (directory / name).write_text("old\n", encoding="utf-8")


async def test_async_reboot_captures_diagnostics_before_rebooting(
    hass: HomeAssistant, panel_diagnostics_isolated: None
) -> None:
    """The volatile-journal invariant: diagnostics are captured AND persisted BEFORE the
    reboot command, which is issued last."""
    entry = _reboot_entry(hass)
    secret = "MQTT_PASSWORD=persisted-diagnostics-canary"
    shell = FakeShell(
        responses={
            "cat /proc/uptime": RunResult(0, "86400.0 100.0\n", secret),
            "journalctl -b -n 400 --no-pager": RunResult(
                0,
                f"bridge failed: {secret}\n",
                secret,
            ),
        },
        run_errors={
            "iw dev wlan0 link": asyncssh.ConnectionLost(secret),
        },
    )
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)
        await manager.async_reboot(collect_diagnostics=True, journal_lines=400)

    assert panel_ops.REBOOT_COMMAND in shell.commands
    # A diagnostics probe ran BEFORE the reboot, and the reboot is the LAST command.
    assert shell.commands.index("cat /proc/uptime") < shell.commands.index(panel_ops.REBOOT_COMMAND)
    assert shell.commands[-1] == panel_ops.REBOOT_COMMAND
    # Persist only the typed, allowlisted summary; arbitrary probe content never lands.
    persisted = _read_sole_diag(hass)
    summary = json.loads(persisted)
    probes = {probe["id"]: probe for probe in summary["probes"]}
    assert probes["uptime"]["uptime_seconds"] == 86400
    assert probes["boot_events"]["categories"] == {"bridge_failure": 1}
    assert probes["wifi_link"]["outcome"] == "transport_error"
    assert secret not in persisted


async def test_async_reboot_disconnect_is_success_and_can_skip_diagnostics(
    hass: HomeAssistant, panel_diagnostics_isolated: None
) -> None:
    entry = _reboot_entry(hass)
    shell = FakeShell(run_errors={panel_ops.REBOOT_COMMAND: asyncssh.ConnectionLost("down")})
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)
        await manager.async_reboot(collect_diagnostics=False)  # must NOT raise

    assert panel_ops.REBOOT_COMMAND in shell.commands
    # collect_diagnostics=False → nothing captured, no diagnostics directory created.
    assert not _diag_dir_exists(hass)


async def test_async_reboot_prunes_diagnostics_to_retention(
    hass: HomeAssistant, panel_diagnostics_isolated: None
) -> None:
    entry = _reboot_entry(hass)
    # 14 pre-existing bundles whose names sort BEFORE any current-time UTC stamp.
    old = [f"20200101-0000{n:02d}.log" for n in range(1, 15)]
    _seed_diag(hass, old)

    shell = FakeShell()
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)
        await manager.async_reboot(collect_diagnostics=True, journal_lines=200)

    remaining = _diag_log_names(hass)
    assert len(remaining) == 14  # 14 old + 1 new = 15 → pruned to the newest 14
    assert "20200101-000001.log" not in remaining  # the single oldest was pruned
    assert old[-1] in remaining  # a newer pre-existing bundle survived


async def test_async_reboot_still_reboots_when_diagnostics_persist_fails(
    hass: HomeAssistant,
    panel_diagnostics_isolated: None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A diagnostics failure must never block the reboot the operator asked for."""
    entry = _reboot_entry(hass)
    shell = FakeShell(responses={"uptime": RunResult(0, "x\n", "")})
    caplog.set_level(logging.DEBUG, logger="custom_components.brilliant_mqtt.manager")
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(
            "custom_components.brilliant_mqtt.manager._write_diagnostics_bundle",
            side_effect=OSError(_SECRET_FAILURE_CANARY),
        ),
    ):
        manager = _legacy_manager(hass, entry)
        await manager.async_reboot(collect_diagnostics=True)  # must NOT raise

    assert panel_ops.REBOOT_COMMAND in shell.commands  # reboot still issued
    assert not _diag_dir_exists(hass)  # persist failed → nothing landed on disk
    assert _SECRET_FAILURE_CANARY not in caplog.text
    assert "pre-reboot diagnostics capture failed" in caplog.text


async def test_async_reboot_raises_when_panel_unreachable(hass: HomeAssistant) -> None:
    entry = _reboot_entry(hass)
    shell = FakeShell(connect_error=OSError(_SECRET_FAILURE_CANARY))
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)
        with pytest.raises(HomeAssistantError) as err:
            await manager.async_reboot()

    assert err.value.translation_key == "reboot_failed"
    assert err.value.translation_placeholders == {
        "error": "panel reboot could not connect to the panel"
    }
    assert _SECRET_FAILURE_CANARY not in repr(err.value)
    assert err.value.__cause__ is None
    assert err.value.__suppress_context__ is True
    # A failed connect must NOT escalate — a nightly reboot may hit a briefly-offline panel.
    assert manager.problem is False
    assert panel_ops.REBOOT_COMMAND not in shell.commands


def test_agent_unit_disables_wifi_power_save_before_start() -> None:
    """The shipped agent unit disables Wi-Fi power-save before start — the root cause of
    the MQTT keepalive flap — failure-tolerantly, so it can never block the bridge.

    _unit_contents deploys the bundled payload unit to panels via repair/redeploy, and
    the build copies deploy/brilliant-mqtt.service into the payload verbatim, so both the
    git-tracked source and the bundled copy must carry the line and stay in sync.
    """
    root = Path(__file__).parents[2]
    deploy_unit = (root / "deploy" / "brilliant-mqtt.service").read_text(encoding="utf-8")
    bundled_unit = (
        root / "custom_components" / "brilliant_mqtt" / "agent_payload" / "brilliant-mqtt.service"
    ).read_text(encoding="utf-8")

    power_save = "ExecStartPre=-/bin/sh -c 'iw dev wlan0 set power_save off'"
    assert power_save in deploy_unit
    assert bundled_unit == deploy_unit  # the copy the integration actually ships stays in sync
    # Best-effort (`-` prefix) and BEFORE ExecStart, so it runs pre-start and never blocks.
    assert deploy_unit.index(power_save) < deploy_unit.index("ExecStart=/data/switch-embedded")


# ---------------------------------------------------------------------------
# Voice satellite manager methods
# ---------------------------------------------------------------------------

_FETCH_PATCH = "custom_components.brilliant_mqtt.manager.async_fetch_voice_payload"
# Patch path for fetch when it runs via components._voice_install (used by the
# generic async_install_component path that async_set_voice_enabled now delegates to).
_COMPONENTS_FETCH_PATCH = "custom_components.brilliant_mqtt.components.async_fetch_voice_payload"
_FAKE_TARBALL = "/tmp/voice.tar.gz"


def _voice_entry_data() -> dict[str, object]:
    return {**ENTRY_DATA, CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_VOICE: True}}


def _make_voice_shell(payload_present: bool) -> FakeShell:
    """FakeShell whose inspect probes respond correctly for both agent and voice."""
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_installed = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    voice_payload_flag = "1" if payload_present else "0"
    voice_result = RunResult(
        0, f"unit=0\nenv=0\nenabled=0\nactive=0\npayload={voice_payload_flag}\n", ""
    )
    return FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_installed,
            panel_ops.VOICE_INSPECT_COMMAND: voice_result,
        }
    )


async def test_set_voice_enabled_true_payload_absent_deploys(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """enable=True when voice payload is absent → tarball uploaded, config written, enabled."""

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)

    shell = _make_voice_shell(payload_present=False)
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(_COMPONENTS_FETCH_PATCH, return_value=_FAKE_TARBALL),
    ):
        manager = _legacy_manager(hass, entry)
        await manager.async_set_voice_enabled(True)

    # Tarball uploaded to panel (deploy_voice_payload → put_file)
    assert any(src == _FAKE_TARBALL for (src, _dst, _mode) in shell.file_uploads)
    # Voice satellite was enabled
    assert "systemctl enable --now brilliant-voice" in shell.commands
    # Entry data persisted (CONF_COMPONENTS is the canonical key)
    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is True


async def test_set_voice_enabled_true_always_deploys(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """enable=True always fully deploys: tarball uploaded, config written, enabled.

    The generic component install() method does not check presence before deploying —
    it always installs to ensure idempotency. The "skip-if-present" optimisation lived
    only in the repair path (_deploy_voice); the component registry install() is a
    deliberate, unconditional install.
    """

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)

    shell = _make_voice_shell(payload_present=True)
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(_COMPONENTS_FETCH_PATCH, return_value=_FAKE_TARBALL),
    ):
        manager = _legacy_manager(hass, entry)
        await manager.async_set_voice_enabled(True)

    # Tarball IS uploaded (no skip-if-present in the generic install path)
    assert any(src == _FAKE_TARBALL for (src, _dst, _mode) in shell.file_uploads)
    # Config + enable still ran
    assert any("/etc/brilliant-voice.env" in p for (p, _d, _m) in shell.uploads)
    assert "systemctl enable --now brilliant-voice" in shell.commands
    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is True


async def test_voice_upload_timeout_preserves_flag_and_stops_deployment(
    hass: HomeAssistant,
) -> None:
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={**ENTRY_DATA, CONF_COMPONENTS: {COMPONENT_VOICE: False}},
    )
    entry.add_to_hass(hass)

    class TimeoutOnVoiceFileUpload(FakeShell):
        async def put_file(self, local_path: str, remote_path: str, mode: int) -> None:
            del local_path, remote_path, mode
            raise TimeoutError

    shell = TimeoutOnVoiceFileUpload(responses=_make_voice_shell(payload_present=False).responses)

    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(_COMPONENTS_FETCH_PATCH, return_value=_FAKE_TARBALL),
    ):
        manager = _legacy_manager(hass, entry)
        with pytest.raises(HomeAssistantError):
            await manager.async_set_voice_enabled(True)

    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is False
    assert not any("tar xzf" in command for command in shell.commands)
    assert shell.file_uploads == []
    assert "systemctl enable --now brilliant-voice" not in shell.commands


async def test_set_voice_enabled_false_uninstalls(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """enable=False → uninstall_voice commands ran, CONF_COMPONENTS[voice]=False, issue deleted."""

    from homeassistant.helpers import issue_registry as ir

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=_voice_entry_data(), version=2)
    entry.add_to_hass(hass)

    # Pre-create the voice issue so we can assert it is deleted
    registry = ir.async_get(hass)
    voice_issue_id = f"voice_missing_{entry.entry_id}"
    ir.async_create_issue(
        hass,
        DOMAIN,
        voice_issue_id,
        is_fixable=False,
        severity=ir.IssueSeverity.WARNING,
        translation_key="voice_missing",
        translation_placeholders={"panel": "office"},
    )
    assert registry.async_get_issue(DOMAIN, voice_issue_id) is not None

    shell = _make_voice_shell(payload_present=True)
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)
        await manager.async_set_voice_enabled(False)

    # disable + rm commands ran
    assert any("disable --now" in c and "brilliant-voice" in c for c in shell.commands)
    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is False
    # Voice issue cleared
    assert registry.async_get_issue(DOMAIN, voice_issue_id) is None


async def test_set_voice_wake_word_voice_enabled_restarts(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """Wake-word change with voice enabled → entry updated AND restart ran on panel."""

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=_voice_entry_data(), version=2)
    entry.add_to_hass(hass)

    shell = _make_voice_shell(payload_present=True)
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)
        await manager.async_set_voice_wake_word("hey_jarvis")

    assert entry.data[CONF_VOICE_WAKE_WORD] == "hey_jarvis"
    assert "systemctl restart brilliant-voice" in shell.commands


async def test_set_voice_wake_word_voice_disabled_no_ssh(
    hass: HomeAssistant,
) -> None:
    """Wake-word change with voice disabled → entry updated, NO SSH connection."""

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)

    shell = _make_voice_shell(payload_present=False)
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)
        await manager.async_set_voice_wake_word("hey_mycroft")

    assert entry.data[CONF_VOICE_WAKE_WORD] == "hey_mycroft"
    assert shell.connect_count == 0  # no SSH when voice is disabled


async def test_set_voice_wake_word_refuses_non_armv7_without_writes(
    hass: HomeAssistant,
) -> None:
    old_word = "okay_nabu"
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={**_voice_entry_data(), CONF_VOICE_WAKE_WORD: old_word},
        version=2,
    )
    entry.add_to_hass(hass)
    shell = _make_voice_shell(payload_present=True)
    arch_check = '[ "$(uname -m)" = armv7l ]'
    shell.responses[arch_check] = RunResult(1, "", "")
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)
        with pytest.raises(HomeAssistantError) as err:
            await manager.async_set_voice_wake_word("hey_jarvis")
    assert err.value.translation_key == "voice_failed"
    assert shell.commands == [arch_check]
    assert shell.uploads == []
    assert shell.file_uploads == []
    assert entry.data[CONF_VOICE_WAKE_WORD] == old_word
    assert not shell.connected


async def test_deploy_existing_voice_payload_on_armv7_restores_without_upload(
    hass: HomeAssistant,
) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=_voice_entry_data(), version=2)
    entry.add_to_hass(hass)
    shell = _make_voice_shell(payload_present=True)
    shell.responses['[ "$(uname -m)" = armv7l ]'] = RunResult(0, "", "")
    await shell.connect()
    try:
        await _legacy_manager(hass, entry)._deploy_voice(shell, _FAKE_TARBALL)
    finally:
        await shell.close()
    assert panel_ops.VOICE_INSPECT_COMMAND in shell.commands
    assert shell.file_uploads == []
    assert any(p == "/etc/brilliant-voice.env" for p, _data, _mode in shell.uploads)
    assert "systemctl enable --now brilliant-voice" in shell.commands


@pytest.mark.allow_lingering_timers
async def test_repair_existing_voice_payload_refuses_non_armv7(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    from homeassistant.helpers import issue_registry as ir

    shell = _make_voice_shell(payload_present=True)
    arch_check = '[ "$(uname -m)" = armv7l ]'
    shell.responses[arch_check] = RunResult(1, "", "")
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(_FETCH_PATCH, return_value=_FAKE_TARBALL),
    ):
        entry = MockConfigEntry(
            domain=DOMAIN, unique_id="office", data=_voice_entry_data(), version=2
        )
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()
    assert "systemctl enable --now brilliant-mqtt" in shell.commands
    assert arch_check in shell.commands
    assert not any(
        "brilliant-voice" in c for c in shell.commands if c != panel_ops.VOICE_INSPECT_COMMAND
    )
    assert not any("brilliant-voice" in p for p, _data, _mode in shell.uploads)
    assert shell.file_uploads == []
    issue = ir.async_get(hass).async_get_issue(DOMAIN, f"voice_missing_{entry.entry_id}")
    assert issue is not None
    assert issue.severity == ir.IssueSeverity.WARNING
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_repair_fold_in_voice_enabled_absent_payload(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """Repair with CONF_COMPONENTS[voice]=True + voice payload absent → voice is deployed
    alongside the agent, voice issue absent after success."""
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    # Agent installed; voice payload absent
    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    voice_absent = RunResult(0, "unit=0\nenv=0\nenabled=0\nactive=0\npayload=0\n", "")
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_ok,
            panel_ops.VOICE_INSPECT_COMMAND: voice_absent,
        }
    )
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(_FETCH_PATCH, return_value=_FAKE_TARBALL),
    ):
        entry = MockConfigEntry(
            domain=DOMAIN, unique_id="office", data=_voice_entry_data(), version=2
        )
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # Voice tarball uploaded and enabled
    assert any(src == _FAKE_TARBALL for (src, _dst, _mode) in shell.file_uploads)
    assert "systemctl enable --now brilliant-voice" in shell.commands
    # Voice issue absent (repair succeeded)
    registry = ir.async_get(hass)
    assert registry.async_get_issue(DOMAIN, f"voice_missing_{entry.entry_id}") is None

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_repair_voice_failure_isolated_from_agent_repair(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """If the voice repair step fails, the voice issue is created but the agent
    repair completes normally — no exception escapes async_repair."""
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    # Payload present: deploy_voice_payload is skipped, _deploy_voice goes straight
    # to ensure_voice_config. Fail ensure_voice_config's first _checked call so
    # PanelOpError is raised inside the voice try/except without touching deploy_payload.
    voice_present = RunResult(0, "unit=0\nenv=0\nenabled=0\nactive=0\npayload=1\n", "")
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_ok,
            panel_ops.VOICE_INSPECT_COMMAND: voice_present,
            "mkdir -p /var/brilliant-voice/system": RunResult(1, "", "mkdir failed"),
        }
    )
    events = _capture_events(hass)
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(_FETCH_PATCH, return_value=_FAKE_TARBALL),
    ):
        entry = MockConfigEntry(
            domain=DOMAIN, unique_id="office", data=_voice_entry_data(), version=2
        )
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        # This must NOT raise — voice failure is isolated
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # Agent repair ran normally (enable_now executed)
    assert "systemctl enable --now brilliant-mqtt" in shell.commands
    # repair_failed NOT in events (agent part succeeded)
    assert "repair_failed" not in _types(events)
    # Voice issue was created (voice step failed)
    registry = ir.async_get(hass)
    voice_issue = registry.async_get_issue(DOMAIN, f"voice_missing_{entry.entry_id}")
    assert voice_issue is not None
    assert voice_issue.severity == ir.IssueSeverity.WARNING

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_remove_entry_deletes_voice_issue(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    fake_shell: FakeShell,
    payload_dir: Path,
) -> None:
    """Removing a config entry must delete both the agent and voice issues."""
    from homeassistant.helpers import issue_registry as ir

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=_voice_entry_data(), version=2)
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()

    registry = ir.async_get(hass)
    voice_issue_id = f"voice_missing_{entry.entry_id}"
    ir.async_create_issue(
        hass,
        DOMAIN,
        voice_issue_id,
        is_fixable=False,
        severity=ir.IssueSeverity.WARNING,
        translation_key="voice_missing",
        translation_placeholders={"panel": "office"},
    )
    assert registry.async_get_issue(DOMAIN, voice_issue_id) is not None

    assert await hass.config_entries.async_remove(entry.entry_id)
    await hass.async_block_till_done()
    assert registry.async_get_issue(DOMAIN, voice_issue_id) is None


@pytest.mark.allow_lingering_timers
async def test_repair_voice_prefetch_oserror_is_swallowed_and_repairing_resets(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """Bug A: an OSError from the voice pre-fetch during repair must be swallowed and
    must not wedge _repairing=True forever.

    Exercises BOTH halves of the fix end-to-end via the REAL async_fetch_voice_payload:
    the cache-read executor job (_read_cached) raises OSError, which the hardened fetch
    wraps as VoicePayloadError; the pre-fetch (now inside the outer try) catches it,
    logs, and skips voice. The repair must not raise, must leave _repairing False (the
    outer finally), and must still complete the agent repair.
    """
    shell = _make_voice_shell(payload_present=True)
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(
            "custom_components.brilliant_mqtt.voice_payload._read_cached",
            side_effect=OSError("disk read error"),
        ),
    ):
        entry = MockConfigEntry(
            domain=DOMAIN, unique_id="office", data=_voice_entry_data(), version=2
        )
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        # Must NOT raise even though the pre-fetch's executor file op raised OSError.
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # The mutex was released by the outer finally — not stuck True.
    assert _entry_manager(entry)._repairing is False
    # The agent repair still ran (voice was skipped, not fatal).
    assert "systemctl enable --now brilliant-mqtt" in shell.commands
    # Voice was never deployed (pre-fetch failed → tarball None).
    assert not shell.file_uploads

    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_fetch_voice_payload_wraps_oserror_as_voicepayloaderror(
    hass: HomeAssistant,
) -> None:
    """Bug A (part 2): async_fetch_voice_payload raises ONLY VoicePayloadError.

    A raw OSError from the cache-read executor job must be wrapped, so a repair caller can
    swallow exactly one exception type and never leak an OSError that wedges _repairing.
    """
    from custom_components.brilliant_mqtt.voice_payload import (
        VoicePayloadError,
        async_fetch_voice_payload,
    )

    with (
        patch(
            "custom_components.brilliant_mqtt.voice_payload._read_cached",
            side_effect=OSError("disk read error"),
        ),
        pytest.raises(VoicePayloadError),
    ):
        await async_fetch_voice_payload(hass)


async def test_set_voice_wake_word_push_failure_keeps_old_word(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """Bug B: a failed SSH push must NOT persist the new wake word.

    The push (restart_voice) fails with PanelOpError → async_set_voice_wake_word raises
    HomeAssistantError(voice_failed) and entry.data[CONF_VOICE_WAKE_WORD] stays at the OLD
    value, so the select keeps showing the word the panel is actually running.
    """

    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt.shell import RunResult

    old_word = "okay_nabu"
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={**_voice_entry_data(), CONF_VOICE_WAKE_WORD: old_word},
    )
    entry.add_to_hass(hass)

    shell = _make_voice_shell(payload_present=True)
    shell.responses["systemctl restart brilliant-voice"] = RunResult(
        1,
        "",
        _SECRET_FAILURE_CANARY,
    )
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        manager = _legacy_manager(hass, entry)
        with pytest.raises(HomeAssistantError) as err:
            await manager.async_set_voice_wake_word("hey_jarvis")
    assert err.value.translation_key == "voice_failed"
    assert err.value.translation_placeholders == {
        "error": "voice satellite operation failed on the panel"
    }
    assert _SECRET_FAILURE_CANARY not in repr(err.value)
    assert err.value.__cause__ is None
    assert err.value.__suppress_context__ is True
    # The push used the NEW word (env rendered with it) ...
    assert any("/etc/brilliant-voice.env" in p for (p, _d, _m) in shell.uploads)
    # ... but because the push failed, the persisted word is UNCHANGED.
    assert entry.data[CONF_VOICE_WAKE_WORD] == old_word


async def test_set_voice_wake_word_persistence_failure_is_redacted(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """A local persistence error is mapped without exposing its exception text."""
    old_word = "okay_nabu"
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={**_voice_entry_data(), CONF_VOICE_WAKE_WORD: old_word},
    )
    entry.add_to_hass(hass)
    shell = _make_voice_shell(payload_present=True)

    with patch(
        "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell",
        return_value=shell,
    ):
        manager = _legacy_manager(hass, entry)
        with (
            patch.object(
                LegacyPanelStore,
                "update_data",
                side_effect=OSError(_SECRET_FAILURE_CANARY),
            ),
            pytest.raises(HomeAssistantError) as err,
        ):
            await manager.async_set_voice_wake_word("hey_jarvis")

    assert err.value.translation_key == "voice_failed"
    assert err.value.translation_placeholders == {
        "error": "voice satellite settings could not be saved"
    }
    assert _SECRET_FAILURE_CANARY not in repr(err.value)
    assert err.value.__cause__ is None
    assert err.value.__suppress_context__ is True
    assert entry.data[CONF_VOICE_WAKE_WORD] == old_word


async def test_set_voice_enabled_true_clears_stale_voice_issue(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """Bug C: a successful ENABLE clears a pre-existing voice_missing issue.

    After enable the satellite is running, so the "voice enabled but not running" issue
    must be deleted (previously it was deleted only on the disable path).
    """

    from homeassistant.helpers import issue_registry as ir

    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)

    # Pre-create the voice issue so we can assert the successful enable clears it.
    registry = ir.async_get(hass)
    voice_issue_id = f"voice_missing_{entry.entry_id}"
    ir.async_create_issue(
        hass,
        DOMAIN,
        voice_issue_id,
        is_fixable=False,
        severity=ir.IssueSeverity.WARNING,
        translation_key="voice_missing",
        translation_placeholders={"panel": "office"},
    )
    assert registry.async_get_issue(DOMAIN, voice_issue_id) is not None

    shell = _make_voice_shell(payload_present=False)
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(_COMPONENTS_FETCH_PATCH, return_value=_FAKE_TARBALL),
    ):
        manager = _legacy_manager(hass, entry)
        await manager.async_set_voice_enabled(True)

    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is True
    assert "systemctl enable --now brilliant-voice" in shell.commands
    # The stale issue is gone after a successful enable.
    assert registry.async_get_issue(DOMAIN, voice_issue_id) is None


@pytest.mark.allow_lingering_timers
async def test_repair_voice_disabled_via_components_skips_voice(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """Regression: after Reconfigure unchecks voice (CONF_COMPONENTS[voice]=False),
    async_repair must NOT re-deploy voice.

    The old bug: manager read CONF_VOICE_ENABLED for the voice-maintain gate.
    Reconfigure only writes CONF_COMPONENTS, leaving the legacy CONF_VOICE_ENABLED=True
    stale in entry data. On the next repair the old gate fired True and voice was
    re-installed even though the user had just unchecked it.

    The fix: gate reads CONF_COMPONENTS[voice] instead. This test constructs the
    split-brain entry data (CONF_VOICE_ENABLED=True + CONF_COMPONENTS[voice]=False)
    that Reconfigure would have produced under the old code and asserts that repair
    does NOT deploy voice — it would FAIL against the old gate and PASS with the fix.
    """
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    # Voice absent on panel (was removed by Reconfigure)
    voice_absent = RunResult(0, "unit=0\nenv=0\nenabled=0\nactive=0\npayload=0\n", "")
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_ok,
            panel_ops.VOICE_INSPECT_COMMAND: voice_absent,
        }
    )

    # Split-brain entry data: CONF_VOICE_ENABLED=True (stale from initial install,
    # NOT updated by Reconfigure) but CONF_COMPONENTS[voice]=False (written by Reconfigure).
    # Old gate read CONF_VOICE_ENABLED → True → re-installed voice (the bug).
    # New gate reads CONF_COMPONENTS[voice] → False → skips voice (the fix).
    split_brain_data = {
        **ENTRY_DATA,
        CONF_VOICE_ENABLED: True,  # stale legacy value
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_VOICE: False},
    }

    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(_FETCH_PATCH, return_value=_FAKE_TARBALL),
    ):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=split_brain_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # Voice must NOT be re-deployed: no tarball upload, no enable command.
    assert not any(src == _FAKE_TARBALL for (src, _dst, _mode) in shell.file_uploads)
    assert "systemctl enable --now brilliant-voice" not in shell.commands

    assert await hass.config_entries.async_unload(entry.entry_id)


# ---------------------------------------------------------------------------
# Generic component install / remove
# ---------------------------------------------------------------------------


class _ComponentCloseGateShell(FakeShell):
    """Hold close so caller cancellation lands after the remote mutation."""

    def __init__(self) -> None:
        super().__init__()
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        self.close_finished = asyncio.Event()

    async def close(self) -> None:
        self.close_started.set()
        await self.close_release.wait()
        self.connected = False
        self.close_finished.set()


class _ComponentCloseFailureShell(FakeShell):
    """Report a secret-bearing close failure after a successful command."""

    async def close(self) -> None:
        self.connected = False
        raise OSError(_SECRET_FAILURE_CANARY)


async def test_install_component_records_selection(
    manager_with_fake_panel: PanelManager,
) -> None:
    """async_install_component sets CONF_COMPONENTS[id]=True in entry data."""
    mgr = manager_with_fake_panel
    await mgr.async_install_component(COMPONENT_VOICE)
    assert mgr.store.data[CONF_COMPONENTS][COMPONENT_VOICE] is True


async def test_remove_component_clears_selection(
    manager_with_fake_panel: PanelManager,
) -> None:
    """async_remove_component sets CONF_COMPONENTS[id]=False in entry data."""
    mgr = manager_with_fake_panel
    await mgr.async_install_component(COMPONENT_VOICE)
    await mgr.async_remove_component(COMPONENT_VOICE)
    assert mgr.store.data[CONF_COMPONENTS][COMPONENT_VOICE] is False


@pytest.mark.parametrize(
    ("method_name", "initial_enabled", "settled_enabled"),
    [
        ("async_install_component", False, True),
        ("async_remove_component", True, False),
    ],
)
async def test_component_mutation_drains_after_caller_cancellation(
    hass: HomeAssistant,
    method_name: str,
    initial_enabled: bool,
    settled_enabled: bool,
) -> None:
    """Cancellation waits through close and synchronous flag persistence."""
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt.components import REGISTRY

    shell = _ComponentCloseGateShell()
    component = SimpleNamespace(
        deprecated=False,
        label="Voice satellite",
        install=AsyncMock(),
        remove=AsyncMock(),
    )
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={
            **ENTRY_DATA,
            CONF_COMPONENTS: {COMPONENT_VOICE: initial_enabled},
        },
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    with (
        patch.dict(REGISTRY, {COMPONENT_VOICE: component}),
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
    ):
        operation = hass.async_create_task(
            getattr(manager, method_name)(COMPONENT_VOICE),
        )
        await shell.close_started.wait()
        operation.cancel()
        await asyncio.sleep(0)
        assert operation.done() is False
        shell.close_release.set()
        with pytest.raises(asyncio.CancelledError):
            await operation

    assert shell.close_finished.is_set()
    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is settled_enabled
    assert (
        ir.async_get(hass).async_get_issue(
            DOMAIN,
            manager._component_issue_id(COMPONENT_VOICE),
        )
        is None
    )


async def test_component_caller_cancellation_wins_remote_failure_race(
    hass: HomeAssistant,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Drain a failing remote operation, but preserve caller cancellation."""
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt.components import REGISTRY

    install_started = asyncio.Event()
    install_release = asyncio.Event()

    async def fail_install(*_args: object) -> None:
        install_started.set()
        await install_release.wait()
        raise panel_ops.PanelOpError(_SECRET_FAILURE_CANARY)

    component = SimpleNamespace(
        deprecated=False,
        label="Voice satellite",
        install=AsyncMock(side_effect=fail_install),
        remove=AsyncMock(),
    )
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={
            **ENTRY_DATA,
            CONF_COMPONENTS: {COMPONENT_VOICE: False},
        },
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    caplog.set_level(logging.DEBUG, logger="custom_components.brilliant_mqtt.manager")

    with (
        patch.dict(REGISTRY, {COMPONENT_VOICE: component}),
        patch(
            "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell",
            return_value=FakeShell(),
        ),
    ):
        operation = hass.async_create_task(
            manager.async_install_component(COMPONENT_VOICE),
        )
        await install_started.wait()
        operation.cancel()
        await asyncio.sleep(0)
        assert operation.done() is False
        install_release.set()
        with pytest.raises(asyncio.CancelledError):
            await operation

    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is False
    issue = ir.async_get(hass).async_get_issue(
        DOMAIN,
        manager._component_issue_id(COMPONENT_VOICE),
    )
    assert issue is not None
    assert _SECRET_FAILURE_CANARY not in repr((issue, caplog.messages))


@pytest.mark.parametrize(
    ("method_name", "initial_enabled", "settled_enabled"),
    [
        ("async_install_component", False, True),
        ("async_remove_component", True, False),
    ],
)
async def test_component_close_failure_persists_successful_remote_result(
    hass: HomeAssistant,
    method_name: str,
    initial_enabled: bool,
    settled_enabled: bool,
) -> None:
    """A successful command is persisted even when SSH close is unverified."""
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt.components import REGISTRY

    shell = _ComponentCloseFailureShell()
    component = SimpleNamespace(
        deprecated=False,
        label="Voice satellite",
        install=AsyncMock(),
        remove=AsyncMock(),
    )
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={
            **ENTRY_DATA,
            CONF_COMPONENTS: {COMPONENT_VOICE: initial_enabled},
        },
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    with (
        patch.dict(REGISTRY, {COMPONENT_VOICE: component}),
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        pytest.raises(panel_ops.PanelOpError) as raised,
    ):
        await getattr(manager, method_name)(COMPONENT_VOICE)

    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is settled_enabled
    issue = ir.async_get(hass).async_get_issue(
        DOMAIN,
        manager._component_issue_id(COMPONENT_VOICE),
    )
    assert issue is not None
    assert "physical state is unverified" in str(issue.translation_placeholders)
    assert _SECRET_FAILURE_CANARY not in repr((raised.value, issue))


@pytest.mark.parametrize(
    ("method_name", "initial_enabled", "preserved_enabled"),
    [
        ("async_install_component", False, False),
        ("async_install_component", True, True),
        ("async_remove_component", True, True),
        ("async_remove_component", False, False),
    ],
)
async def test_component_remote_failure_preserves_preoperation_flag_and_creates_issue(
    hass: HomeAssistant,
    method_name: str,
    initial_enabled: bool,
    preserved_enabled: bool,
) -> None:
    """A remote failure never fabricates a state different from the stored flag."""
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt.components import REGISTRY

    failure = panel_ops.PanelOpError(_SECRET_FAILURE_CANARY)
    component = SimpleNamespace(
        deprecated=False,
        label="Voice satellite",
        install=AsyncMock(side_effect=failure),
        remove=AsyncMock(side_effect=failure),
    )
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={
            **ENTRY_DATA,
            CONF_COMPONENTS: {COMPONENT_VOICE: initial_enabled},
        },
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    with (
        patch.dict(REGISTRY, {COMPONENT_VOICE: component}),
        patch(
            "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell",
            return_value=FakeShell(),
        ),
        pytest.raises(panel_ops.PanelOpError) as raised,
    ):
        await getattr(manager, method_name)(COMPONENT_VOICE)

    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is preserved_enabled
    issue = ir.async_get(hass).async_get_issue(
        DOMAIN,
        manager._component_issue_id(COMPONENT_VOICE),
    )
    assert issue is not None
    assert _SECRET_FAILURE_CANARY not in repr((raised.value, issue))


@pytest.mark.parametrize(
    ("method_name", "initial_enabled"),
    [
        ("async_install_component", True),
        ("async_remove_component", False),
    ],
)
async def test_component_connect_failure_never_inverts_preoperation_flag(
    hass: HomeAssistant,
    method_name: str,
    initial_enabled: bool,
) -> None:
    """A failed connection preserves even an already-requested stored state."""
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt.components import REGISTRY

    component = SimpleNamespace(
        deprecated=False,
        label="Voice satellite",
        install=AsyncMock(),
        remove=AsyncMock(),
    )
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={
            **ENTRY_DATA,
            CONF_COMPONENTS: {COMPONENT_VOICE: initial_enabled},
        },
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)

    with (
        patch.dict(REGISTRY, {COMPONENT_VOICE: component}),
        patch(
            "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell",
            return_value=FakeShell(connect_error=OSError(_SECRET_FAILURE_CANARY)),
        ),
        pytest.raises(panel_ops.PanelOpError) as raised,
    ):
        await getattr(manager, method_name)(COMPONENT_VOICE)

    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is initial_enabled
    issue = ir.async_get(hass).async_get_issue(
        DOMAIN,
        manager._component_issue_id(COMPONENT_VOICE),
    )
    assert issue is not None
    assert _SECRET_FAILURE_CANARY not in repr((raised.value, issue))
    component.install.assert_not_awaited()
    component.remove.assert_not_awaited()


async def test_component_persistence_failure_creates_issue_and_later_success_clears(
    hass: HomeAssistant,
) -> None:
    """Idempotent retry repairs an unproven flag write and clears its issue."""
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt.components import REGISTRY

    component = SimpleNamespace(
        deprecated=False,
        label="Voice satellite",
        install=AsyncMock(),
        remove=AsyncMock(),
    )
    entry = MockConfigEntry(
        domain=DOMAIN,
        unique_id="office",
        data={
            **ENTRY_DATA,
            CONF_COMPONENTS: {COMPONENT_VOICE: False},
        },
    )
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    issue_id = manager._component_issue_id(COMPONENT_VOICE)

    with (
        patch.dict(REGISTRY, {COMPONENT_VOICE: component}),
        patch(
            "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell",
            return_value=FakeShell(),
        ),
        patch.object(
            manager,
            "_set_component_flag",
            side_effect=OSError(_SECRET_FAILURE_CANARY),
        ),
        pytest.raises(panel_ops.PanelOpError) as raised,
    ):
        await manager.async_install_component(COMPONENT_VOICE)

    registry = ir.async_get(hass)
    issue = registry.async_get_issue(DOMAIN, issue_id)
    assert issue is not None
    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is False
    assert _SECRET_FAILURE_CANARY not in repr((raised.value, issue))

    with (
        patch.dict(REGISTRY, {COMPONENT_VOICE: component}),
        patch(
            "custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell",
            return_value=FakeShell(),
        ),
    ):
        await manager.async_install_component(COMPONENT_VOICE)

    assert entry.data[CONF_COMPONENTS][COMPONENT_VOICE] is True
    assert registry.async_get_issue(DOMAIN, issue_id) is None


# ---------------------------------------------------------------------------
# Wi-Fi watchdog repair re-lay (Fix #1: OTA wipes /etc, unit must be re-laid)
# ---------------------------------------------------------------------------


@pytest.mark.allow_lingering_timers
async def test_repair_relays_watchdog_unit_when_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When wifi_watchdog is selected, async_repair re-lays the watchdog unit.

    OTA wipes /etc/systemd/system/ so the unit file disappears after a firmware
    update even though the watchdog code survives in /var.  The repair must call
    ensure_wifi_watchdog_unit + enable_wifi_watchdog so the watchdog restarts
    automatically on the next reboot / OTA.
    """
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    # Watchdog code lives in /var (OTA-persistent); /etc unit wiped by OTA.
    wd_payload_ok = RunResult(0, "unit=0\nenabled=0\nactive=0\npayload=1\n0.2.0\n", "")
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_ok,
            panel_ops.WIFI_WATCHDOG_INSPECT_COMMAND: wd_payload_ok,
        }
    )
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_WIFI_WATCHDOG: True},
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # ensure_wifi_watchdog_unit wrote the unit to /etc and the staged copy.
    assert any("brilliant-wifi-watchdog.service" in p for (p, _d, _m) in shell.uploads)
    # enable_wifi_watchdog issued the systemctl command.
    assert "systemctl enable --now brilliant-wifi-watchdog" in shell.commands
    # Payload was present in /var → no redeploy of the watchdog code tree.
    assert not any("wifi_watchdog" in local for (local, _remote) in shell.dir_uploads)

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_repair_skips_watchdog_when_not_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When wifi_watchdog is NOT in the selected components, repair must not touch it."""
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    shell = FakeShell(responses={panel_ops.INSPECT_COMMAND: agent_ok})
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True},
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # No watchdog commands or uploads must have run.
    assert "systemctl enable --now brilliant-wifi-watchdog" not in shell.commands
    assert not any("wifi-watchdog" in c or "wifi_watchdog" in c for c in shell.commands)
    assert not any("brilliant-wifi-watchdog" in p for (p, _d, _m) in shell.uploads)


# ---------------------------------------------------------------------------
# Bus watchdog repair re-lay (Task 3: OTA wipes /etc, unit must be re-laid)
# ---------------------------------------------------------------------------


@pytest.mark.allow_lingering_timers
async def test_repair_relays_bus_watchdog_unit_when_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When bus_watchdog is selected, async_repair re-lays the watchdog unit.

    OTA wipes /etc/systemd/system/ so the unit file disappears after a firmware
    update even though the watchdog code survives in /var.  The repair must call
    ensure_bus_watchdog_unit + enable_bus_watchdog so the watchdog restarts
    automatically on the next reboot / OTA.
    """
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    # Watchdog code lives in /var (OTA-persistent); /etc unit wiped by OTA.
    bwd_payload_ok = RunResult(0, "unit=0\nenabled=0\nactive=0\npayload=1\n0.2.0\n", "")
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_ok,
            panel_ops.BUS_WATCHDOG_INSPECT_COMMAND: bwd_payload_ok,
        }
    )
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_BUS_WATCHDOG: True},
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # ensure_bus_watchdog_unit wrote the unit to /etc and the staged copy.
    assert any("brilliant-bus-watchdog.service" in p for (p, _d, _m) in shell.uploads)
    # enable_bus_watchdog issued the systemctl command.
    assert "systemctl enable --now brilliant-bus-watchdog" in shell.commands
    # Payload was present in /var at the bundled version → no redeploy, no restart.
    assert not any("bus_watchdog" in local for (local, _remote) in shell.dir_uploads)
    assert "systemctl restart brilliant-bus-watchdog" not in shell.commands

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_repair_skips_bus_watchdog_when_not_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When bus_watchdog is NOT in the selected components, repair must not touch it."""
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    shell = FakeShell(responses={panel_ops.INSPECT_COMMAND: agent_ok})
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True},
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # No bus watchdog commands or uploads must have run.
    assert "systemctl enable --now brilliant-bus-watchdog" not in shell.commands
    assert not any("bus-watchdog" in c or "bus_watchdog" in c for c in shell.commands)
    assert not any("brilliant-bus-watchdog" in p for (p, _d, _m) in shell.uploads)


# ---------------------------------------------------------------------------
# Watchdog release-version convergence (legacy layout: Update entity shipped app
# only, leaving the bus watchdog code at the previous release — 0.10.0 gap)
# ---------------------------------------------------------------------------

_AGENT_OK_INSPECT = RunResult(
    0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
)


def _bus_watchdog_entry_data() -> dict[str, Any]:
    return {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_BUS_WATCHDOG: True},
    }


def _bus_watchdog_shell(inspect_stdout: str) -> FakeShell:
    from custom_components.brilliant_mqtt import panel_ops

    return FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: _AGENT_OK_INSPECT,
            panel_ops.BUS_WATCHDOG_INSPECT_COMMAND: RunResult(0, inspect_stdout, ""),
        }
    )


async def _repair_with(hass: HomeAssistant, shell: FakeShell, entry_data: dict[str, Any]) -> None:
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()
    assert await hass.config_entries.async_unload(entry.entry_id)


def _assert_bus_watchdog_redeployed_and_restarted(shell: FakeShell) -> None:
    assert any(path.endswith("bus_watchdog.staging.tar.gz") for (path, _d, _m) in shell.uploads)
    assert ("/var/brilliant-mqtt/bus_watchdog/VERSION", b"0.2.0", 0o644) in shell.uploads
    assert "systemctl enable --now brilliant-bus-watchdog" in shell.commands
    assert "systemctl restart brilliant-bus-watchdog" in shell.commands
    # Restart only after the unit was re-laid and enabled (code + unit both fresh).
    assert shell.commands.index("systemctl restart brilliant-bus-watchdog") > shell.commands.index(
        "systemctl enable --now brilliant-bus-watchdog"
    )


@pytest.mark.allow_lingering_timers
async def test_repair_redeploys_bus_watchdog_on_version_skew(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """Code present but at an older release → redeploy the tree, stamp, restart."""
    shell = _bus_watchdog_shell("unit=1\nenabled=1\nactive=1\npayload=1\n0.1.0\n")
    await _repair_with(hass, shell, _bus_watchdog_entry_data())
    _assert_bus_watchdog_redeployed_and_restarted(shell)


@pytest.mark.allow_lingering_timers
async def test_repair_redeploys_bus_watchdog_without_version_marker(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """A legacy install (code present, no VERSION marker) converges on the first relay."""
    shell = _bus_watchdog_shell("unit=1\nenabled=1\nactive=1\npayload=1\n")
    await _repair_with(hass, shell, _bus_watchdog_entry_data())
    _assert_bus_watchdog_redeployed_and_restarted(shell)


async def _update_with(hass: HomeAssistant, shell: FakeShell, entry_data: dict[str, Any]) -> None:
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        manager = _entry_manager(entry)
        await manager.async_update_agent()
        await hass.async_block_till_done()
        assert manager._recovery_cancel is not None, "update must still arm recovery"
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_update_agent_converges_selected_bus_watchdog(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """The Update entity install ships the selected watchdogs with the bridge.

    Before this, async_update_agent deployed app+vendor only, so a fleet updated
    through the Update entity kept the previous release's bus watchdog — breaking
    the 0.10.0 "upgrade bridge + bus watchdog together" contract.
    """
    shell = _bus_watchdog_shell("unit=1\nenabled=1\nactive=1\npayload=1\n0.1.0\n")
    await _update_with(hass, shell, _bus_watchdog_entry_data())
    _assert_bus_watchdog_redeployed_and_restarted(shell)
    # Watchdog converged BEFORE the bridge restart so both come up on the new release.
    assert shell.commands.index("systemctl restart brilliant-bus-watchdog") < shell.commands.index(
        "systemctl restart brilliant-mqtt"
    )


@pytest.mark.allow_lingering_timers
@pytest.mark.parametrize("operation", ["repair", "update"])
@pytest.mark.parametrize("component", [COMPONENT_BUS_WATCHDOG, COMPONENT_WIFI_WATCHDOG])
async def test_equal_watchdog_code_with_older_version_needs_no_restart(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
    operation: str,
    component: str,
) -> None:
    from tests.test_panel_ops import _encoded_file

    if component == COMPONENT_BUS_WATCHDOG:
        inspect = panel_ops.BUS_WATCHDOG_INSPECT_COMMAND
        paths = (PANEL_BUS_WATCHDOG_UNIT_FILE, panel_ops._BUS_WATCHDOG_STAGED_UNIT)
    else:
        inspect = panel_ops.WIFI_WATCHDOG_INSPECT_COMMAND
        paths = (PANEL_WIFI_WATCHDOG_UNIT_FILE, panel_ops._WATCHDOG_STAGED_UNIT)
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: _AGENT_OK_INSPECT,
            inspect: RunResult(0, "unit=1\nenabled=1\nactive=1\npayload=1\n0.1.0\n", ""),
        }
    )
    for path in paths:
        probe = panel_ops._file_probe_command(path, panel_ops.MAX_SNAPSHOT_FILE_BYTES)
        shell.responses[probe] = _encoded_file(b"incumbent unit\n", 0o644)
    candidate = await panel_ops.candidate_identities(str(payload_dir))
    shell.release_identities[component] = {
        **candidate[component].as_dict(),
        "version": "0.1.0",
        "layout": "legacy_fixed",
    }
    data = {**ENTRY_DATA, CONF_COMPONENTS: {COMPONENT_BRIDGE: True, component: True}}
    run = _repair_with if operation == "repair" else _update_with
    await run(hass, shell, data)

    service = "brilliant-" + component.replace("_", "-")
    assert inspect in shell.commands
    assert not any(path.endswith(f"{component}.staging.tar.gz") for path, _, _ in shell.uploads)
    assert f"systemctl enable --now {service}" in shell.commands
    assert f"systemctl restart {service}" not in shell.commands


@pytest.mark.allow_lingering_timers
async def test_update_agent_leaves_matching_bus_watchdog_alone(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    shell = _bus_watchdog_shell("unit=1\nenabled=1\nactive=1\npayload=1\n0.2.0\n")
    await _update_with(hass, shell, _bus_watchdog_entry_data())
    assert not any("bus_watchdog" in local for (local, _remote) in shell.dir_uploads)
    assert "systemctl restart brilliant-bus-watchdog" not in shell.commands
    # The unit is still re-laid + enabled (OTA hygiene), as the repair path does.
    assert "systemctl enable --now brilliant-bus-watchdog" in shell.commands


@pytest.mark.allow_lingering_timers
async def test_update_agent_skips_bus_watchdog_when_not_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    shell = _bus_watchdog_shell("unit=1\nenabled=1\nactive=1\npayload=1\n0.1.0\n")
    await _update_with(hass, shell, {**ENTRY_DATA, CONF_COMPONENTS: {COMPONENT_BRIDGE: True}})
    # The bridge publisher embeds the shared manifest, which names every component.
    (publish,) = shell.bridge_publications
    operations = [c for c in shell.commands if c != publish]
    operations.extend(path for path, _, _ in shell.uploads + shell.identity_uploads)
    assert not any("bus-watchdog" in c or "bus_watchdog" in c for c in operations)
    assert not any("bus_watchdog" in local for (local, _remote) in shell.dir_uploads)


@pytest.mark.allow_lingering_timers
async def test_update_agent_survives_bus_watchdog_relay_failure(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A watchdog relay failure is logged and swallowed — the bridge update proceeds."""
    from custom_components.brilliant_mqtt import panel_ops

    shell = _bus_watchdog_shell("unit=1\nenabled=1\nactive=1\npayload=1\n0.1.0\n")
    shell.responses[panel_ops._bus_watchdog_swap_command()] = RunResult(1, "", "mv failed\n")
    await _update_with(hass, shell, _bus_watchdog_entry_data())
    assert "systemctl restart brilliant-mqtt" in shell.commands
    assert "bus watchdog update failed" in caplog.text


class _RelayVersionAwareShell(FakeShell):
    """Inspect reports the version from the VERSION marker upload, when stamped.

    Models the guest-bath 0.10.1 failure: the first relay attempt deployed the
    new code and stamped the VERSION marker but died at the restart, so a later
    converge must NOT skip the restart as "already converged".
    """

    async def run(self, command: str) -> RunResult:
        result = await super().run(command)
        if command == panel_ops.BUS_WATCHDOG_INSPECT_COMMAND:
            stamped = next(
                (
                    data.decode()
                    for path, data, _m in self.uploads
                    # The bridge stamps /var/brilliant-mqtt/VERSION too — only
                    # the watchdog's own marker says anything about its code.
                    if path.endswith("bus_watchdog/VERSION")
                ),
                None,
            )
            if stamped:
                result = RunResult(
                    result.exit_status,
                    result.stdout.rstrip("\n")[: -len("0.1.0")] + stamped + "\n",
                    result.stderr,
                )
        return result


class _FirstRestartRefused(_RelayVersionAwareShell):
    """An explicit failure is not a lost acknowledgement."""

    async def run(self, command: str) -> RunResult:
        result = await super().run(command)
        if (
            command == "systemctl restart brilliant-bus-watchdog"
            and self.commands.count(command) == 1
        ):
            return RunResult(1, "", "restart refused")
        return result


@pytest.mark.allow_lingering_timers
async def test_update_agent_recovers_watchdog_relay_on_retry(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Retry a refused restart, not a successful swap or an uncertain transfer."""
    shell = _FirstRestartRefused(
        responses={
            panel_ops.BUS_WATCHDOG_INSPECT_COMMAND: RunResult(
                0, "unit=1\nenabled=1\nactive=1\npayload=1\n0.1.0\n", ""
            )
        }
    )
    await _update_with(hass, shell, _bus_watchdog_entry_data())
    assert sum(path.endswith("bus_watchdog.staging.tar.gz") for path, _, _ in shell.uploads) == 1
    assert shell.commands.count("systemctl restart brilliant-bus-watchdog") == 2
    assert "bus watchdog update failed" not in caplog.text
    assert "systemctl restart brilliant-mqtt" in shell.commands


@pytest.mark.allow_lingering_timers
async def test_update_agent_force_restarts_watchdog_when_converged_but_failed(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Both relay attempts fail AFTER the swap+VERSION stamp: force-restart anyway.

    Regression for the guest-bath 0.10.1 install: the relay failed at the
    restart step twice (inspect says "0.1.0" while running), and without the
    forced restart the process keeps running the old code while the marker
    claims 0.10.1.
    """
    shell = _RelayVersionAwareShell(
        responses={
            panel_ops.BUS_WATCHDOG_INSPECT_COMMAND: RunResult(
                0, "unit=1\nenabled=1\nactive=1\npayload=1\n0.1.0\n", ""
            ),
            "systemctl restart brilliant-bus-watchdog": RunResult(1, "", "restart refused"),
        },
    )
    await _update_with(hass, shell, _bus_watchdog_entry_data())
    # attempt 1 + attempt 2 + forced restart after the final
    # inspect saw the live VERSION marker
    assert shell.commands.count("systemctl restart brilliant-bus-watchdog") == 3
    assert "bus watchdog update failed" in caplog.text
    assert "systemctl restart brilliant-mqtt" in shell.commands


# ---------------------------------------------------------------------------
# Wi-Fi watchdog staged-copy refresh re-lay (same OTA gap, the non-outage path)
# ---------------------------------------------------------------------------


@pytest.mark.allow_lingering_timers
async def test_refresh_staged_copies_relays_wifi_watchdog_unit_when_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When wifi_watchdog is selected, a staged-copy refresh re-lays its unit."""
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    # Watchdog code lives in /var (OTA-persistent); /etc unit wiped by OTA.
    wd_payload_ok = RunResult(0, "unit=0\nenabled=0\nactive=0\npayload=1\n0.2.0\n", "")
    shell = FakeShell(responses={panel_ops.WIFI_WATCHDOG_INSPECT_COMMAND: wd_payload_ok})
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_WIFI_WATCHDOG: True},
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v1"}'
        )
        await hass.async_block_till_done()
        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v2"}'
        )
        await hass.async_block_till_done(wait_background_tasks=True)

    # ensure_wifi_watchdog_unit wrote the unit to /etc and the staged copy.
    assert any("brilliant-wifi-watchdog.service" in p for (p, _d, _m) in shell.uploads)
    # enable_wifi_watchdog issued the systemctl command.
    assert "systemctl enable --now brilliant-wifi-watchdog" in shell.commands
    # Payload was present in /var → no redeploy of the watchdog code tree.
    assert not any("wifi_watchdog" in local for (local, _remote) in shell.dir_uploads)

    assert await hass.config_entries.async_unload(entry.entry_id)


# ---------------------------------------------------------------------------
# Bus watchdog staged-copy refresh re-lay (same OTA gap, the non-outage path)
# ---------------------------------------------------------------------------


@pytest.mark.allow_lingering_timers
async def test_refresh_staged_copies_relays_bus_watchdog_unit_when_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When bus_watchdog is selected, a post-OTA staged-copy refresh re-lays its unit.

    _refresh_staged_copies runs on every firmware-change sighting (the bridge stayed up
    through the OTA), not just after an outage — so the bus watchdog's unit must be
    re-laid there too, since the same OTA wipes /etc/systemd/system/ for it as well.
    """
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    # Watchdog code lives in /var (OTA-persistent); /etc unit wiped by OTA.
    bwd_payload_ok = RunResult(0, "unit=0\nenabled=0\nactive=0\npayload=1\n0.2.0\n", "")
    shell = FakeShell(responses={panel_ops.BUS_WATCHDOG_INSPECT_COMMAND: bwd_payload_ok})
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_BUS_WATCHDOG: True},
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v1"}'
        )
        await hass.async_block_till_done()
        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v2"}'
        )
        # I3: _refresh_staged_copies runs via entry.async_create_background_task; the plain
        # async_block_till_done() does NOT await background tasks — wait_background_tasks=True
        # makes the SSH assertions below stable (see the bridge staged-copy test above).
        await hass.async_block_till_done(wait_background_tasks=True)

    # ensure_bus_watchdog_unit wrote the unit to /etc and the staged copy.
    assert any("brilliant-bus-watchdog.service" in p for (p, _d, _m) in shell.uploads)
    # enable_bus_watchdog issued the systemctl command.
    assert "systemctl enable --now brilliant-bus-watchdog" in shell.commands
    # Payload was present in /var at the bundled version → no redeploy, no restart.
    assert not any("bus_watchdog" in local for (local, _remote) in shell.dir_uploads)
    assert "systemctl restart brilliant-bus-watchdog" not in shell.commands

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_refresh_staged_copies_skips_bus_watchdog_when_not_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When bus_watchdog is NOT selected, a staged-copy refresh must not touch it."""
    shell = FakeShell()
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True},
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v1"}'
        )
        await hass.async_block_till_done()
        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v2"}'
        )
        await hass.async_block_till_done(wait_background_tasks=True)

    # No bus watchdog commands or uploads must have run.
    assert "systemctl enable --now brilliant-bus-watchdog" not in shell.commands
    assert not any("bus-watchdog" in c or "bus_watchdog" in c for c in shell.commands)
    assert not any("brilliant-bus-watchdog" in p for (p, _d, _m) in shell.uploads)

    assert await hass.config_entries.async_unload(entry.entry_id)

    assert await hass.config_entries.async_unload(entry.entry_id)


# ---------------------------------------------------------------------------
# Hue CA recovery hook repair re-lay (the OTA-survival defect: /etc AND /data are
# wiped by the OTA the hook exists to recover from — the units must be re-laid).
# ---------------------------------------------------------------------------

_HUE_CA_CERT_PEM = ca_pem("legacy-hue")


def _write_hue_ca_units(payload_dir: Path) -> None:
    (payload_dir / "brilliant-hue-ca.service").write_text("[Unit]\nDescription=test hue-ca unit\n")
    (payload_dir / "brilliant-hue-ca.timer").write_text("[Unit]\nDescription=test hue-ca timer\n")


@pytest.mark.allow_lingering_timers
async def test_repair_relays_hue_ca_units_when_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When hue_ca is selected, async_repair re-lays its units and re-enables the timer.

    OTA wipes /etc/systemd/system/ (dropping the units) AND /data (the pinned Hue CA
    bundle the hook itself recovers) — but the code and the previously-written CA
    both live under /var and survive. The repair must call ensure_hue_ca_units +
    enable_hue_ca so the hook keeps re-appending the CA across OTAs, WITHOUT
    redeploying the code+CA (payload already present).
    """
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    _write_hue_ca_units(payload_dir)
    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    hue_ca_payload_ok = RunResult(0, "payload=1\n", "")
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_ok,
            panel_ops.HUE_CA_INSPECT_COMMAND: hue_ca_payload_ok,
        }
    )
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_HUE_CA: True},
        CONF_HUE_CA_CERT: _HUE_CA_CERT_PEM,
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # ensure_hue_ca_units wrote both units to /etc and the staged copies.
    etc_uploads = [p for (p, _d, _m) in shell.uploads]
    assert "/etc/systemd/system/brilliant-hue-ca.service" in etc_uploads
    assert "/etc/systemd/system/brilliant-hue-ca.timer" in etc_uploads
    # enable_hue_ca enabled the TIMER (not the oneshot service).
    assert "systemctl enable --now brilliant-hue-ca.timer" in shell.commands
    # Payload was present in /var → no redeploy of the hue-ca code tree or the CA.
    assert not any("hue_ca" in local for (local, _remote) in shell.dir_uploads)

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_repair_redeploys_hue_ca_code_and_cert_when_payload_absent(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When the hue-ca /var payload was also lost, repair redeploys the code+CA.

    Mirrors the bridge's own "code-less panel" bootstrap: deploy_hue_ca re-uploads
    the code tree and re-writes the CA (only after a successful code swap), then the
    units are still re-laid and the timer re-enabled.
    """
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    _write_hue_ca_units(payload_dir)
    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    hue_ca_payload_absent = RunResult(0, "payload=0\n", "")
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_ok,
            panel_ops.HUE_CA_INSPECT_COMMAND: hue_ca_payload_absent,
        }
    )
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_HUE_CA: True},
        CONF_HUE_CA_CERT: _HUE_CA_CERT_PEM,
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # deploy_hue_ca uploaded the code tree AND wrote the CA (after the swap).
    # The relay strips the PEM before writing it (mirroring _hue_ca_install), hence
    # .strip() here too.
    assert any("hue_ca" in local for (local, _remote) in shell.dir_uploads)
    assert (
        PANEL_HUE_CA_CERT_FILE,
        _HUE_CA_CERT_PEM.strip().encode(),
        0o644,
    ) in shell.uploads
    # The units are still re-laid and the timer re-enabled.
    etc_uploads = [p for (p, _d, _m) in shell.uploads]
    assert "/etc/systemd/system/brilliant-hue-ca.service" in etc_uploads
    assert "/etc/systemd/system/brilliant-hue-ca.timer" in etc_uploads
    assert "systemctl enable --now brilliant-hue-ca.timer" in shell.commands

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_repair_skips_hue_ca_relay_when_payload_absent_and_no_ca_configured(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """No CA configured + code also absent: skip the whole relay, never redeploy.

    Redeploying with an empty CA would overwrite whatever CA the panel already has
    with nothing useful, and enabling the timer with no code present would just fail
    every run — so the relay must skip entirely (matching _hue_ca_install's own
    empty-CA guard) rather than attempt a broken partial repair.
    """
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    _write_hue_ca_units(payload_dir)
    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    hue_ca_payload_absent = RunResult(0, "payload=0\n", "")
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_ok,
            panel_ops.HUE_CA_INSPECT_COMMAND: hue_ca_payload_absent,
        }
    )
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_HUE_CA: True},
        CONF_HUE_CA_CERT: "",
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # No redeploy, no unit re-lay, no enable — the relay was skipped entirely.
    assert not any("hue_ca" in local for (local, _remote) in shell.dir_uploads)
    assert not any("brilliant-hue-ca" in p for (p, _d, _m) in shell.uploads)
    assert "systemctl enable --now brilliant-hue-ca.timer" not in shell.commands

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_repair_skips_hue_ca_when_not_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When hue_ca is NOT in the selected components, repair must not touch it."""
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    shell = FakeShell(responses={panel_ops.INSPECT_COMMAND: agent_ok})
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True},
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    # No hue-ca commands or uploads must have run.
    assert "systemctl enable --now brilliant-hue-ca.timer" not in shell.commands
    assert not any("hue-ca" in c or "hue_ca" in c for c in shell.commands)
    assert not any("brilliant-hue-ca" in p for (p, _d, _m) in shell.uploads)

    assert await hass.config_entries.async_unload(entry.entry_id)


# ---------------------------------------------------------------------------
# Hue CA recovery hook staged-copy refresh re-lay (same OTA gap, non-outage path)
# ---------------------------------------------------------------------------


@pytest.mark.allow_lingering_timers
async def test_refresh_staged_copies_relays_hue_ca_units_when_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When hue_ca is selected, a post-OTA staged-copy refresh re-lays its units.

    _refresh_staged_copies runs on every firmware-change sighting (the bridge stayed
    up through the OTA), not just after an outage — so the hue-ca hook's units must
    be re-laid there too, since the same OTA wipes /etc/systemd/system/ for it (and
    /data, which the hook itself recovers).
    """
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    _write_hue_ca_units(payload_dir)
    hue_ca_payload_ok = RunResult(0, "payload=1\n", "")
    shell = FakeShell(responses={panel_ops.HUE_CA_INSPECT_COMMAND: hue_ca_payload_ok})
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_HUE_CA: True},
        CONF_HUE_CA_CERT: _HUE_CA_CERT_PEM,
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v1"}'
        )
        await hass.async_block_till_done()
        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v2"}'
        )
        await hass.async_block_till_done(wait_background_tasks=True)

    etc_uploads = [p for (p, _d, _m) in shell.uploads]
    assert "/etc/systemd/system/brilliant-hue-ca.service" in etc_uploads
    assert "/etc/systemd/system/brilliant-hue-ca.timer" in etc_uploads
    assert "systemctl enable --now brilliant-hue-ca.timer" in shell.commands
    assert not any("hue_ca" in local for (local, _remote) in shell.dir_uploads)

    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_refresh_staged_copies_skips_hue_ca_when_not_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    """When hue_ca is NOT selected, a staged-copy refresh must not touch it."""
    shell = FakeShell()
    entry_data = {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True},
    }
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v1"}'
        )
        await hass.async_block_till_done()
        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v2"}'
        )
        await hass.async_block_till_done(wait_background_tasks=True)

    assert "systemctl enable --now brilliant-hue-ca.timer" not in shell.commands
    assert not any("hue-ca" in c or "hue_ca" in c for c in shell.commands)
    assert not any("brilliant-hue-ca" in p for (p, _d, _m) in shell.uploads)

    assert await hass.config_entries.async_unload(entry.entry_id)


# ---------------------------------------------------------------------------
# HA mirror retirement on every management path
# ---------------------------------------------------------------------------


def _ha_mirror_entry_data() -> dict[str, Any]:
    return {
        **ENTRY_DATA,
        CONF_COMPONENTS: {COMPONENT_BRIDGE: True, COMPONENT_HA_MIRROR: True},
        CONF_HA_MIRROR_WS_URL: "ws://homeassistant.local:8123/api/websocket",
        CONF_HA_MIRROR_TOKEN: "mirror-secret",
        CONF_HA_MIRROR_LEADER_PRIORITY: 4,
        CONF_HA_MIRROR_LABEL: "downstairs",
    }


@pytest.mark.allow_lingering_timers
async def test_repair_retires_ha_mirror_when_legacy_data_exists(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    shell = _SequencedMirrorInspectShell(
        [
            _mirror_inspect_result(installed=True),
            _mirror_inspect_result(installed=False),
            _mirror_inspect_result(installed=False),
            _mirror_inspect_result(installed=False),
        ]
    )
    shell.responses[panel_ops.INSPECT_COMMAND] = agent_ok
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(
            domain=DOMAIN, unique_id="office", data=_ha_mirror_entry_data(), version=2
        )
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        hass.config_entries.async_update_entry(
            entry,
            data={
                **entry.data,
                CONF_HA_MIRROR_LABEL: "entry-data-changed-after-manager-init",
            },
        )
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    assert "systemctl disable --now brilliant-ha-mirror 2>/dev/null || true" in shell.commands
    assert "systemctl enable --now brilliant-ha-mirror" not in shell.commands
    assert not any("ha_mirror" in local for (local, _remote) in shell.dir_uploads)
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_repair_skips_ha_mirror_when_not_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    shell = FakeShell(responses={panel_ops.INSPECT_COMMAND: agent_ok})
    entry_data = {**ENTRY_DATA, CONF_COMPONENTS: {COMPONENT_BRIDGE: True}}
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    assert "systemctl enable --now brilliant-ha-mirror" not in shell.commands
    assert not any("ha_mirror" in local for (local, _remote) in shell.dir_uploads)
    assert not any("brilliant-ha-mirror" in p for (p, _d, _m) in shell.uploads)
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_repair_ha_mirror_retirement_failure_does_not_fail_bridge_repair(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    from custom_components.brilliant_mqtt import panel_ops
    from custom_components.brilliant_mqtt.shell import RunResult

    agent_ok = RunResult(
        0, "unit=1\nenv=1\nenabled=1\nactive=1\nsunit=1\nsenv=1\npayload=1\n0.2.0\n", ""
    )
    shell = FakeShell(
        responses={
            panel_ops.INSPECT_COMMAND: agent_ok,
            f"rm -f {PANEL_HA_MIRROR_UNIT_FILE} {PANEL_HA_MIRROR_ENV_FILE}": RunResult(
                1, "", "denied"
            ),
        }
    )
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(
            domain=DOMAIN, unique_id="office", data=_ha_mirror_entry_data(), version=2
        )
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        await _entry_manager(entry).async_repair(trigger="button")
        await hass.async_block_till_done()

    assert "systemctl enable --now brilliant-ha-mirror" not in shell.commands
    assert _entry_manager(entry)._recovery_cancel is not None
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_refresh_staged_copies_retires_ha_mirror_when_legacy_data_exists(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    shell = _SequencedMirrorInspectShell(
        [
            _mirror_inspect_result(installed=True),
            _mirror_inspect_result(installed=False),
            _mirror_inspect_result(installed=False),
            _mirror_inspect_result(installed=False),
        ]
    )
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(
            domain=DOMAIN, unique_id="office", data=_ha_mirror_entry_data(), version=2
        )
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        hass.config_entries.async_update_entry(
            entry,
            data={
                **entry.data,
                CONF_HA_MIRROR_LABEL: "entry-data-changed-after-manager-init",
            },
        )
        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v1"}'
        )
        await hass.async_block_till_done()
        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v2"}'
        )
        await hass.async_block_till_done(wait_background_tasks=True)

    assert "systemctl disable --now brilliant-ha-mirror 2>/dev/null || true" in shell.commands
    assert "systemctl enable --now brilliant-ha-mirror" not in shell.commands
    assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.allow_lingering_timers
async def test_refresh_staged_copies_skips_ha_mirror_when_not_selected(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
    payload_dir: Path,
) -> None:
    shell = FakeShell()
    entry_data = {**ENTRY_DATA, CONF_COMPONENTS: {COMPONENT_BRIDGE: True}}
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=entry_data, version=2)
        entry.add_to_hass(hass)
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()
        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v1"}'
        )
        await hass.async_block_till_done()
        async_fire_mqtt_message(
            hass, "brilliant/office/bridge", '{"agent_version": "0.2.0", "panel_firmware": "v2"}'
        )
        await hass.async_block_till_done(wait_background_tasks=True)

    assert "systemctl enable --now brilliant-ha-mirror" not in shell.commands
    assert not any("ha_mirror" in local for (local, _remote) in shell.dir_uploads)
    assert not any("brilliant-ha-mirror" in p for (p, _d, _m) in shell.uploads)
    assert await hass.config_entries.async_unload(entry.entry_id)


def _retirement_entry(
    hass: HomeAssistant, *, enabled: bool = True
) -> tuple[MockConfigEntry, PanelManager]:
    data = {
        **_ha_mirror_entry_data(),
        CONF_HA_CONTROL_ENABLED: enabled,
        "unrelated": "keep",
    }
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=data, version=3)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    return entry, manager


def _mirror_state(*, installed: bool) -> Any:
    from custom_components.brilliant_mqtt import panel_ops

    return panel_ops.HaMirrorState(
        unit_present=installed,
        env_present=installed,
        enabled=installed,
        active=installed,
        staged_env_present=installed,
        payload_present=installed,
    )


def _mirror_inspect_result(*, installed: bool) -> RunResult:
    value = int(installed)
    return RunResult(
        0,
        f"unit={value}\nenv={value}\nenabled={value}\nactive={value}\n"
        f"senv={value}\npayload={value}\n",
        "",
    )


class _SequencedMirrorInspectShell(FakeShell):
    def __init__(self, results: list[RunResult]) -> None:
        super().__init__()
        self._mirror_results = list(results)

    async def run(self, command: str) -> RunResult:
        if command == panel_ops.HA_MIRROR_INSPECT_COMMAND:
            self._require_connected()
            self.commands.append(command)
            return self._mirror_results.pop(0)
        return await super().run(command)


class _CancellationSuppressingCloseShell(_SequencedMirrorInspectShell):
    def __init__(self, results: list[RunResult]) -> None:
        super().__init__(results)
        self.close_started = asyncio.Event()
        self.close_release = asyncio.Event()
        self.close_finished = asyncio.Event()
        self.close_count = 0

    async def close(self) -> None:
        self.close_count += 1
        self.close_started.set()
        while not self.close_release.is_set():
            try:
                await self.close_release.wait()
            except asyncio.CancelledError:
                continue
        self.connected = False
        self.close_finished.set()


_INVALID_MIRROR_PROOFS = {
    "nonzero": RunResult(1, _mirror_inspect_result(installed=False).stdout, "probe failed"),
    "missing": RunResult(0, "unit=0\nenv=0\nenabled=0\nactive=0\nsenv=0\n", ""),
    "duplicate": RunResult(
        0,
        "unit=0\nunit=0\nenv=0\nenabled=0\nactive=0\nsenv=0\npayload=0\n",
        "",
    ),
    "malformed": RunResult(
        0,
        "unit=0\nenv=0\nenabled=0\nactive=0\nsenv=0\npayload=no\n",
        "",
    ),
}


async def test_retirement_creates_repair_before_remove_and_deletes_after_second_proof(
    hass: HomeAssistant,
) -> None:
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt import panel_ops

    entry, manager = _retirement_entry(hass)
    issue_id = f"ha_mirror_retired_{entry.entry_id}"
    registry = ir.async_get(hass)
    shell = FakeShell()
    order: list[str] = []

    async def uninstall(used_shell: FakeShell) -> None:
        assert used_shell is shell
        assert registry.async_get_issue(DOMAIN, issue_id) is not None
        order.append("uninstall")

    inspect = AsyncMock(side_effect=[_mirror_state(installed=True), _mirror_state(installed=False)])
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch.object(panel_ops, "inspect_ha_mirror", inspect),
        patch.object(panel_ops, "uninstall_ha_mirror", side_effect=uninstall),
    ):
        assert await manager.async_retire_legacy_ha_mirror() is True

    assert order == ["uninstall"]
    assert inspect.await_count == 2
    assert registry.async_get_issue(DOMAIN, issue_id) is None
    assert shell.connected is False
    assert entry.data[CONF_COMPONENTS][COMPONENT_HA_MIRROR] is False
    assert CONF_HA_MIRROR_WS_URL not in entry.data
    assert CONF_HA_MIRROR_TOKEN not in entry.data
    assert CONF_HA_MIRROR_LEADER_PRIORITY not in entry.data
    assert entry.data[CONF_HA_MIRROR_LABEL] == "downstairs"
    assert entry.data["unrelated"] == "keep"


async def test_verified_retirement_keeps_legacy_credentials_while_control_disabled(
    hass: HomeAssistant,
) -> None:
    from custom_components.brilliant_mqtt import panel_ops

    entry, manager = _retirement_entry(hass, enabled=False)
    shell = FakeShell()
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch.object(
            panel_ops,
            "inspect_ha_mirror",
            new_callable=AsyncMock,
            side_effect=[_mirror_state(installed=True), _mirror_state(installed=False)],
        ),
        patch.object(panel_ops, "uninstall_ha_mirror", new_callable=AsyncMock),
    ):
        assert await manager.async_retire_legacy_ha_mirror() is True

    assert entry.data[CONF_HA_MIRROR_WS_URL] == "ws://homeassistant.local:8123/api/websocket"
    assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
    assert entry.data[CONF_HA_MIRROR_LEADER_PRIORITY] == 4


@pytest.mark.parametrize("failure", ["uninstall", "verification"])
async def test_retirement_failure_keeps_issue_and_credentials(
    hass: HomeAssistant, failure: str
) -> None:
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt import panel_ops

    entry, manager = _retirement_entry(hass)
    shell = FakeShell()
    issue_id = f"ha_mirror_retired_{entry.entry_id}"
    inspect_states = (
        [_mirror_state(installed=True)]
        if failure == "uninstall"
        else [_mirror_state(installed=True), _mirror_state(installed=True)]
    )
    uninstall_error = panel_ops.PanelOpError("secret-token must not be surfaced")
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch.object(
            panel_ops,
            "inspect_ha_mirror",
            new_callable=AsyncMock,
            side_effect=inspect_states,
        ),
        patch.object(
            panel_ops,
            "uninstall_ha_mirror",
            new_callable=AsyncMock,
            side_effect=uninstall_error if failure == "uninstall" else None,
        ),
    ):
        assert await manager.async_retire_legacy_ha_mirror() is False

    issue = ir.async_get(hass).async_get_issue(DOMAIN, issue_id)
    assert issue is not None
    assert issue.translation_key == "ha_mirror_retired"
    assert "responsiveness" in str(issue.translation_placeholders).lower()
    assert "secret-token" not in repr(issue)
    assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
    assert shell.connected is False


@pytest.mark.parametrize("phase", ["initial", "post_uninstall"])
@pytest.mark.parametrize("proof_name", list(_INVALID_MIRROR_PROOFS))
async def test_retirement_rejects_ambiguous_initial_and_post_uninstall_proof(
    hass: HomeAssistant, phase: str, proof_name: str
) -> None:
    from homeassistant.helpers import issue_registry as ir

    entry, manager = _retirement_entry(hass)
    invalid = _INVALID_MIRROR_PROOFS[proof_name]
    results = (
        [invalid, invalid]
        if phase == "initial"
        else [_mirror_inspect_result(installed=True), invalid]
    )
    shell = _SequencedMirrorInspectShell(results)
    issue_id = f"ha_mirror_retired_{entry.entry_id}"
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        assert await manager.async_retire_legacy_ha_mirror() is False

    assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id) is not None
    assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
    assert entry.data.get(DATA_HA_MIRROR_RETIRE_VERIFIED) is not True
    uninstall_command = "systemctl disable --now brilliant-ha-mirror 2>/dev/null || true"
    assert (uninstall_command in shell.commands) is (phase == "post_uninstall")


@pytest.mark.allow_lingering_timers
async def test_stale_verified_marker_reaudits_reappeared_mirror_during_setup(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
) -> None:
    from homeassistant.helpers import issue_registry as ir

    entry, manager = _retirement_entry(hass, enabled=False)
    hass.config_entries.async_update_entry(
        entry,
        data={
            **entry.data,
            CONF_COMPONENTS: {
                **entry.data[CONF_COMPONENTS],
                COMPONENT_HA_MIRROR: False,
            },
            DATA_HA_MIRROR_RETIRE_VERIFIED: True,
        },
    )
    shell = _SequencedMirrorInspectShell(
        [_mirror_inspect_result(installed=True), _mirror_inspect_result(installed=False)]
    )
    issue_id = f"ha_mirror_retired_{entry.entry_id}"
    removal_saw_issue = False

    original_run = shell.run

    async def run(command: str) -> RunResult:
        nonlocal removal_saw_issue
        if command.startswith("systemctl disable --now brilliant-ha-mirror"):
            removal_saw_issue = ir.async_get(hass).async_get_issue(DOMAIN, issue_id) is not None
        return await original_run(command)

    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch.object(shell, "run", side_effect=run),
    ):
        try:
            await manager.async_setup()
            assert shell.connect_count == 1
            assert removal_saw_issue is True
            assert entry.data[DATA_HA_MIRROR_RETIRE_VERIFIED] is True
            assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
            assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id) is None
        finally:
            await manager.async_shutdown()


@pytest.mark.allow_lingering_timers
async def test_verified_marker_absence_reaudit_clears_transient_issue(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
) -> None:
    from homeassistant.helpers import issue_registry as ir

    entry, manager = _retirement_entry(hass)
    data = {
        **entry.data,
        CONF_COMPONENTS: {
            **entry.data[CONF_COMPONENTS],
            COMPONENT_HA_MIRROR: False,
        },
        DATA_HA_MIRROR_RETIRE_VERIFIED: True,
    }
    for key in (
        CONF_HA_MIRROR_WS_URL,
        CONF_HA_MIRROR_TOKEN,
        CONF_HA_MIRROR_LEADER_PRIORITY,
    ):
        data.pop(key)
    hass.config_entries.async_update_entry(entry, data=data)
    shell = _SequencedMirrorInspectShell([_mirror_inspect_result(installed=False)])
    issue_id = f"ha_mirror_retired_{entry.entry_id}"

    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        try:
            await manager.async_setup()
            assert shell.connect_count == 1
            assert entry.data[DATA_HA_MIRROR_RETIRE_VERIFIED] is True
            assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id) is None
        finally:
            await manager.async_shutdown()


async def test_retirement_hanging_close_is_bounded_and_never_finalizes_early(
    hass: HomeAssistant,
) -> None:
    from homeassistant.helpers import issue_registry as ir

    entry, manager = _retirement_entry(hass)
    shell = _CancellationSuppressingCloseShell(
        [_mirror_inspect_result(installed=True), _mirror_inspect_result(installed=False)]
    )
    issue_id = f"ha_mirror_retired_{entry.entry_id}"
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch(
            "custom_components.brilliant_mqtt.manager._SHELL_CLOSE_TIMEOUT_SECONDS",
            0.01,
            create=True,
        ),
        patch(
            "custom_components.brilliant_mqtt.manager._LEGACY_RETIRE_TIMEOUT_SECONDS",
            0.01,
        ),
    ):
        retirement = asyncio.create_task(manager.async_retire_legacy_ha_mirror())
        done, _pending = await asyncio.wait({retirement}, timeout=0.2)
        try:
            assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
            assert entry.data.get(DATA_HA_MIRROR_RETIRE_VERIFIED) is not True
            assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id) is not None
            assert retirement in done
            assert retirement.result() is False
            assert shell.close_count == 1
        finally:
            shell.close_release.set()
            if not retirement.done():
                retirement.cancel()
            await asyncio.wait({retirement}, timeout=0.5)
            await asyncio.wait_for(shell.close_finished.wait(), timeout=0.5)


async def test_retirement_lock_wait_is_inside_total_deadline_and_never_touches_panel(
    hass: HomeAssistant,
) -> None:
    from homeassistant.helpers import issue_registry as ir

    entry, manager = _retirement_entry(hass)
    before = dict(entry.data)
    issue_id = f"ha_mirror_retired_{entry.entry_id}"
    await manager._ssh_lock.acquire()

    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell") as shell_constructor,
        patch.object(panel_ops, "inspect_ha_mirror", new_callable=AsyncMock) as inspect,
        patch.object(panel_ops, "uninstall_ha_mirror", new_callable=AsyncMock) as uninstall,
        patch(
            "custom_components.brilliant_mqtt.manager._LEGACY_RETIRE_TIMEOUT_SECONDS",
            0.01,
        ),
    ):
        retirement = asyncio.create_task(manager.async_retire_legacy_ha_mirror())
        done, _pending = await asyncio.wait({retirement}, timeout=0.2)
        try:
            assert retirement in done
            assert retirement.result() is False
            shell_constructor.assert_not_called()
            inspect.assert_not_awaited()
            uninstall.assert_not_awaited()
            assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id) is not None
            assert entry.data == before
            assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
            assert entry.data.get(DATA_HA_MIRROR_RETIRE_VERIFIED) is not True
        finally:
            if not retirement.done():
                retirement.cancel()
            manager._ssh_lock.release()
            await asyncio.wait({retirement}, timeout=0.5)


@pytest.mark.allow_lingering_timers
async def test_offline_retirement_keeps_integration_loaded_and_sanitized_issue(
    hass: HomeAssistant,
    mqtt_mock: MqttMockHAClient,
) -> None:
    from homeassistant.config_entries import ConfigEntryState
    from homeassistant.helpers import issue_registry as ir

    entry, _manager = _retirement_entry(hass)
    shell = FakeShell(connect_error=OSError("mirror-secret unreachable"))
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell):
        assert await hass.config_entries.async_setup(entry.entry_id)
        await hass.async_block_till_done()

    assert entry.state is ConfigEntryState.LOADED
    issue = ir.async_get(hass).async_get_issue(DOMAIN, f"ha_mirror_retired_{entry.entry_id}")
    assert issue is not None
    assert "mirror-secret" not in repr(issue)
    assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
    assert shell.connected is False
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_retirement_cancellation_closes_shell_and_keeps_issue_and_secret(
    hass: HomeAssistant,
) -> None:
    from homeassistant.helpers import issue_registry as ir

    from custom_components.brilliant_mqtt import panel_ops

    entry, manager = _retirement_entry(hass)
    shell = FakeShell()
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch.object(
            panel_ops,
            "inspect_ha_mirror",
            new_callable=AsyncMock,
            return_value=_mirror_state(installed=True),
        ),
        patch.object(
            panel_ops,
            "uninstall_ha_mirror",
            new_callable=AsyncMock,
            side_effect=asyncio.CancelledError,
        ),
        pytest.raises(asyncio.CancelledError),
    ):
        await manager.async_retire_legacy_ha_mirror()

    assert shell.connected is False
    assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
    assert (
        ir.async_get(hass).async_get_issue(DOMAIN, f"ha_mirror_retired_{entry.entry_id}")
        is not None
    )


async def test_retirement_is_idempotent_after_enabled_verified_cleanup(
    hass: HomeAssistant,
) -> None:
    from custom_components.brilliant_mqtt import panel_ops

    _entry, manager = _retirement_entry(hass)
    shell = FakeShell()
    inspect = AsyncMock(side_effect=[_mirror_state(installed=True), _mirror_state(installed=False)])
    uninstall = AsyncMock()
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch.object(panel_ops, "inspect_ha_mirror", inspect),
        patch.object(panel_ops, "uninstall_ha_mirror", uninstall),
    ):
        assert await manager.async_retire_legacy_ha_mirror() is True
        assert await manager.async_retire_legacy_ha_mirror() is True

    assert shell.connect_count == 1
    assert inspect.await_count == 2
    assert uninstall.await_count == 1


@pytest.mark.parametrize("path", ["repair", "update", "refresh"])
async def test_every_management_path_converges_on_retirement_helper(
    hass: HomeAssistant, payload_dir: Path, path: str
) -> None:
    entry = MockConfigEntry(domain=DOMAIN, unique_id="office", data=ENTRY_DATA)
    entry.add_to_hass(hass)
    manager = _legacy_manager(hass, entry)
    shell = FakeShell()
    retire = AsyncMock(return_value=True)
    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch.object(manager, "_async_retire_legacy_ha_mirror_on_shell", retire),
    ):
        if path == "repair":
            await manager.async_repair(trigger="button")
        elif path == "update":
            await manager.async_update_agent()
        else:
            await manager._refresh_staged_copies()
    if path == "update":
        retire.assert_awaited_once()
        assert retire.await_args is not None and retire.await_args.args[0]._shell is shell
    else:
        retire.assert_awaited_once_with(shell)
    assert "systemctl enable --now brilliant-ha-mirror" not in shell.commands
    await manager.async_shutdown()


async def _run_management_path(manager: PanelManager, path: str) -> None:
    if path == "repair":
        await manager.async_repair(trigger="button")
    elif path == "update":
        await manager.async_update_agent()
    else:
        await manager._refresh_staged_copies()


@pytest.mark.allow_lingering_timers
@pytest.mark.parametrize("path", ["repair", "update", "refresh"])
async def test_management_retirement_finalizes_after_successful_close(
    hass: HomeAssistant, payload_dir: Path, path: str
) -> None:
    from homeassistant.helpers import issue_registry as ir

    entry, manager = _retirement_entry(hass)
    shell = FakeShell()
    issue_id = f"ha_mirror_retired_{entry.entry_id}"
    manager._create_ha_mirror_retirement_issue()
    retire = AsyncMock(return_value=True)

    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch.object(manager, "_async_retire_legacy_ha_mirror_on_shell", retire),
    ):
        try:
            await _run_management_path(manager, path)
        finally:
            await manager.async_shutdown()

    if path == "update":
        retire.assert_awaited_once()
        assert retire.await_args is not None and retire.await_args.args[0]._shell is shell
    else:
        retire.assert_awaited_once_with(shell)
    assert entry.data[DATA_HA_MIRROR_RETIRE_VERIFIED] is True
    assert CONF_HA_MIRROR_TOKEN not in entry.data
    assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id) is None


@pytest.mark.allow_lingering_timers
@pytest.mark.parametrize("path", ["repair", "update", "refresh"])
async def test_management_retirement_hanging_close_is_bounded_and_not_finalized(
    hass: HomeAssistant, payload_dir: Path, path: str
) -> None:
    from homeassistant.helpers import issue_registry as ir

    entry, manager = _retirement_entry(hass)
    shell = _CancellationSuppressingCloseShell([])
    issue_id = f"ha_mirror_retired_{entry.entry_id}"
    manager._create_ha_mirror_retirement_issue()
    retire = AsyncMock(return_value=True)

    with (
        patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", return_value=shell),
        patch.object(manager, "_async_retire_legacy_ha_mirror_on_shell", retire),
        patch(
            "custom_components.brilliant_mqtt.manager._SHELL_CLOSE_TIMEOUT_SECONDS",
            0.01,
        ),
    ):
        operation = asyncio.create_task(_run_management_path(manager, path))
        # Measure the close bound independently of durable state and hashing.
        await asyncio.wait_for(shell.close_started.wait(), timeout=5)
        done, _pending = await asyncio.wait({operation}, timeout=0.2)
        try:
            assert operation in done
            operation.result()
            assert shell.close_count == 1
            assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
            assert entry.data.get(DATA_HA_MIRROR_RETIRE_VERIFIED) is not True
            assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id) is not None
        finally:
            shell.close_release.set()
            if not operation.done():
                operation.cancel()
            await asyncio.wait({operation}, timeout=0.5)
            await asyncio.wait_for(shell.close_finished.wait(), timeout=0.5)
            await manager.async_shutdown()

    assert entry.data[CONF_HA_MIRROR_TOKEN] == "mirror-secret"
    assert entry.data.get(DATA_HA_MIRROR_RETIRE_VERIFIED) is not True
    assert ir.async_get(hass).async_get_issue(DOMAIN, issue_id) is not None


def test_snapshot_probe_summary_exposes_only_safe_retry_guidance() -> None:
    from custom_components.brilliant_mqtt.manager import _safe_failure_summary
    from custom_components.brilliant_mqtt.panel_ops import PanelOpError

    summary = _safe_failure_summary(
        "update failed", PanelOpError("snapshot_probe_failed: SECRET stderr and host")
    )
    assert "snapshot_probe_failed" in summary
    assert "retry" in summary
    assert "SECRET" not in summary


# ---------------------------------------------------------------------------
# Fleet Hue CA default (homelab-kuvu): panels added through the fleet Add-panel
# flow start with empty feature overrides and must inherit the fleet's Hue CA.
# ---------------------------------------------------------------------------

_FLEET_HUE_CA = ca_pem("fleet-hue")
_PANEL_HUE_CA = ca_pem("panel-hue")


async def test_new_fleet_panel_enables_hue_ca_with_the_fleet_default_ca(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """A freshly added panel (empty overrides) installs hue-ca with the fleet CA."""
    _write_hue_ca_units(payload_dir)
    entry, manager = _fleet_panel_manager(
        hass,
        feature_overrides={},
        fleet_overrides={CONF_HUE_CA_CERT: _FLEET_HUE_CA},
    )
    shell = FakeShell()

    with patch.object(manager, "_shell", return_value=shell):
        await manager.async_install_component(COMPONENT_HUE_CA)

    assert (
        PANEL_HUE_CA_CERT_FILE,
        _FLEET_HUE_CA.strip().encode(),
        0o644,
    ) in shell.uploads
    assert "systemctl enable --now brilliant-hue-ca.timer" in shell.commands
    stored = entry.subentries["panel-office"].data
    assert stored[CONF_COMPONENTS][COMPONENT_HUE_CA] is True
    # The fleet default is resolved at use time, never copied into the panel.
    assert CONF_HUE_CA_CERT not in stored[CONF_FEATURE_OVERRIDES]


@pytest.mark.parametrize("blank_override", [None, "", "  \n"])
def test_hue_ca_install_data_inherits_fleet_default_when_override_blank(
    hass: HomeAssistant,
    blank_override: str | None,
) -> None:
    """An absent or blank panel override inherits the fleet Hue CA default."""
    overrides = {} if blank_override is None else {CONF_HUE_CA_CERT: blank_override}
    _entry, manager = _fleet_panel_manager(
        hass,
        feature_overrides=overrides,
        fleet_overrides={CONF_HUE_CA_CERT: _FLEET_HUE_CA},
    )

    assert manager._component_install_data(COMPONENT_HUE_CA) == {
        CONF_PANEL: "office",
        CONF_HUE_CA_CERT: _FLEET_HUE_CA,
    }


def test_explicit_panel_hue_ca_override_beats_the_fleet_default(
    hass: HomeAssistant,
) -> None:
    """Existing panels with an explicit Hue CA override keep using it."""
    _entry, manager = _fleet_panel_manager(
        hass,
        feature_overrides={CONF_HUE_CA_CERT: _PANEL_HUE_CA},
        fleet_overrides={CONF_HUE_CA_CERT: _FLEET_HUE_CA},
    )

    assert manager._component_install_data(COMPONENT_HUE_CA)[CONF_HUE_CA_CERT] == _PANEL_HUE_CA


def test_fleet_hue_ca_default_change_propagates_to_live_managers(
    hass: HomeAssistant,
) -> None:
    """A rotated fleet default reaches inheriting panels with no per-panel edit."""
    entry, manager = _fleet_panel_manager(
        hass,
        fleet_overrides={CONF_HUE_CA_CERT: _FLEET_HUE_CA},
    )
    rotated = ca_pem("rotated-hue")
    hass.config_entries.async_update_entry(
        entry,
        data={**entry.data, CONF_HUE_CA_CERT: rotated},
    )

    manager.update_config(manager.store, FleetConfig.from_entry(entry))

    assert manager._component_install_data(COMPONENT_HUE_CA)[CONF_HUE_CA_CERT] == rotated


async def test_enabling_hue_ca_without_any_ca_fails_with_specific_error(
    hass: HomeAssistant,
) -> None:
    """No override and no fleet default: a translated, actionable error, no SSH."""
    from homeassistant.helpers import issue_registry as ir

    entry, manager = _fleet_panel_manager(hass, feature_overrides={})
    shell = FakeShell()

    with (
        patch.object(manager, "_shell", return_value=shell),
        pytest.raises(HomeAssistantError) as raised,
    ):
        await manager.async_install_component(COMPONENT_HUE_CA)

    assert raised.value.translation_domain == DOMAIN
    assert raised.value.translation_key == "hue_ca_cert_missing"
    assert raised.value.translation_placeholders == {"panel": "office"}
    assert shell.connect_count == 0
    assert COMPONENT_HUE_CA not in entry.subentries["panel-office"].data[CONF_COMPONENTS]
    assert (
        ir.async_get(hass).async_get_issue(DOMAIN, manager._component_issue_id(COMPONENT_HUE_CA))
        is None
    )


async def test_hue_ca_switch_surfaces_missing_ca_error_not_generic_failure(
    hass: HomeAssistant,
) -> None:
    """The Hue CA switch reports where to set the CA instead of a generic failure."""
    from custom_components.brilliant_mqtt.switch import HueCaSwitch

    _entry, manager = _fleet_panel_manager(hass, feature_overrides={})

    with (
        patch.object(manager, "_shell", return_value=FakeShell()),
        pytest.raises(HomeAssistantError) as raised,
    ):
        await HueCaSwitch(manager).async_turn_on()

    assert raised.value.translation_key == "hue_ca_cert_missing"


async def test_hue_ca_relay_redeploys_with_the_fleet_default_ca(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """A post-OTA relay of a code-less hue-ca hook uses the inherited fleet CA."""
    _write_hue_ca_units(payload_dir)
    _entry, manager = _fleet_panel_manager(
        hass,
        feature_overrides={},
        fleet_overrides={CONF_HUE_CA_CERT: _FLEET_HUE_CA},
    )
    shell = FakeShell(responses={panel_ops.HUE_CA_INSPECT_COMMAND: RunResult(0, "payload=0\n", "")})
    await shell.connect()

    assert await manager._relay_hue_ca(shell) is None

    assert (
        PANEL_HUE_CA_CERT_FILE,
        _FLEET_HUE_CA.strip().encode(),
        0o644,
    ) in shell.uploads
    assert "systemctl enable --now brilliant-hue-ca.timer" in shell.commands


async def test_hue_ca_install_uploads_the_canonical_pem(
    hass: HomeAssistant,
    payload_dir: Path,
) -> None:
    """A valid but non-canonical stored CA reaches the panel as canonical ASCII PEM."""
    _write_hue_ca_units(payload_dir)
    _entry, manager = _fleet_panel_manager(
        hass,
        feature_overrides={CONF_HUE_CA_CERT: "\r\n" + _PANEL_HUE_CA.replace("\n", "\r\n")},
    )
    shell = FakeShell()

    with patch.object(manager, "_shell", return_value=shell):
        await manager.async_install_component(COMPONENT_HUE_CA)

    assert (
        PANEL_HUE_CA_CERT_FILE,
        _PANEL_HUE_CA.strip().encode("ascii"),
        0o644,
    ) in shell.uploads


@pytest.mark.parametrize(
    ("code", "guidance"),
    [
        ("service_crash_looping", "uninstall"),
        ("baseline_capture_interrupted", "docs/canary-rollback.md"),
    ],
)
def test_crash_loop_summaries_expose_only_safe_guidance(code: str, guidance: str) -> None:
    from custom_components.brilliant_mqtt.manager import _safe_failure_summary
    from custom_components.brilliant_mqtt.panel_ops import PanelOpError

    summary = _safe_failure_summary("update failed", PanelOpError(f"{code}: SECRET stderr"))
    assert code in summary
    assert guidance in summary
    assert "SECRET" not in summary
