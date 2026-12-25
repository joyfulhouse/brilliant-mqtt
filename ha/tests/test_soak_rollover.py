"""A second versioned entity install can retire only the first healthy soak."""

from __future__ import annotations

import json
import re
import time
from collections.abc import AsyncIterator
from dataclasses import replace

import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.brilliant_mqtt.const import (
    CONF_IDENTITY_FINGERPRINT,
    CONF_RESYNC_SECONDS,
    DATA_SSH_HOST_KEY,
    DOMAIN,
)
from custom_components.brilliant_mqtt.entry_data import FleetPanelStore
from custom_components.brilliant_mqtt.panel_ops import PanelOpError
from custom_components.brilliant_mqtt.shell import PanelProcess, RunResult
from tests.fakes import FakePanelProcess
from tests.test_canary_rollback import durable_store as durable_store
from tests.test_init import ENTRY_DATA
from tests.test_intermittent_update import _Run
from tests.test_intermittent_update import run as run
from tests.test_manager import _availability_message, _legacy_manager
from tests.test_panel_ops import _snapshot_responses


@pytest.fixture
def owner(run: _Run, request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> str:
    """Own the panel by the fleet, or by one old per-panel entry without a fingerprint."""
    kind = getattr(request, "param", "fleet")
    if kind == "per-panel":
        fleet = run.manager
        assert isinstance(fleet.store, FleetPanelStore)
        run.hass.config_entries._entries.pop(fleet.store.entry.entry_id)
        data = {**ENTRY_DATA, DATA_SSH_HOST_KEY: fleet.store.data[DATA_SSH_HOST_KEY]}
        entry = MockConfigEntry(domain=DOMAIN, version=4, unique_id="office", data=data)
        entry.add_to_hass(run.hass)
        assert CONF_IDENTITY_FINGERPRINT not in entry.data
        run.manager = _legacy_manager(run.hass, entry, run.lock)
        monkeypatch.setattr(run.manager, "_shell", run.shell)
    return str(kind)


@pytest.fixture
async def soak(run: _Run, owner: str, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[list[str]]:
    from custom_components.brilliant_mqtt.manager import PanelManager

    await run.update()
    old = run.manager
    await old.async_shutdown()
    run.manager = PanelManager(run.hass, old.store, old.fleet, run.lock)
    monkeypatch.setattr(run.manager, "_shell", run.shell)
    (first,) = await run.journal.async_retained_records()
    panel = run.panel
    manager = run.manager
    deployment = first.record.transaction_id.hex
    panel.responses.update(
        _snapshot_responses(
            layout="legacy_fixed",
            target=None,
            env=f"BRILLIANT_DEPLOYMENT_ID={deployment}\n".encode(),
            version=b"0.11.0",
            wifi_unit=None,
            bus_unit=None,
            wifi_state=(False, False),
            bus_state=(False, False),
        )
    )
    monkeypatch.setattr(manager, "_broker_available", lambda: True)
    await manager._on_availability(replace(_availability_message("online"), retain=True))
    await manager._on_meta(
        replace(
            _availability_message(
                json.dumps({"agent_version": "0.11.0", "deployment_id": deployment})
            ),
            retain=True,
        )
    )
    (run.payload / "VERSION").write_text("0.12.0")
    (run.payload / "RELEASE_ORDINAL").write_text("2\n")
    (run.payload / "app/brilliant_mqtt/new.py").write_text("# new version\n")
    actions: list[str] = []
    start = panel.start
    execute = panel.run

    replacement = "pending"

    async def observe(command: str) -> PanelProcess:
        nonlocal replacement
        if "BRILLIANT_BASELINE_INVENTORY" in command:
            expected = "'identifier': 'dddddddddddddddddddddddddddddddd'" in command
            successor = f"'identifier': '{replacement}'" in command
            actions.append(
                "pair" if expected and successor else "named" if expected else "replacement"
            )
            assert expected or successor
            if "inventory" in panel.faults:
                return FakePanelProcess(RunResult(0, "ambiguous\n", ""))
            assert panel.baseline_retained
            return FakePanelProcess(RunResult(0, "ready\n", ""))
        if "BRILLIANT_BASELINE_ACTION" in command:
            if "'finalize')" in command:
                if repr(replacement) in command:
                    actions.append("cleanup")
                    if "cleanup_hang" in panel.faults:
                        # A stalled SSH channel never settles until terminated.
                        return FakePanelProcess(RunResult(0, "", ""), settled=False)
                    return FakePanelProcess(RunResult(0, "", ""))
                assert "'dddddddddddddddddddddddddddddddd'" in command
                row = await run.journal.async_retained(first.record.transaction_id)
                assert row == replace(first, state="finalizing")
                actions.append("finalize")
                if "finalize" in panel.faults:
                    return FakePanelProcess(RunResult(1, "", ""))
                owners = await run.journal.async_retained_records()
                assert {item.state for item in owners} == {"finalizing", "armed"}
                if "mqtt_after_finalize" in panel.faults:
                    # The old archive is gone before HA records its retirement.
                    monkeypatch.setattr(manager, "_broker_available", lambda: False)
            if "'verify')" in command:
                actions.append("verify")
                if "replacement_verify" in panel.faults and "capture" in actions:
                    return FakePanelProcess(RunResult(1, "", ""))
                if "verify" in panel.faults:
                    return FakePanelProcess(RunResult(1, "", ""))
        if "BRILLIANT_BASELINE_CAPTURE" in command:
            actions.append("capture")
            if "capture" in panel.faults:
                return FakePanelProcess(RunResult(1, "", ""))
            panel.captures += 1
            assert first.record.prior_snapshot.baseline
            baseline = first.record.prior_snapshot.baseline.as_dict()
            match = re.search(r"capture_baseline\(Path\([^)]+\), '([0-9a-f]{32})'", command)
            assert match
            replacement = match[1]
            baseline.update(
                identifier=replacement, digest="b" * 64, identities=panel.release_identities
            )
            if "different_code" in panel.faults:
                baseline["identities"] = {}
            return FakePanelProcess(RunResult(0, json.dumps(baseline), ""))
        return await start(command)

    async def probe(command: str) -> RunResult:
        if "BRILLIANT_SOAK_PROOF" in command:
            actions.append("proof")
            if "admission" in panel.faults:
                bridge = panel.release_identities["bridge"]
                assert bridge is not None
                bridge["digest"] = "a" * 64
            if actions.count("proof") == 2:
                if "owner_lost" in panel.faults:
                    manager._shutting_down = True
                if "process_changed" in panel.faults:
                    return RunResult(0, "a" * 36 + ":234:567\n", "")
                if "candidate_changed" in panel.faults:
                    (run.payload / "VERSION").write_text("0.13.0")
            if "post_proof" in panel.faults and "replacement" in actions:
                return RunResult(1, "", "")
            if "mqtt_lost" in panel.faults and "pair" in actions:
                monkeypatch.setattr(manager, "_broker_available", lambda: False)
            return RunResult(0, "" if "process" in panel.faults else "a" * 36 + ":123:456\n", "")
        return await execute(command)

    monkeypatch.setattr(panel, "start", observe)
    monkeypatch.setattr(panel, "run", probe)
    yield actions


async def test_rollover_after_ha_restart(
    run: _Run, soak: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import Mock

    from homeassistant.config_entries import ConfigEntryState
    from pytest_homeassistant_custom_component.common import MockConfigEntry

    from custom_components.brilliant_mqtt.entry_data import FleetPanelStore
    from custom_components.brilliant_mqtt.update import AgentUpdate

    store = run.manager.store
    assert isinstance(store, FleetPanelStore)
    entry = store.entry
    assert isinstance(entry, MockConfigEntry)
    entry.runtime_data = Mock(panels={store.panel_id: run.manager})
    entry.mock_state(run.hass, ConfigEntryState.LOADED)
    entity = AgentUpdate(run.manager, "0.12.0")
    monkeypatch.setattr(entity, "async_write_ha_state", lambda: None)
    try:
        await entity.async_install(version=None, backup=False)
    finally:
        entry.mock_state(run.hass, ConfigEntryState.NOT_LOADED)
    assert soak.count("proof") == 4
    assert soak[soak.index("finalize") - 1] == "proof"
    assert soak.count("finalize") == 1
    assert (
        soak.index("verify")
        < soak.index("capture")
        < soak.index("pair")
        < soak.index("finalize")
        < soak.index("replacement")
    )
    assert "proof" in soak[soak.index("replacement") :]
    (row,) = await run.journal.async_retained_records()
    assert row.state == "soak" and row.record.staged_version == "0.12.0"
    assert row.record.transaction_id == run.panel.transactions[1]


@pytest.mark.parametrize("owner", ["per-panel"], indirect=True)
async def test_per_panel_entry_replaces_its_healthy_soak(run: _Run, soak: list[str]) -> None:
    await run.manager.async_update_agent(requested_version="0.12.0")

    assert soak.count("finalize") == 1
    (row,) = await run.journal.async_retained_records()
    assert row.state == "soak" and row.record.staged_version == "0.12.0"


@pytest.mark.parametrize(
    "fault",
    [
        "unversioned",
        "same",
        "downgrade",
        "override",
        "pilot",
        "offline",
        "stale",
        "degraded",
        "wrong_meta",
        "broker",
        "duplicate",
        "restored",
        "ordinal",
        "version",
        "deployment",
        "process",
        "verify",
        "admission",
        "inventory",
        "stopped",
        "owner_lost",
        "process_changed",
        "candidate_changed",
    ],
)
async def test_refuses_uncertain_rollover(
    run: _Run, soak: list[str], fault: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt.incumbent_health import PILOT_ENV
    from tests.test_manager import _fleet_panel_manager

    target: str | None = "0.12.0"
    override = None
    panel = run.panel
    manager = run.manager
    bridge = panel.release_identities["bridge"]
    assert bridge is not None
    (row,) = await run.journal.async_retained_records()
    if fault == "unversioned":
        target = None
    elif fault in {"same", "downgrade"}:
        target = "0.11.0" if fault == "same" else "0.10.0"
        (run.payload / "VERSION").write_text(target)
    elif fault == "override":
        override = {"transaction": "0" * 32}
    elif fault == "pilot":
        monkeypatch.setenv(PILOT_ENV, row.record.panel_request.fingerprint)
    elif fault == "offline":
        await manager._on_availability(_availability_message("offline"))
    elif fault == "stale":
        manager._meta_seen = 0
    elif fault in {"degraded", "wrong_meta"}:
        assert manager.meta
        manager.meta["degraded" if fault == "degraded" else "deployment_id"] = "wrong"
    elif fault == "broker":
        monkeypatch.setattr(manager, "_broker_available", lambda: None)
    elif fault == "duplicate":
        _, duplicate = _fleet_panel_manager(run.hass)
        await duplicate.async_shutdown()
    elif fault == "restored":
        await run.journal.async_retained_state(row.record.transaction_id, "restore_requested")
        await run.journal.async_retained_state(row.record.transaction_id, "restored")
    elif fault == "ordinal":
        bridge["release_ordinal"] = 2
    elif fault == "version":
        bridge["version"] = "0.10.9"
    elif fault == "deployment":
        bridge["deployment_id"] = "f" * 32
    elif fault == "stopped":
        panel.responses.update(_snapshot_responses(bridge_state=(True, False)))
    else:
        panel.faults.add(fault)
    expected = await run.journal.async_retained_records()
    with pytest.raises(HomeAssistantError):
        await manager.async_update_agent(requested_version=target, release_override=override)
    assert await run.journal.async_retained_records() == expected
    if fault in {"broker", "offline"}:
        assert manager.update_status["error"] == "baseline_offline"
    if fault in {"stale", "degraded", "wrong_meta"}:
        assert manager.update_status["error"] == "baseline_health_unconfirmed"
    assert "finalize" not in soak and "capture" not in soak
    assert panel.captures == 1 and panel.baseline_retained


@pytest.mark.parametrize(
    ("resync", "age", "error"),
    [
        (None, 359, None),
        (None, 361, "baseline_health_unconfirmed"),
        (60, 359, None),
        (900, 959, None),
        (900, 961, "baseline_health_unconfirmed"),
        (3600, 3659, None),
        (86400, 3659, None),
        (86400, 3661, "baseline_health_unconfirmed"),
    ],
)
async def test_reports_may_be_as_old_as_the_panels_own_resync(
    run: _Run, soak: list[str], resync: int | None, age: int, error: str | None
) -> None:
    """A panel that reports every 15 minutes could not be updated most of the time (#219)."""
    manager = run.manager
    if resync is not None:
        manager.store.update_data({**manager.store.data, CONF_RESYNC_SECONDS: resync})
    now = time.monotonic()
    manager._online_seen = manager._meta_seen = now - age
    assert manager.meta is not None
    version, deployment = manager.meta["agent_version"], manager.meta["deployment_id"]
    if error is None:
        manager._require_healthy_soak(version, deployment)
    else:
        with pytest.raises(PanelOpError, match=error):
            manager._require_healthy_soak(version, deployment)


@pytest.mark.parametrize("old", ["_online_seen", "_meta_seen"])
async def test_each_report_must_be_recent(run: _Run, soak: list[str], old: str) -> None:
    manager = run.manager
    now = time.monotonic()
    manager._online_seen = manager._meta_seen = now
    setattr(manager, old, now - 361)
    assert manager.meta is not None
    version, deployment = manager.meta["agent_version"], manager.meta["deployment_id"]
    with pytest.raises(PanelOpError, match="baseline_health_unconfirmed"):
        manager._require_healthy_soak(version, deployment)


async def test_lost_mqtt_during_connect_backoff_preserves_rollback(
    run: _Run, soak: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt import manager

    async def disconnect(seconds: float) -> None:
        await run.backoff(seconds)
        await run.manager._on_availability(_availability_message("offline"))

    monkeypatch.setattr(manager, "_connect_retry_sleep", disconnect)
    run.initial_failures = 1
    retained = await run.journal.async_retained_records()
    with pytest.raises(HomeAssistantError) as error:
        await run.manager.async_update_agent(requested_version="0.12.0")
    assert run.waits == [("connect", 5.0)]
    assert run.manager.update_status["error"] == "baseline_offline"
    assert "finalize" not in str(error.value)
    assert run.manager.update_connect_retry is None
    assert (await asyncio.to_thread(run.checkpoint))["attempt"] == 1
    assert await run.journal.async_retained_records() == retained
    assert not soak and run.panel.baseline_retained and run.panel.captures == 1


async def test_mqtt_loss_after_finalizing_requires_recovery(run: _Run, soak: list[str]) -> None:
    from homeassistant.exceptions import HomeAssistantError
    from homeassistant.helpers import issue_registry as ir

    run.panel.faults.add("mqtt_after_finalize")
    with pytest.raises(HomeAssistantError):
        await run.manager.async_update_agent(requested_version="0.12.0")
    assert soak.count("finalize") == 1 and soak.count("capture") == 1
    assert "cleanup" not in soak
    assert run.manager.update_status["error"] == "provisioning_recovery_required"
    # Retirement already started, so this must not read as a retryable offline panel.
    assert ir.async_get(run.hass).async_get_issue("brilliant_mqtt", run.manager._issue_id)
    assert run.manager.problem
    rows = await run.journal.async_retained_records()
    assert sorted(row.state for row in rows) == ["armed", "finalizing"]
    assert await run.journal.async_load() is None


@pytest.mark.parametrize("fault", ["finalize", "post_proof"])
async def test_stop_after_retirement_decision(run: _Run, soak: list[str], fault: str) -> None:
    from homeassistant.exceptions import HomeAssistantError

    run.panel.faults.add(fault)
    with pytest.raises(HomeAssistantError):
        await run.manager.async_update_agent(requested_version="0.12.0")
    assert soak.count("finalize") == 1 and soak.count("capture") == 1
    assert run.manager.update_status["error"] == "provisioning_recovery_required"
    rows = await run.journal.async_retained_records()
    assert sorted(row.state for row in rows) == (
        ["armed", "finalizing"] if fault == "finalize" else ["armed"]
    )
    assert await run.journal.async_load() is None


@pytest.mark.parametrize(
    "fault", ["capture", "snapshot", "different_code", "replacement_verify", "mqtt_lost"]
)
async def test_replacement_failure_keeps_previous_backup(
    run: _Run,
    soak: list[str],
    fault: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt import panel_ops

    previous = await run.journal.async_retained_records()
    panel = run.panel
    if fault == "capture":
        panel.faults.add("capture")
    elif fault != "snapshot":
        panel.faults.add(fault)
    else:
        execute = panel.run

        async def fail_snapshot(command: str) -> RunResult:
            if "capture" in soak and command == panel_ops.SNAPSHOT_LAYOUT_COMMAND:
                return RunResult(1, "", "")
            return await execute(command)

        monkeypatch.setattr(panel, "run", fail_snapshot)
    with pytest.raises(HomeAssistantError):
        await run.manager.async_update_agent(requested_version="0.12.0")
    assert "capture" in soak and "finalize" not in soak
    assert ("cleanup" in soak) == (fault != "capture")
    assert await run.journal.async_retained_records() == previous
    assert await run.journal.async_load() is None


@pytest.mark.parametrize("saved", [False, True])
async def test_uncertain_handoff_preserves_both_archives(
    run: _Run, soak: list[str], saved: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt.provisioning_journal import (
        ProvisioningJournal,
        ProvisioningJournalError,
        RetainedRollback,
    )

    persist = ProvisioningJournal._async_retained_save

    async def lose_ack(
        journal: ProvisioningJournal,
        records: dict[str, RetainedRollback],
        *,
        secrets: tuple[str, ...] = (),
    ) -> None:
        assert {row.state for row in records.values()} == {"armed", "finalizing"}
        if saved:
            await persist(journal, records, secrets=secrets)
        raise ProvisioningJournalError("journal_save_failed")

    monkeypatch.setattr(ProvisioningJournal, "_async_retained_save", lose_ack)
    with pytest.raises(HomeAssistantError):
        await run.manager.async_update_agent(requested_version="0.12.0")
    assert "pair" in soak and "cleanup" not in soak and "finalize" not in soak
    rows = await run.journal.async_retained_records()
    assert {row.state for row in rows} == ({"armed", "finalizing"} if saved else {"soak"})
    assert await run.journal.async_load() is None


async def test_rollover_layout_timing_retry_keeps_rollover_intent(
    run: _Run, soak: list[str]
) -> None:
    import asyncio

    first = await run.journal.async_retained_records()
    run.panel.faults.add("layout")
    async with asyncio.timeout(30):
        await run.manager.async_update_agent(requested_version="0.12.0")
    assert ("baseline", 5.0) in run.waits
    assert "layout" not in run.panel.faults
    assert soak.count("capture") == 1 and soak.count("finalize") == 1
    assert "cleanup" not in soak
    (row,) = await run.journal.async_retained_records()
    assert row.state == "soak" and row.record.staged_version == "0.12.0"
    assert row not in first
    assert await run.journal.async_load() is None


async def test_stalled_replacement_cleanup_is_bounded(
    run: _Run, soak: list[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt import panel_ops

    monkeypatch.setattr(panel_ops, "_BASELINE_FINALIZE_SECONDS", 0.2)
    previous = await run.journal.async_retained_records()
    run.panel.faults.update({"replacement_verify", "cleanup_hang"})
    async with asyncio.timeout(30):
        with pytest.raises(HomeAssistantError):
            await run.manager.async_update_agent(requested_version="0.12.0")
    assert "cleanup" in soak and "finalize" not in soak
    assert run.manager.update_status["error"] == "baseline_capture_interrupted"
    assert not run.manager._repairing
    assert await run.journal.async_retained_records() == previous
    assert await run.journal.async_load() is None


async def test_rejection_before_save_cleans_only_replacement(
    run: _Run,
    soak: list[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from homeassistant.exceptions import HomeAssistantError

    from custom_components.brilliant_mqtt.provisioning_journal import (
        ProvisioningJournal,
        ProvisioningJournalError,
    )

    previous = await run.journal.async_retained_records()

    async def reject(*args: object) -> None:
        raise ProvisioningJournalError("invalid_journal_transition")

    monkeypatch.setattr(ProvisioningJournal, "async_begin_rollover", reject)
    with pytest.raises(HomeAssistantError):
        await run.manager.async_update_agent(requested_version="0.12.0")
    assert "pair" in soak and "cleanup" in soak and "finalize" not in soak
    assert await run.journal.async_retained_records() == previous
