"""Exercise a dropped update connection against the real managed rollback journal."""

from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from uuid import uuid4

import asyncssh
import pytest
from homeassistant.exceptions import HomeAssistantError

from custom_components.brilliant_mqtt import panel_ops
from custom_components.brilliant_mqtt.const import PANEL_ENV_FILE, PANEL_UNIT_FILE
from custom_components.brilliant_mqtt.mutation_fence import PanelWriterError
from custom_components.brilliant_mqtt.provisioning_journal import ProvisioningPhase
from custom_components.brilliant_mqtt.shell import PanelProcess, RunResult, _ShellOperations
from tests.test_canary_rollback import durable_store as durable_store
from tests.test_intermittent_update import _BASELINE, _Panel, _Run
from tests.test_intermittent_update import run as run


@pytest.mark.parametrize(
    "fault", ["none", "reconnect", "pin", "writer", "owner", "journal", "restore"]
)
async def test_compensate_on_new_transport_only_after_writer_settles(
    run: _Run, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    panel = run.panel
    panel.faults.add("swap")
    if fault == "restore":
        panel.faults.add("restore")
    raw_run, connect = panel.run, panel.connect
    start = panel.start
    restores = 0
    drops = 0
    recovery_commands: list[str] = []

    async def dispatch(command: str) -> RunResult:
        nonlocal drops
        if drops:
            panel._require_connected()
            recovery_commands.append(command)
            if command == "true" and fault == "writer":
                raise PanelWriterError("panel_writer_unsettled")
            if command == "true" and fault == "journal":
                pending = await run.journal.async_load()
                assert pending
                await run.journal._async_save(replace(pending, setup_id=uuid4()))
        try:
            return await raw_run(command)
        except asyncssh.ConnectionLost:
            drops += 1
            panel.connected = False
            raise

    async def reconnect() -> None:
        if drops:
            assert run.lock.locked() and not panel.connected
            pending = await run.journal.async_load()
            assert pending and pending.phase is ProvisioningPhase.ROLLBACK_PENDING
            if fault == "reconnect":
                panel.connect_error = asyncssh.ConnectionLost("synthetic SSH outage")
        await connect()
        if drops and fault == "pin":
            panel._pinned = "different"
        if drops and fault == "owner":
            run.manager._shutting_down = True

    async def action(command: str) -> PanelProcess:
        nonlocal restores
        if "BRILLIANT_BASELINE_ACTION" in command and "'restore')" in command:
            restores += 1
        return await start(command)

    monkeypatch.setattr(panel, "start", action)
    monkeypatch.setattr(panel, "run", dispatch)
    monkeypatch.setattr(panel, "connect", reconnect)
    with pytest.raises(HomeAssistantError):
        await run.update()
    assert drops == 1 and len(panel.transactions) == 1 and panel.captures == 1
    assert panel.connect_count == 2
    assert restores == int(fault in {"none", "restore"})
    assert 100 not in run.progress
    pending = await run.journal.async_load()
    (retained,) = await run.journal.async_retained_records()
    assert retained.record.prior_snapshot.baseline == _BASELINE
    if fault == "none":
        assert recovery_commands[0] == "true"
        assert pending is None and retained.state == "restored"
        assert panel.restores == 1 and run.verified[-1].agent_version == "0.10.2"
    else:
        assert pending and pending.phase is ProvisioningPhase.ROLLBACK_PENDING
        assert retained.state in {"restore_requested", "rollback_failed"}
        assert panel.restores == 0
        if fault in {"pin", "owner", "reconnect"}:
            assert not recovery_commands
        if fault in {"writer", "journal"}:
            assert recovery_commands == ["true"]


@pytest.mark.parametrize("drop_config", [False, True])
async def test_closed_transport_before_health_failure(
    run: _Run, monkeypatch: pytest.MonkeyPatch, drop_config: bool
) -> None:
    """A lost connection may only be noticed after the last command succeeded."""

    class TransportPanel(_Panel, _ShellOperations):
        commits = 0

        async def commit_bridge_configs(self, unit: bytes, env: bytes) -> None:
            self.commits += 1
            assert unit and env
            if drop_config:
                raise asyncssh.ConnectionLost("lost config acknowledgement")
            await self.put_bytes(unit, PANEL_UNIT_FILE, 0o644)
            await self.put_bytes(env, PANEL_ENV_FILE, 0o600)
            await self.put_bytes(unit, panel_ops._STAGED_UNIT, 0o644)
            await self.put_bytes(env, panel_ops._STAGED_ENV, 0o600)

    panel = TransportPanel(run.hass)
    run.panel = panel
    monkeypatch.setattr(
        panel, "_conn", SimpleNamespace(is_closed=lambda: not panel.connected), raising=False
    )
    panel.faults.add("stale")
    original = run.progress.append

    def drop(percent: int) -> None:
        original(percent)
        if percent == 95:
            panel.connected = False

    with pytest.raises(HomeAssistantError):
        await run.manager.async_update_agent(progress=drop)
    assert panel.commits == 1
    assert (95 in run.progress) is not drop_config
    assert panel.connect_count == 2
    assert panel.restores == 1 and await run.journal.async_load() is None
