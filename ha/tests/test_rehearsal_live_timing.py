"""Office pilot reproduction using synthetic timing, never live panel data."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from uuid import UUID

import pytest
from homeassistant.core import HomeAssistant

from custom_components.brilliant_mqtt import incumbent_health as pilot
from custom_components.brilliant_mqtt import panel_ops
from custom_components.brilliant_mqtt.panel_health import (
    PanelHealthError,
    PanelHealthEvidence,
    PanelHealthObserver,
)
from custom_components.brilliant_mqtt.release_identity import ReleaseIdentity
from custom_components.brilliant_mqtt.shell import RunResult
from tests.fakes import FakeShell
from tests.test_panel_health import (
    AVAILABILITY,
    DISCOVERY,
    DISCOVERY_FILTER,
    METADATA,
    STATE,
    STATE_FILTER,
    _discovery,
    _FakeHaMqtt,
    _metadata,
)
from tests.test_panel_ops import _snapshot_responses

_OLD = "b" * 32
_NEW = "1234567812344abc8def1234567890ab"
_PIN = "SHA256:" + "a" * 43


@pytest.mark.parametrize(
    ("scenario", "expected_error"),
    [
        ("fast", None),
        ("slow_snapshot", None),
        ("snapshot_timeout", "rehearsal_snapshot_timeout"),
        ("probe_refused", "rehearsal_snapshot_failed"),
        ("wrong_version", "rehearsal_health_mismatch"),
        ("stale_deployment", "rehearsal_health_timeout"),
        ("drift", "rehearsal_correlation_failed"),
        ("slow_refresh", None),
    ],
)
async def test_office_rehearsal_boundaries(
    hass: HomeAssistant, monkeypatch: pytest.MonkeyPatch, scenario: str, expected_error: str | None
) -> None:
    mqtt = _FakeHaMqtt()
    mqtt.install(monkeypatch)
    monkeypatch.setattr(pilot, "uuid4", lambda: UUID(_NEW))
    incumbent = ReleaseIdentity("0.16.0", 11, "a" * 64, _OLD, "legacy_fixed")
    candidate = ReleaseIdentity("0.17.0", 12, "c" * 64, None, "candidate")
    events: list[str] = []
    loop = asyncio.get_running_loop()
    now = loop.time()

    def advance(seconds: float) -> None:
        nonlocal now
        now += seconds

    async def delay(seconds: float) -> None:
        """Advance the loop clock only after both operation and timeout are scheduled."""
        loop.call_soon(advance, seconds)
        await asyncio.sleep(seconds)

    class Observer(PanelHealthObserver):
        async def _async_wait_for_evidence(self) -> PanelHealthEvidence:
            if scenario == "stale_deployment":
                loop.call_soon(advance, 90.0)
            try:
                evidence = await super()._async_wait_for_evidence()
            except PanelHealthError as error:
                events.append(error.code)
                raise
            events.append(f"verified:{evidence.agent_version}:{evidence.deployment_id}")
            return evidence

    def responses(deployment: str) -> dict[str, RunResult]:
        return _snapshot_responses(
            layout="legacy_fixed",
            target=None,
            env=f"BRILLIANT_DEPLOYMENT_ID={deployment}\n".encode(),
            version=b"0.16.0",
        )

    shell = FakeShell(responses=responses(_OLD))
    await shell.connect()
    before = await panel_ops.snapshot_panel(shell)
    shell.commands.clear()
    shell.release_identities["bridge"] = incumbent.as_dict()
    run = shell.run

    async def timed_run(command: str) -> RunResult:
        if "BRILLIANT_REHEARSE" in command:
            assert _NEW in command
            shell.responses.update(responses(_NEW))
            changed = replace(incumbent, deployment_id=_NEW)
            if scenario == "drift":
                changed = replace(changed, digest="f" * 64)
            shell.release_identities["bridge"] = changed.as_dict()
        elif command == "systemctl restart brilliant-mqtt":
            events.append("restart")
            mqtt.fire(AVAILABILITY, AVAILABILITY, "online")
            version = candidate.version if scenario == "wrong_version" else incumbent.version
            deployment = _OLD if scenario == "stale_deployment" else _NEW
            mqtt.fire(METADATA, METADATA, _metadata(version=version, deployment_id=deployment))
            mqtt.fire(DISCOVERY_FILTER, DISCOVERY, _discovery())
            mqtt.fire(STATE_FILTER, STATE, '{"state":"OFF"}')
        elif command == "systemctl start brilliant-mqtt":
            events.append("start")
        elif command == panel_ops.SNAPSHOT_LAYOUT_COMMAND:
            events.append("layout")
            await delay(panel_ops.SNAPSHOT_SAMPLING.window_seconds + 2.5)
            if scenario == "probe_refused":
                return RunResult(45, "", "synthetic probe refusal")
        elif command in panel_ops.SNAPSHOT_FILE_COMMANDS.values():
            events.append("file")
            if scenario == "snapshot_timeout":
                await delay(14.0 if events.count("file") == 5 else 15.0)
                if events.count("file") == 5:
                    await delay(1.0)
            else:
                await delay(1.0 if scenario == "slow_snapshot" else 0.5)
        elif "BRILLIANT_RELEASE_IDENTITY_READ" in command and "restart" in events:
            events.append("refresh")
            if scenario == "slow_refresh":
                await delay(28.0)
        return await run(command)

    monkeypatch.setattr(shell, "run", timed_run)
    admission = panel_ops.ReleaseAdmission(
        shell, {"bridge": candidate}, {"bridge": incumbent}, {"bridge": True}, "d" * 32
    )
    request = pilot.UpdatePilot(_PIN, lambda: True)
    with panel_ops._RELEASE_ADMISSION.set(admission), monkeypatch.context() as clock:
        clock.setattr(loop, "time", lambda: now)
        try:
            observed = await pilot.async_rehearse(
                shell,
                before,
                _PIN,
                "office",
                lambda panel: Observer(hass, panel),
                90,
                pilot=request,
            )
        except panel_ops.PanelOpError as error:
            assert str(error) == expected_error, (request.report(), events)
            assert request.outcome == "failed"
        else:
            assert expected_error is None
            assert observed.environment_file.content == f"BRILLIANT_DEPLOYMENT_ID={_NEW}\n".encode()
            assert request.outcome == "passed"

    assert not mqtt.callbacks
    if scenario == "wrong_version":
        assert events == ["restart", "panel_health_version_mismatch", "start"]
    elif scenario == "stale_deployment":
        assert events[0] == "restart" and events[-1] == "start"
        assert "layout" not in events
        assert request.elapsed_ms == 90_000
    else:
        assert events[:3] == ["restart", f"verified:0.16.0:{_NEW}", "layout"]
        assert "start" not in events
        if scenario == "snapshot_timeout":
            assert request.elapsed_ms == 90_000
            assert events[3:] == ["file"] * 5
        elif scenario == "probe_refused":
            assert events[3:] == []
        else:
            assert request.elapsed_ms == {"slow_snapshot": 21_000, "slow_refresh": 46_500}.get(
                scenario, 18_500
            )
            assert events[3:] == ["file"] * 5 + ["refresh"]
            if scenario == "drift":
                assert admission.incumbent["bridge"] == incumbent
            else:
                assert admission.incumbent["bridge"] == replace(incumbent, deployment_id=_NEW)
