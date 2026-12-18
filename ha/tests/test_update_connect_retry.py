"""Bounded automatic retry of the agent update's pre-mutation SSH connect (#219)."""

from __future__ import annotations

import asyncio
import errno
import logging
import socket
from collections.abc import AsyncIterator, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID

import asyncssh
import pytest
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import issue_registry as ir
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.brilliant_mqtt import manager as manager_module
from custom_components.brilliant_mqtt import panel_ops
from custom_components.brilliant_mqtt.const import (
    CONF_HOST,
    DATA_SSH_HOST_KEY,
    DOMAIN,
    OPT_TRUST_HOST_KEY_CHANGES,
)
from custom_components.brilliant_mqtt.entry_data import LegacyPanelStore
from custom_components.brilliant_mqtt.fleet_manager import legacy_fleet_config
from custom_components.brilliant_mqtt.manager import (
    _CONNECT_RETRY_BASE_DELAY_S,
    _CONNECT_RETRY_DEADLINE_S,
    _CONNECT_RETRY_MAX_ATTEMPTS,
    PanelManager,
    _classify_transient_connect_failure,
    _failure_errno,
    _HostKeyChanged,
)
from custom_components.brilliant_mqtt.mutation_fence import PanelWriterError
from custom_components.brilliant_mqtt.shell import PanelShell, RunResult
from tests.fakes import FakeShell
from tests.test_init import ENTRY_DATA

_PANEL_ADDRESS = str(ENTRY_DATA[CONF_HOST])
# asyncio's real message for a failed TCP connect carries the panel address.
_UNREACHABLE = OSError(errno.EHOSTUNREACH, f"Connect call failed ('{_PANEL_ADDRESS}', 22)")
_CONNECT_SUMMARY = "agent update could not connect to the panel"
_UNREACHABLE_ERRNO = " (errno 113 EHOSTUNREACH)"


def _errno_text(error: BaseException) -> str:
    """The address-free errno suffix a summary carries for an OS-level failure."""
    if isinstance(error, OSError) and error.errno is not None:
        return f" (errno {error.errno} {errno.errorcode[error.errno]})"
    return ""


_SHUTDOWN_SUMMARY = "agent update stopped before connecting because the integration is unloading"
_POST_AUTH_FAILURES = [
    TimeoutError(),
    asyncssh.ConnectionLost("lost"),
    ConnectionResetError(errno.ECONNRESET, "Connection reset by peer"),
]


@dataclass
class _Clock:
    """Deterministic monotonic clock + backoff sleep for the retry loop."""

    now: float = 1000.0
    sleeps: list[float] = field(default_factory=list)
    gate: asyncio.Event | None = None
    entered: asyncio.Event = field(default_factory=asyncio.Event)
    on_sleep: Callable[[float], None] | None = None

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, delay: float) -> None:
        self.sleeps.append(delay)
        if self.on_sleep is not None:
            self.on_sleep(delay)
        self.entered.set()
        if self.gate is not None:
            await self.gate.wait()
        self.now += delay


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> _Clock:
    fake = _Clock()
    monkeypatch.setattr(manager_module, "_connect_retry_clock", fake.monotonic)
    monkeypatch.setattr(manager_module, "_connect_retry_sleep", fake.sleep)
    monkeypatch.setattr(manager_module, "_connect_retry_jitter", lambda: 1.0)
    return fake


@dataclass
class _Spies:
    admissions: int = 0
    baselines: int = 0


@pytest.fixture
def spies(monkeypatch: pytest.MonkeyPatch) -> _Spies:
    """Count release admissions and baseline captures (the first mutation stages)."""
    counts = _Spies()
    real_transaction = panel_ops.release_transaction

    @asynccontextmanager
    async def counted_transaction(*args: Any, **kwargs: Any) -> AsyncIterator[Any]:
        counts.admissions += 1
        async with real_transaction(*args, **kwargs) as admission:
            yield admission

    @asynccontextmanager
    async def counted_baseline(
        manager: PanelManager, shell: PanelShell, version: str
    ) -> AsyncIterator[UUID]:
        counts.baselines += 1
        yield UUID("cccccccc-cccc-4ccc-8ccc-cccccccccccc")

    monkeypatch.setattr(panel_ops, "release_transaction", counted_transaction)
    monkeypatch.setattr(PanelManager, "_async_canary_update", counted_baseline)
    return counts


def _manager(
    hass: HomeAssistant,
    *,
    lock: asyncio.Lock | None = None,
    options: dict[str, Any] | None = None,
) -> PanelManager:
    entry = MockConfigEntry(
        domain=DOMAIN, unique_id="office", data=ENTRY_DATA, options=options or {}
    )
    entry.add_to_hass(hass)
    return PanelManager(
        hass,
        LegacyPanelStore(hass, entry),
        legacy_fleet_config(entry),
        lock or asyncio.Lock(),
    )


@dataclass
class _Shells:
    """Each connect attempt constructs the next scripted shell (default: healthy)."""

    scripted: list[FakeShell] = field(default_factory=list)
    created: list[FakeShell] = field(default_factory=list)

    def __call__(self, *_args: object) -> FakeShell:
        shell = self.scripted.pop(0) if self.scripted else FakeShell()
        self.created.append(shell)
        return shell

    @property
    def connects(self) -> list[int]:
        return [shell.connect_count for shell in self.created]

    @property
    def mutated(self) -> bool:
        return any(
            shell.uploads or shell.dir_uploads or shell.file_uploads or shell.commands
            for shell in self.created
        )


@pytest.fixture
def shells() -> Iterator[_Shells]:
    factory = _Shells()
    with patch("custom_components.brilliant_mqtt.manager.LegacyAsyncsshShell", side_effect=factory):
        yield factory


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (OSError(errno.EHOSTUNREACH, "No route to host"), "host_unreachable"),
        (OSError(errno.ENETUNREACH, "Network is unreachable"), "network_unreachable"),
        (ConnectionRefusedError(errno.ECONNREFUSED, "refused"), "connection_refused"),
        (OSError(errno.ETIMEDOUT, "timed out"), "timeout"),
        (TimeoutError(), "timeout"),
        (socket.gaierror(socket.EAI_AGAIN, "Temporary failure"), "dns_temporary_failure"),
        (asyncssh.ConnectionLost("lost"), "connection_lost"),
        (socket.gaierror(socket.EAI_NONAME, "unknown host"), None),
        (OSError("panel SSH session could not be closed"), None),
        (OSError(errno.EACCES, "Permission denied"), None),
        (asyncssh.PermissionDenied("bad password"), None),
        (asyncssh.HostKeyNotVerifiable("changed"), None),
        (asyncssh.KeyExchangeFailed("kex"), None),
        (asyncssh.ProtocolError("protocol"), None),
        (_HostKeyChanged(), None),
        (ValueError("identity"), None),
    ],
)
def test_connect_failure_classification(error: BaseException, reason: str | None) -> None:
    """Only network-level, pre-authentication failures are transient."""
    assert _classify_transient_connect_failure(error) == reason


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (
            OSError(errno.EHOSTUNREACH, f"Connect call failed ('{_PANEL_ADDRESS}', 22)"),
            (113, "EHOSTUNREACH"),
        ),
        (OSError(errno.EACCES, "Permission denied"), (errno.EACCES, "EACCES")),
        (ConnectionResetError(errno.ECONNRESET, "reset"), (errno.ECONNRESET, "ECONNRESET")),
        (socket.gaierror(socket.EAI_AGAIN, "Temporary failure"), (socket.EAI_AGAIN, "EAI_AGAIN")),
        (OSError(9999, "unknown"), (9999, "unknown")),
        (OSError("panel SSH session could not be closed"), None),
        (TimeoutError(), None),
        (asyncssh.ConnectionLost("lost"), None),
        (ValueError("identity"), None),
        (None, None),
    ],
)
def test_failure_errno_keeps_only_number_and_symbolic_name(
    error: BaseException | None, expected: tuple[int, str] | None
) -> None:
    assert _failure_errno(error) == expected


def test_failure_errno_unwraps_a_writer_refusal_cause() -> None:
    wrapped = PanelWriterError("panel_writer_unsettled")
    wrapped.__cause__ = OSError(errno.ENETUNREACH, "Network is unreachable")

    assert _failure_errno(wrapped) == (errno.ENETUNREACH, "ENETUNREACH")


async def test_permanent_connect_failure_keeps_its_errno(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    """#219: a non-transient errno is not retried but is still reported."""
    shells.scripted.append(FakeShell(connect_error=OSError(errno.EACCES, _PANEL_ADDRESS)))
    manager = _manager(hass)

    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()

    assert clock.sleeps == []
    assert manager.update_status["stage"] == "connect"
    assert manager.update_status["error"] == "connect_failed"
    assert manager.update_status["errno"] == errno.EACCES
    assert manager.update_status["errno_name"] == "EACCES"
    assert raised.value.translation_placeholders == {
        "error": f"{_CONNECT_SUMMARY} (errno {errno.EACCES} EACCES)"
    }
    assert _PANEL_ADDRESS not in repr(raised.value.translation_placeholders)
    assert _PANEL_ADDRESS not in repr(manager.update_status)


async def test_errno_after_connect_keeps_the_failing_stage(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#219: a dropped link during admission reports that stage and its errno."""

    async def dropped(*_args: object, **_kwargs: object) -> None:
        raise ConnectionResetError(errno.ECONNRESET, f"reset by ('{_PANEL_ADDRESS}', 22)")

    monkeypatch.setattr(panel_ops, "check_rollback_slot", dropped)
    manager = _manager(hass)

    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()

    assert manager.update_status["stage"] == "admission"
    assert manager.update_status["error"] == "update_failed"
    assert manager.update_status["errno"] == errno.ECONNRESET
    assert manager.update_status["errno_name"] == "ECONNRESET"
    placeholders = raised.value.translation_placeholders
    assert placeholders is not None
    placeholder = placeholders["error"]
    assert placeholder.endswith(f"(errno {errno.ECONNRESET} ECONNRESET)")
    assert _PANEL_ADDRESS not in placeholder
    assert _PANEL_ADDRESS not in repr(manager.update_status)


async def test_transient_connect_failure_then_success_updates_once(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
    caplog: pytest.LogCaptureFixture,
) -> None:
    shells.scripted.extend([FakeShell(connect_error=_UNREACHABLE), FakeShell()])
    manager = _manager(hass)
    progress: list[int] = []
    retry_states: list[object] = []
    clock.on_sleep = lambda _delay: retry_states.append(
        (dict(manager.update_connect_retry or {}), list(progress))
    )
    caplog.set_level(logging.WARNING, logger="custom_components.brilliant_mqtt.manager")

    await manager.async_update_agent(progress=progress.append)

    assert shells.connects == [1, 1]
    assert spies.admissions == 1
    assert spies.baselines == 1
    assert clock.sleeps == [_CONNECT_RETRY_BASE_DELAY_S]
    # While waiting, progress stays at the pre-connect stage and the retry is visible.
    assert retry_states == [
        (
            {
                "attempt": 1,
                "max_attempts": _CONNECT_RETRY_MAX_ATTEMPTS,
                "reason": "host_unreachable",
                "retry_in_seconds": _CONNECT_RETRY_BASE_DELAY_S,
            },
            [10],
        )
    ]
    assert manager.update_connect_retry is None
    assert progress[-1] == 100
    assert manager.problem is False
    retry_logs = [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING and "retrying" in record.getMessage()
    ]
    assert retry_logs == [
        f"office: agent update connect attempt 1/{_CONNECT_RETRY_MAX_ATTEMPTS} failed "
        "(host_unreachable); retrying in 5.0 s"
    ]
    assert _PANEL_ADDRESS not in repr(caplog.messages)
    await manager.async_shutdown()


async def test_exhausted_connect_retries_fail_typed_without_mutation(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    shells.scripted.extend(
        FakeShell(connect_error=_UNREACHABLE) for _ in range(_CONNECT_RETRY_MAX_ATTEMPTS + 2)
    )
    manager = _manager(hass)

    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()

    assert shells.connects == [1] * _CONNECT_RETRY_MAX_ATTEMPTS
    # Capped exponential backoff: 5, 10, 20, 30 (cap) with jitter pinned to 1.0.
    assert clock.sleeps == [5.0, 10.0, 20.0, 30.0]
    summary = (
        f"{_CONNECT_SUMMARY} after {_CONNECT_RETRY_MAX_ATTEMPTS} attempts (errno 113 EHOSTUNREACH)"
    )
    # #219: the connection stage and its errno survive, the address does not.
    assert manager.update_status == {
        "stage": "connect",
        "attempt": _CONNECT_RETRY_MAX_ATTEMPTS,
        "error": "host_unreachable",
        "errno": errno.EHOSTUNREACH,
        "errno_name": "EHOSTUNREACH",
    }
    assert raised.value.translation_key == "update_failed"
    assert raised.value.translation_placeholders == {"error": summary}
    assert raised.value.__cause__ is None
    assert manager.problem_reason == summary
    assert _PANEL_ADDRESS not in repr(raised.value.translation_placeholders)
    assert spies.admissions == 0
    assert spies.baselines == 0
    assert not shells.mutated
    assert manager.update_connect_retry is None
    assert manager._repairing is False
    assert manager._recovery_cancel is None


@pytest.mark.parametrize(
    "error",
    [
        asyncssh.PermissionDenied("bad password"),
        asyncssh.KeyExchangeFailed("kex"),
        OSError(errno.EACCES, "Permission denied"),
    ],
)
async def test_permanent_connect_failure_is_not_retried(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
    error: Exception,
) -> None:
    """Never retry authentication (password-only root SSH: avoid lockout)."""
    shells.scripted.append(FakeShell(connect_error=error))
    manager = _manager(hass)

    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()

    assert shells.connects == [1]
    assert clock.sleeps == []
    assert raised.value.translation_placeholders == {"error": _CONNECT_SUMMARY + _errno_text(error)}
    assert spies.admissions == 0


async def test_host_key_mismatch_is_not_retried(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    shells.scripted.append(FakeShell(connect_error=asyncssh.HostKeyNotVerifiable("changed")))
    manager = _manager(hass)

    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()

    assert raised.value.translation_key == "host_key_changed"
    assert shells.connects == [1]
    assert clock.sleeps == []
    assert spies.admissions == 0


async def test_opt_in_repin_requires_new_update_before_any_panel_command(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    shells.scripted.extend(
        [
            FakeShell(connect_error=asyncssh.HostKeyNotVerifiable("changed")),
            FakeShell(pinned="ssh-ed25519 ROTATED"),
        ]
    )
    manager = _manager(hass, options={OPT_TRUST_HOST_KEY_CHANGES: True})
    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()
    assert "update_owner_changed" in str(raised.value.translation_placeholders)
    assert manager.store.data[DATA_SSH_HOST_KEY] == "ssh-ed25519 ROTATED"
    assert not shells.mutated and not clock.sleeps and not spies.admissions


async def test_transient_failure_during_opt_in_repin_is_not_retried(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    """The unpinned re-pin connect offers the password to a new key: never repeat it."""
    shells.scripted.extend(
        [
            FakeShell(connect_error=asyncssh.HostKeyNotVerifiable("changed")),
            FakeShell(connect_error=_UNREACHABLE, pinned=None),
        ]
    )
    manager = _manager(hass, options={OPT_TRUST_HOST_KEY_CHANGES: True})

    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()

    assert shells.connects == [1, 1]
    assert clock.sleeps == []
    assert raised.value.translation_placeholders == {"error": _CONNECT_SUMMARY + _UNREACHABLE_ERRNO}


async def test_transient_then_permanent_failure_stops_and_counts_attempts(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    shells.scripted.extend(
        [
            FakeShell(connect_error=_UNREACHABLE),
            FakeShell(connect_error=asyncssh.PermissionDenied("bad password")),
        ]
    )
    manager = _manager(hass)

    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()

    assert shells.connects == [1, 1]
    assert len(clock.sleeps) == 1
    assert raised.value.translation_placeholders == {
        "error": f"{_CONNECT_SUMMARY} after 2 attempts"
    }


class _SlowFailingShell(FakeShell):
    """A connect that burns *cost* seconds of the fake clock before failing."""

    def __init__(self, clock: _Clock, cost: float) -> None:
        super().__init__(connect_error=_UNREACHABLE)
        self._clock = clock
        self._cost = cost

    async def connect(self) -> None:
        self._clock.now += self._cost
        await super().connect()


async def test_overall_deadline_bounds_retries(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    """Slow failing connects exhaust the deadline before the attempt budget."""
    shells.scripted.extend(
        _SlowFailingShell(clock, 40.0) for _ in range(_CONNECT_RETRY_MAX_ATTEMPTS)
    )
    manager = _manager(hass)
    start = clock.now

    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()

    # t=40 fail, sleep 5, t=85 fail, sleep 10, t=135 fail: past the deadline, stop.
    assert shells.connects == [1, 1, 1]
    assert clock.sleeps == [5.0, 10.0]
    assert clock.now - start <= _CONNECT_RETRY_DEADLINE_S + 40.0
    assert raised.value.translation_placeholders == {
        "error": f"{_CONNECT_SUMMARY} after 3 attempts{_UNREACHABLE_ERRNO}"
    }
    assert spies.admissions == 0


async def test_retry_is_not_scheduled_past_the_deadline(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    """A backoff that would end after the deadline is not slept at all."""
    shells.scripted.extend(
        [_SlowFailingShell(clock, 100.0), _SlowFailingShell(clock, 10.0), FakeShell()]
    )
    manager = _manager(hass)

    with pytest.raises(HomeAssistantError):
        await manager.async_update_agent()

    # t=100 fail, sleep 5 (ends 105 <= 120), t=115 fail, sleep 10 would end at 125.
    assert shells.connects == [1, 1]
    assert clock.sleeps == [5.0]


async def test_cancellation_during_backoff_stops_promptly(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    lock = asyncio.Lock()
    clock.gate = asyncio.Event()
    shells.scripted.append(FakeShell(connect_error=_UNREACHABLE))
    manager = _manager(hass, lock=lock)

    update = asyncio.create_task(manager.async_update_agent())
    await clock.entered.wait()
    assert manager.update_connect_retry is not None
    update.cancel()
    with pytest.raises(asyncio.CancelledError):
        await update

    assert shells.connects == [1]
    assert not lock.locked()
    assert manager._repairing is False
    assert manager.update_connect_retry is None
    assert spies.admissions == 0
    assert not shells.mutated


async def test_shutdown_during_backoff_stops_without_another_attempt(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    clock.gate = asyncio.Event()
    shells.scripted.append(FakeShell(connect_error=_UNREACHABLE))
    manager = _manager(hass)

    update = asyncio.create_task(manager.async_update_agent())
    await clock.entered.wait()
    await manager.async_shutdown()
    clock.gate.set()
    with pytest.raises(HomeAssistantError) as raised:
        await update

    assert shells.connects == [1]
    assert raised.value.translation_placeholders == {"error": _SHUTDOWN_SUMMARY}
    assert spies.admissions == 0
    # A reload/unload is not a panel fault: no Repair issue, no problem flag.
    assert manager.problem is False
    assert ir.async_get(hass).async_get_issue(DOMAIN, manager._issue_id) is None


async def test_shutdown_while_waiting_for_the_lock_never_connects(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    """Shutdown latched while the update queued behind another panel stops it."""
    lock = asyncio.Lock()
    await lock.acquire()
    manager = _manager(hass, lock=lock)

    update = asyncio.create_task(manager.async_update_agent())
    await asyncio.sleep(0)
    await manager.async_shutdown()
    lock.release()
    with pytest.raises(HomeAssistantError) as raised:
        await update

    assert shells.connects == []
    assert raised.value.translation_placeholders == {"error": _SHUTDOWN_SUMMARY}
    assert manager.problem is False
    assert not lock.locked()


async def test_deadline_starts_after_the_first_lock_acquisition(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    """Queueing behind other panels' updates does not consume the retry budget."""
    lock = asyncio.Lock()
    await lock.acquire()
    shells.scripted.extend([FakeShell(connect_error=_UNREACHABLE), FakeShell()])
    manager = _manager(hass, lock=lock)

    update = asyncio.create_task(manager.async_update_agent())
    await asyncio.sleep(0)
    clock.now += 10 * _CONNECT_RETRY_DEADLINE_S  # a long fleet rollout ahead of us
    lock.release()
    await update

    assert shells.connects == [1, 1]
    assert clock.sleeps == [_CONNECT_RETRY_BASE_DELAY_S]
    assert spies.admissions == 1
    await manager.async_shutdown()


async def test_retry_lock_wait_past_the_deadline_gives_up_without_connecting(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    """A retry that only gets the lock after the deadline does not connect."""
    lock = asyncio.Lock()
    clock.gate = asyncio.Event()
    shells.scripted.extend([FakeShell(connect_error=_UNREACHABLE), FakeShell()])
    manager = _manager(hass, lock=lock)

    update = asyncio.create_task(manager.async_update_agent())
    await clock.entered.wait()
    await lock.acquire()  # another panel's operation takes the lock during backoff
    clock.gate.set()
    await asyncio.sleep(0)
    clock.now += _CONNECT_RETRY_DEADLINE_S  # ... and holds it past the deadline
    lock.release()
    with pytest.raises(HomeAssistantError) as raised:
        await update

    assert shells.connects == [1]
    assert raised.value.translation_placeholders == {"error": _CONNECT_SUMMARY + _UNREACHABLE_ERRNO}
    assert spies.admissions == 0


async def test_retry_lock_wait_is_bounded_by_the_deadline(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    """A lock held indefinitely by another panel cannot stretch the retry budget."""
    lock = asyncio.Lock()
    clock.gate = asyncio.Event()

    def leave_50_ms(delay: float) -> None:
        clock.now += _CONNECT_RETRY_DEADLINE_S - delay - 0.05

    clock.on_sleep = leave_50_ms
    shells.scripted.append(FakeShell(connect_error=_UNREACHABLE))
    manager = _manager(hass, lock=lock)

    update = asyncio.create_task(manager.async_update_agent())
    await clock.entered.wait()
    await lock.acquire()  # never released while the update waits
    clock.gate.set()
    with pytest.raises(HomeAssistantError) as raised:
        await asyncio.wait_for(update, timeout=5)

    assert shells.connects == [1]
    assert raised.value.translation_placeholders == {"error": _CONNECT_SUMMARY + _UNREACHABLE_ERRNO}
    lock.release()


@pytest.mark.parametrize("error", _POST_AUTH_FAILURES)
async def test_failure_after_authentication_began_is_not_retried(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
    error: Exception,
) -> None:
    """Once asyncssh began userauth the password may have been offered: no retry."""
    shells.scripted.append(FakeShell(connect_error=error, reached_auth=True))
    manager = _manager(hass)

    with pytest.raises(HomeAssistantError) as raised:
        await manager.async_update_agent()

    assert shells.connects == [1]
    assert clock.sleeps == []
    assert raised.value.translation_placeholders == {"error": _CONNECT_SUMMARY + _errno_text(error)}


@pytest.mark.parametrize("error", _POST_AUTH_FAILURES)
async def test_failure_before_authentication_is_retried(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
    error: Exception,
) -> None:
    shells.scripted.extend([FakeShell(connect_error=error), FakeShell()])
    manager = _manager(hass)

    await manager.async_update_agent()

    assert shells.connects == [1, 1]
    assert spies.admissions == 1
    await manager.async_shutdown()


async def test_backoff_releases_fleet_lock_but_admits_no_concurrent_panel_writer(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    spies: _Spies,
    shells: _Shells,
) -> None:
    """Other panels may use the fleet SSH lock during backoff; this panel stays owned."""
    lock = asyncio.Lock()
    clock.gate = asyncio.Event()
    shells.scripted.extend([FakeShell(connect_error=_UNREACHABLE), FakeShell()])
    manager = _manager(hass, lock=lock)

    update = asyncio.create_task(manager.async_update_agent())
    await clock.entered.wait()

    assert not lock.locked()
    with pytest.raises(HomeAssistantError) as concurrent:
        await manager.async_update_agent()
    assert concurrent.value.translation_key == "already_in_progress"
    await manager.async_repair()  # early-returns: the update owns the panel
    assert shells.connects == [1]
    assert spies.admissions == 0

    clock.gate.set()
    await update
    assert shells.connects == [1, 1]
    assert spies.admissions == 1
    assert spies.baselines == 1
    await manager.async_shutdown()


@pytest.mark.parametrize("failure", [TimeoutError(), asyncssh.ConnectionLost("lost")])
async def test_only_non_enrolling_probe_retries(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    shells: _Shells,
    spies: _Spies,
    failure: Exception,
) -> None:
    class LostProbe(FakeShell):
        async def run(self, command: str) -> RunResult:
            assert "enroll=False" in command
            raise failure

    shells.scripted.append(LostProbe())
    manager = _manager(hass)
    await manager.async_update_agent()
    assert shells.connects == [1, 1]
    assert not shells.created[0].connected
    assert clock.sleeps == [5.0]
    assert spies == _Spies(1, 1)
    await manager.async_shutdown()


@pytest.mark.parametrize("change", ["version", "ordinal", "digest", "password", "pin"])
async def test_retry_refuses_changed_candidate_or_owner(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    shells: _Shells,
    spies: _Spies,
    change: str,
) -> None:
    from custom_components.brilliant_mqtt.const import CONF_ROOT_PASSWORD, DATA_SSH_HOST_KEY

    shells.scripted.append(FakeShell(connect_error=_UNREACHABLE))
    manager = _manager(hass)

    def substitute(_delay: float) -> None:
        if change in {"pin", "password"}:
            field_name = DATA_SSH_HOST_KEY if change == "pin" else CONF_ROOT_PASSWORD
            manager.store.update_data({**manager.store.data, field_name: "changed"})
        else:
            paths = {"version": "VERSION", "ordinal": "RELEASE_ORDINAL", "digest": "app/new.py"}
            (payload_dir / paths[change]).write_text("2")

    clock.on_sleep = substitute
    with pytest.raises(HomeAssistantError):
        await manager.async_update_agent()
    assert shells.connects == [1]
    assert spies == _Spies()
    assert not shells.mutated


async def test_audit_reply_loss_survives_manager_restart(
    hass: HomeAssistant,
    payload_dir: Path,
    clock: _Clock,
    shells: _Shells,
    spies: _Spies,
) -> None:
    import json

    from tests.test_release_identity import _legacy_bridge_shell

    shell = _legacy_bridge_shell(payload_dir)
    original = shell.run

    async def lose_reply(command: str) -> RunResult:
        result = await original(command)
        if "BRILLIANT_RELEASE_IDENTITY_WRITE" in command:
            raise TimeoutError
        return result

    shells.scripted.append(shell)
    manager = _manager(hass)
    with patch.object(shell, "run", side_effect=lose_reply), pytest.raises(HomeAssistantError):
        await manager.async_update_agent()
    assert len(shell.identity_uploads) == 1
    transaction = json.loads(shell.identity_uploads[0][1])["transaction"]
    state = await hass.async_add_executor_job(
        lambda: next(Path(hass.config.path(".storage")).glob("brilliant_mqtt.update.*"))
    )
    record = json.loads(state.read_text())
    assert record["stage"] == "publishing"
    assert record["audit"] == transaction
    assert record["attempt"] == 1
    assert "password" not in state.read_text()
    restarted = PanelManager(hass, manager.store, manager.fleet, asyncio.Lock())
    with pytest.raises(HomeAssistantError) as raised:
        await restarted.async_update_agent()
    assert "update_audit_uncertain" in str(raised.value.translation_placeholders)
    assert json.loads(state.read_text()) == record
    assert shells.connects == [1]
    assert spies.baselines == 0 and not clock.sleeps


async def test_failed_intent_persistence_stops_before_connection(
    hass: HomeAssistant,
    payload_dir: Path,
    shells: _Shells,
) -> None:
    from custom_components.brilliant_mqtt.update_intent import UpdateIntent

    manager = _manager(hass)
    with patch.object(UpdateIntent, "_persist", side_effect=OSError("private detail")):
        with pytest.raises(HomeAssistantError) as raised:
            await manager.async_update_agent()
    assert "update_state_failed" in str(raised.value.translation_placeholders)
    assert "private detail" not in str(raised.value.translation_placeholders)
    assert not shells.created
