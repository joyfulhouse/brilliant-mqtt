"""Offline rollout and detached helper protocol tests."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import pytest

from custom_components.brilliant_mqtt import kiosk_adapter
from custom_components.brilliant_mqtt.kiosk_adapter import KioskAdapter, KioskAdapterError, Review
from custom_components.brilliant_mqtt.shell import RunResult
from tests.fakes import FakeShell

RELEASE = "a" * 64
REVIEW = Review("b" * 64, "profile", "armv7l", frozenset({RELEASE}))
IDENTITY = {"panel_id": "pilot", "boot_id": str(uuid4()), "firmware_profile": "profile"}


class Shell(FakeShell):
    def __init__(self) -> None:
        super().__init__()
        self.connected = True
        self.probe: dict[str, object] = {
            **IDENTITY,
            "architecture": "armv7l",
            "python": "3.10",
            "owner": "stock",
            "manifest_sha256": "",
            "eligible": True,
            "generation": 4,
        }
        self.request: dict[str, object] = {
            **IDENTITY,
            "transaction_id": str(uuid4()),
            "plugin_id": "ha_kiosk",
            "action": "install",
            "generation": 4,
            "previous_manifest_sha256": "",
            "version": "1.0.0",
            "manifest_sha256": RELEASE,
            "artifact_sha256": "c" * 64,
        }
        self.result: dict[str, object] = {
            **IDENTITY,
            "transaction_id": self.request["transaction_id"],
            "owner": "brilliant-mqtt",
            "generation": 5,
            "manifest_sha256": RELEASE,
            "healthy": True,
            "recovered": False,
            "cleanup_complete": True,
        }
        self.waiting = False
        self.lost = False

    async def run(self, command: str) -> RunResult:
        self.commands.append(command)
        assert REVIEW.helper_sha256 in command and "sha256sum -c" in command
        assert "ha-kiosk-setup" not in command and "message_bus" not in command
        if command.endswith(" probe"):
            return RunResult(0, json.dumps(self.probe), "")
        operation, transaction = command.split()[-2:]
        assert transaction == self.request["transaction_id"]
        if operation == "result":
            if self.lost:
                return RunResult(0, "", "private panel output")
            if self.waiting:
                self.waiting = False
                return RunResult(0, json.dumps({"pending": transaction}), "")
            return RunResult(0, json.dumps(self.result), "")
        response = {"prepare": "prepared", "submit": "submitted"}[operation]
        return RunResult(0, json.dumps({response: transaction}), "")


@pytest.fixture
def shell(monkeypatch: pytest.MonkeyPatch) -> Shell:
    monkeypatch.setattr(kiosk_adapter, "_REVIEWS", {"pilot": REVIEW})
    return Shell()


async def test_empty_production_rollout_and_unpinned_shell() -> None:
    assert not kiosk_adapter._REVIEWS
    transport = Shell()
    with pytest.raises(KioskAdapterError):
        await KioskAdapter(transport).probe("pilot")
    assert not transport.commands
    with patch.dict(kiosk_adapter._REVIEWS, {"pilot": REVIEW}):
        with pytest.raises(KioskAdapterError):
            await KioskAdapter(FakeShell(pinned=None)).probe("pilot")


async def test_per_panel_rollout_and_correlated_poll(shell: Shell, tmp_path: Path) -> None:
    adapter = KioskAdapter(shell)
    with pytest.raises(KioskAdapterError):
        await adapter.probe("not_the_pilot")
    assert not shell.commands
    shell.waiting = True
    with patch("asyncio.sleep", new_callable=AsyncMock) as sleep:
        assert await adapter.apply(shell.request, tmp_path) == shell.result
        sleep.assert_awaited_once_with(2)
    assert len(shell.dir_uploads) == len(shell.uploads) == 1
    path, data, mode = shell.uploads[0]
    assert path.endswith(f"/{shell.request['transaction_id']}/request")
    assert mode == 0o600 and json.loads(data) == shell.request
    assert shell.dir_uploads[0][1] == f"{path.removesuffix('request')}tree"


@pytest.mark.parametrize(
    "key,value",
    [
        ("panel_id", "other"),
        ("firmware_profile", "unknown"),
        ("boot_id", str(uuid4())),
        ("architecture", "aarch64"),
        ("python", "3.14"),
        ("eligible", 1),
        ("eligible", False),
        ("generation", 5),
        ("manifest_sha256", RELEASE),
        ("owner", "standalone"),
    ],
)
async def test_stale_probe_never_uploads(
    shell: Shell, tmp_path: Path, key: str, value: object
) -> None:
    shell.probe[key] = value
    with pytest.raises(KioskAdapterError):
        await KioskAdapter(shell).apply(shell.request, tmp_path)
    assert not shell.uploads and not shell.dir_uploads and len(shell.commands) == 1


@pytest.mark.parametrize(
    "key,value",
    [
        ("manifest_sha256", "d" * 64),
        ("transaction_id", "invalid"),
        ("generation", True),
        ("plugin_id", "other"),
        ("unexpected", "private"),
        ("action", "unknown"),
    ],
)
async def test_unreviewed_request(shell: Shell, tmp_path: Path, key: str, value: object) -> None:
    shell.request[key] = value
    with pytest.raises(KioskAdapterError):
        await KioskAdapter(shell).apply(shell.request, tmp_path)
    assert not shell.uploads and not shell.dir_uploads


@pytest.mark.parametrize(
    "key,value",
    [
        ("transaction_id", str(uuid4())),
        ("boot_id", str(uuid4())),
        ("generation", 4),
        ("manifest_sha256", "d" * 64),
        ("healthy", False),
        ("healthy", "true"),
        ("recovered", True),
        ("cleanup_complete", 1),
        ("owner", "stock"),
        ("owner", "repair_required"),
    ],
)
async def test_terminal_evidence_required(
    shell: Shell, tmp_path: Path, key: str, value: object
) -> None:
    shell.result[key] = value
    with pytest.raises(KioskAdapterError):
        await KioskAdapter(shell).apply(shell.request, tmp_path)
    assert " result " in shell.commands[-1]


async def test_missing_result_never_means_success(shell: Shell, tmp_path: Path) -> None:
    shell.lost = True
    with pytest.raises(KioskAdapterError) as error:
        await KioskAdapter(shell).apply(shell.request, tmp_path)
    assert "private" not in str(error.value)
    assert sum(" submit " in command for command in shell.commands) == 1


async def test_verified_stock_fallback_is_not_active(shell: Shell, tmp_path: Path) -> None:
    shell.result.update(owner="stock", manifest_sha256="", recovered=True)
    assert await KioskAdapter(shell).apply(shell.request, tmp_path) == shell.result


@pytest.mark.parametrize("action", ["disable", "recover", "remove", "purge"])
async def test_stock_allowed_when_release_revoked(shell: Shell, action: str) -> None:
    kiosk_adapter._REVIEWS["pilot"] = replace(REVIEW, manifests=frozenset())
    shell.probe.update(owner="brilliant-mqtt", manifest_sha256=RELEASE)
    shell.request.update(
        action=action,
        manifest_sha256="",
        version="",
        artifact_sha256="",
        previous_manifest_sha256=RELEASE,
    )
    shell.result.update(owner="stock", manifest_sha256="", cleanup_complete=False)
    assert await KioskAdapter(shell).apply(shell.request, None) == shell.result
    assert not shell.dir_uploads


async def test_unverified_handback_probe_allows_only_stock_repair(
    shell: Shell, tmp_path: Path
) -> None:
    shell.probe.update(owner="repair_required", eligible=False)
    adapter = KioskAdapter(shell)
    assert (await adapter.probe("pilot"))["owner"] == "repair_required"
    with pytest.raises(KioskAdapterError):
        await adapter.apply(shell.request, tmp_path)
    assert not shell.uploads
    shell.request.update(action="recover", manifest_sha256="", version="", artifact_sha256="")
    shell.result.update(owner="stock", manifest_sha256="")
    assert await adapter.apply(shell.request, None) == shell.result
